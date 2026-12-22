package retention_test

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/retention"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	day  = 24 * time.Hour
	week = 7 * day
)

var (
	ctx = context.Background()
	t0  = time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)
)

// faultStore injects the failure between Remove and MarkEvicted and in the volume lookup.
type faultStore struct {
	*state.Store
	markEvictedErr error
	volumeIDErr    error
}

func (f *faultStore) MarkEvicted(c context.Context, id int64, now time.Time) error {
	if f.markEvictedErr != nil {
		return f.markEvictedErr
	}
	return f.Store.MarkEvicted(c, id, now)
}

func (f *faultStore) VolumeID(c context.Context) (string, error) {
	if f.volumeIDErr != nil {
		return "", f.volumeIDErr
	}
	return f.Store.VolumeID(c)
}

// faultFiles injects the failure between MarkEvicting and Remove and in Exists.
type faultFiles struct {
	*spool.Spool
	removeErr error
	existsErr error
}

func (f *faultFiles) Remove(rel string) error {
	if f.removeErr != nil {
		return f.removeErr
	}
	return f.Spool.Remove(rel)
}

func (f *faultFiles) Exists(rel string) (bool, error) {
	if f.existsErr != nil {
		return false, f.existsErr
	}
	return f.Spool.Exists(rel)
}

type env struct {
	t       *testing.T
	root    string
	store   *state.Store
	spool   *spool.Spool
	fstore  *faultStore
	ffiles  *faultFiles
	log     *bytes.Buffer
	ages    config.MaxAges
	sweeper *retention.Sweeper
}

// newEnvUnverified builds a real store and spool in a temporary directory, with a 7-day default.
func newEnvUnverified(t *testing.T) *env {
	t.Helper()
	root := t.TempDir()
	store, err := state.Open(filepath.Join(root, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	data := filepath.Join(root, "data")
	if err := os.Mkdir(data, 0o755); err != nil {
		t.Fatal(err)
	}
	files, err := spool.New(data)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{
		t: t, root: data, store: store, spool: files, log: &bytes.Buffer{},
		fstore: &faultStore{Store: store}, ffiles: &faultFiles{Spool: files},
		ages: config.MaxAges{Default: week, PerCluster: map[string]time.Duration{}},
	}
	e.rebuild()
	return e
}

// rebuild makes a new sweeper, as after a restart of the process.
func (e *env) rebuild() {
	logger := slog.New(slog.NewTextHandler(e.log, nil))
	e.sweeper = retention.NewSweeper(e.fstore, e.ffiles, e.ages, logger)
}

// newEnv is newEnvUnverified plus the first sweep of a fresh installation, which creates and
// records the volume marker.
func newEnv(t *testing.T) *env {
	t.Helper()
	e := newEnvUnverified(t)
	if result, err := e.sweeper.Sweep(ctx, t0); err != nil || result != (retention.Result{}) {
		t.Fatalf("first sweep: %+v, %v", result, err)
	}
	return e
}

type stored struct {
	key state.FileKey
	rel string
}

// put stores a file the way a download does: Put into the spool, then MarkStored.
func (e *env) put(cluster, name, modified, content string, at time.Time) stored {
	e.t.Helper()
	ref := spool.FileRef{Cluster: cluster, Node: "n1", Service: "Cisco CallManager", Name: name, Day: at}
	options := spool.PutOptions{Encoding: spool.EncodingPlain, ExpectedSourceSize: -1, MaxContentBytes: 1 << 20}
	result, err := e.spool.Put(ref, strings.NewReader(content), options)
	if err != nil {
		e.t.Fatalf("Put: %v", err)
	}
	key := state.FileKey{
		Cluster: cluster, Node: "n1", RemotePath: "/var/" + name, RemoteModified: modified,
		RemoteSize: int64(len(content)),
	}
	discovered := state.DiscoveredFile{Key: key, Service: "Cisco CallManager", Name: name, Priority: 1}
	if _, err := e.store.Discover(ctx, []state.DiscoveredFile{discovered}, false, at); err != nil {
		e.t.Fatal(err)
	}
	info := state.StoredInfo{RelPath: result.RelPath, SHA256: result.SHA256, Size: result.Size}
	if err := e.store.MarkStored(ctx, key, info, at); err != nil {
		e.t.Fatal(err)
	}
	return stored{key: key, rel: result.RelPath}
}

func (e *env) exists(rel string) bool {
	e.t.Helper()
	_, err := os.Stat(filepath.Join(e.root, rel))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		e.t.Fatal(err)
	}
	return err == nil
}

func (e *env) counts(cluster string) state.ClusterReport {
	e.t.Helper()
	report, err := e.store.Report(ctx, t0)
	if err != nil {
		e.t.Fatal(err)
	}
	for _, c := range report.Clusters {
		if c.Cluster == cluster {
			return c
		}
	}
	return state.ClusterReport{Cluster: cluster}
}

// finished is the part of a ClusterReport that tells how rows ended.
type finished struct{ Stored, Evicting, Evicted, Ingested int64 }

func (e *env) ended(cluster string) finished {
	c := e.counts(cluster)
	return finished{c.Stored, c.Evicting, c.Evicted, c.Ingested}
}

func (e *env) sweep(now time.Time) retention.Result {
	e.t.Helper()
	result, err := e.sweeper.Sweep(ctx, now)
	if err != nil {
		e.t.Fatalf("Sweep: %v", err)
	}
	return result
}

func TestSweep_FileGoneFromDisk_CountsAsIngested(t *testing.T) {
	// Catches: a deleted file (read by the Agent) not being recognised, or being counted as
	// evicted or lost.
	e := newEnv(t)
	f := e.put("c1", "a.txt", "m1", "content", t0)
	if err := os.Remove(filepath.Join(e.root, f.rel)); err != nil {
		t.Fatal(err)
	}
	if got := e.sweep(t0.Add(time.Hour)); got != (retention.Result{Ingested: 1}) {
		t.Fatalf("result = %+v", got)
	}
	if got, want := e.ended("c1"), (finished{Ingested: 1}); got != want {
		t.Fatalf("ended = %+v, want %+v", got, want)
	}
	if strings.Contains(e.log.String(), "evicted") {
		t.Fatalf("an ingestion was logged as eviction: %s", e.log.String())
	}
}

func TestSweep_UnreadFileWithinMaxAge_IsNeverDeleted(t *testing.T) {
	// Catches: deleting an unread file before its maximum age, including at exactly the age
	// (the boundary is exclusive: "strictly before now minus maximum age").
	e := newEnv(t)
	f := e.put("c1", "a.txt", "m1", "content", t0)
	for _, age := range []time.Duration{time.Minute, 6 * day, week - time.Millisecond, week} {
		if got := e.sweep(t0.Add(age)); got != (retention.Result{}) {
			t.Fatalf("age %v: result = %+v", age, got)
		}
		if !e.exists(f.rel) {
			t.Fatalf("age %v: the unread file was deleted", age)
		}
	}
	if got, want := e.ended("c1"), (finished{Stored: 1}); got != want {
		t.Fatalf("ended = %+v, want %+v", got, want)
	}
}

func TestSweep_UnreadFileOneMillisecondPastMaxAge_IsEvictedWithMaxAgeNotIngested(t *testing.T) {
	// Catches: max age not deleting (retention that does not really delete), the row ending as
	// ingested, a missing error log of the loss, and a second log line.
	e := newEnv(t)
	f := e.put("c1", "a.txt", "m1", "content", t0)
	got := e.sweep(t0.Add(week + time.Millisecond))
	if got.Evicted != 1 || got.Ingested != 0 || got.Failed != 0 {
		t.Fatalf("result = %+v", got)
	}
	if e.exists(f.rel) {
		t.Fatal("the file past max age is still on disk")
	}
	if got, want := e.ended("c1"), (finished{Evicted: 1}); got != want {
		t.Fatalf("ended = %+v, want %+v", got, want)
	}
	logs := e.log.String()
	if strings.Count(logs, "unread file evicted") != 1 || !strings.Contains(logs, "reason=max_age") ||
		!strings.Contains(logs, "level=ERROR") {
		t.Fatalf("log = %s", logs)
	}
}

func TestSweep_PerClusterMaxAge_AppliesToItsClusterAndDefaultToOthers(t *testing.T) {
	// Catches: one maximum age for every cluster, and a cluster missing from the configuration
	// keeping its data forever.
	e := newEnv(t)
	e.ages.PerCluster["short"] = day
	e.rebuild()
	short := e.put("short", "a.txt", "m1", "short", t0)
	normal := e.put("c1", "b.txt", "m1", "normal", t0)
	removed := e.put("removed-from-config", "c.txt", "m1", "removed", t0)

	e.sweep(t0.Add(day + time.Hour))
	if e.exists(short.rel) || !e.exists(normal.rel) || !e.exists(removed.rel) {
		t.Fatalf("after 25 hours: short=%v normal=%v removed=%v, want false true true",
			e.exists(short.rel), e.exists(normal.rel), e.exists(removed.rel))
	}
	e.sweep(t0.Add(week + time.Hour))
	if e.exists(normal.rel) || e.exists(removed.rel) {
		t.Fatal("files of the default age survived 7 days and 1 hour")
	}
}

func TestSweep_TwoVersionsShareOneFile_FileGoesWithTheLastVersion(t *testing.T) {
	// Catches: deleting a file that a younger version still waits for, and keeping the
	// file after the last version left.
	e := newEnv(t)
	a := e.put("c1", "a.txt", "m1", "identical", t0)
	b := e.put("c1", "a.txt", "m2", "identical", t0.Add(time.Hour))
	if a.rel != b.rel {
		t.Fatalf("setup: versions do not share a file: %s %s", a.rel, b.rel)
	}
	got := e.sweep(t0.Add(week + 30*time.Minute)) // only A is past its age
	if got.Evicted != 1 || !e.exists(a.rel) {
		t.Fatalf("result = %+v, file exists = %v; want 1 eviction and the file kept", got, e.exists(a.rel))
	}
	if got, want := e.ended("c1"), (finished{Stored: 1, Evicted: 1}); got != want {
		t.Fatalf("ended = %+v, want %+v", got, want)
	}
	e.sweep(t0.Add(week + 90*time.Minute))
	if e.exists(b.rel) {
		t.Fatal("file survived its last version")
	}
	if got, want := e.ended("c1"), (finished{Evicted: 2}); got != want {
		t.Fatalf("ended = %+v, want %+v", got, want)
	}
}

func TestSweep_RemoveFailsAfterMarkEvicting_RowStaysEvictingThenEndsEvicted(t *testing.T) {
	// Crash case 1, between MarkEvicting and Remove. Catches: a row that is lost from the books
	// (stored again or ingested), a failure that is not reported, no retry on the next sweep, and
	// the final state being ingested.
	e := newEnv(t)
	f := e.put("c1", "a.txt", "m1", "content", t0)
	e.ffiles.removeErr = errors.New("device busy")
	now := t0.Add(week + time.Hour)

	result, err := e.sweeper.Sweep(ctx, now)
	if !errors.Is(err, retention.ErrSweepIncomplete) || result.Failed != 1 || result.Evicted != 0 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if got, want := e.ended("c1"), (finished{Evicting: 1}); got != want {
		t.Fatalf("ended = %+v, want %+v", got, want)
	}
	page, _ := e.store.StoredPage(ctx, 0, 10)
	if len(page) != 1 || page[0].EvictReason != state.EvictMaxAge {
		t.Fatalf("evicting row = %+v", page)
	}
	if !e.exists(f.rel) {
		t.Fatal("the file vanished although Remove failed")
	}

	e.ffiles.removeErr = nil
	e.rebuild() // a new process
	if got := e.sweep(now.Add(10 * time.Minute)); got.Evicted != 1 || got.Ingested != 0 {
		t.Fatalf("second sweep = %+v", got)
	}
	if e.exists(f.rel) {
		t.Fatal("file still there after the retry")
	}
	if got, want := e.ended("c1"), (finished{Evicted: 1}); got != want {
		t.Fatalf("ended = %+v, want %+v", got, want)
	}
}

func TestSweep_MarkEvictedFailsAfterRemove_RowEndsEvictedNeverIngested(t *testing.T) {
	// Crash case 2, between Remove and MarkEvicted. Catches: the next sweep seeing the missing
	// file and booking it as ingested, which would hide a deleted unread file.
	e := newEnv(t)
	f := e.put("c1", "a.txt", "m1", "content", t0)
	e.fstore.markEvictedErr = errors.New("database is locked")
	now := t0.Add(week + time.Hour)

	result, err := e.sweeper.Sweep(ctx, now)
	if !errors.Is(err, retention.ErrSweepIncomplete) || result.Failed != 1 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if e.exists(f.rel) {
		t.Fatal("setup: the file should be gone")
	}
	if got, want := e.ended("c1"), (finished{Evicting: 1}); got != want {
		t.Fatalf("ended = %+v, want %+v", got, want)
	}

	e.fstore.markEvictedErr = nil
	e.rebuild()
	if got := e.sweep(now.Add(10 * time.Minute)); got.Evicted != 1 || got.Ingested != 0 {
		t.Fatalf("second sweep = %+v", got)
	}
	if got, want := e.ended("c1"), (finished{Evicted: 1}); got != want {
		t.Fatalf("ended = %+v, want %+v", got, want)
	}
}

func TestSweep_CrashRightAfterMarkEvicting_IsFinishedAsEvictedWhetherOrNotTheFileIsGone(t *testing.T) {
	// Catches: an evicting row left open when the process died before Remove, and a missing file
	// being booked as ingested. The row is not past max age here, so only the evicting status
	// can make the sweep act.
	for name, fileGone := range map[string]bool{"file-present": false, "file-already-gone": true} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			f := e.put("c1", "a.txt", "m1", "content", t0)
			page, _ := e.store.StoredPage(ctx, 0, 10)
			if err := e.store.MarkEvicting(ctx, page[0].ID, state.EvictBufferFull); err != nil {
				t.Fatal(err)
			}
			if fileGone {
				if err := os.Remove(filepath.Join(e.root, f.rel)); err != nil {
					t.Fatal(err)
				}
			}
			e.rebuild()
			if got := e.sweep(t0.Add(time.Hour)); got.Evicted != 1 || got.Ingested != 0 {
				t.Fatalf("result = %+v", got)
			}
			if e.exists(f.rel) {
				t.Fatal("file survived")
			}
			if got, want := e.ended("c1"), (finished{Evicted: 1}); got != want {
				t.Fatalf("ended = %+v, want %+v", got, want)
			}
		})
	}
}

func TestSweep_EvictingRows_AreNeverPurged(t *testing.T) {
	// Catches: a purge that deletes the only record of an unfinished eviction, however old.
	e := newEnv(t)
	e.put("c1", "a.txt", "m1", "content", t0)
	e.ffiles.removeErr = errors.New("device busy")
	result, err := e.sweeper.Sweep(ctx, t0.Add(100*day))
	if !errors.Is(err, retention.ErrSweepIncomplete) || result.PurgedRows != 0 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if got, want := e.ended("c1"), (finished{Evicting: 1}); got != want {
		t.Fatalf("ended = %+v, want %+v", got, want)
	}
}

func TestSweep_ExistsFails_RowStaysStoredAndFailureIsCounted(t *testing.T) {
	// Catches: a read error being taken as "file gone", which would book unread data as ingested.
	e := newEnv(t)
	e.put("c1", "a.txt", "m1", "content", t0)
	e.ffiles.existsErr = errors.New("input/output error")
	result, err := e.sweeper.Sweep(ctx, t0.Add(week+time.Hour))
	if !errors.Is(err, retention.ErrSweepIncomplete) || result != (retention.Result{Failed: 1}) {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if got, want := e.ended("c1"), (finished{Stored: 1}); got != want {
		t.Fatalf("ended = %+v, want %+v", got, want)
	}
}

func TestSweep_PurgeAfterFourteenDays_BoundaryAndFolderPruning(t *testing.T) {
	// Catches: purging at day 13, not purging at day 14 and 1 ms, and an inclusive cutoff. The
	// empty day folder of 2026-11-06 is pruned once it is older than yesterday.
	e := newEnv(t)
	f := e.put("c1", "a.txt", "m1", "content", t0)
	if err := os.Remove(filepath.Join(e.root, f.rel)); err != nil {
		t.Fatal(err)
	}
	ingestedAt := t0.Add(time.Hour)
	e.sweep(ingestedAt)
	if got := e.sweep(ingestedAt.Add(14 * day)); got != (retention.Result{PrunedDirs: 1}) {
		t.Fatalf("at exactly 14 days: %+v", got)
	}
	if got, want := e.ended("c1"), (finished{Ingested: 1}); got != want {
		t.Fatalf("ended = %+v, want %+v", got, want)
	}
	if got := e.sweep(ingestedAt.Add(14*day + time.Millisecond)); got != (retention.Result{PurgedRows: 1}) {
		t.Fatalf("at 14 days and 1 ms: %+v", got)
	}
	if got := e.ended("c1"); got != (finished{}) {
		t.Fatalf("row still there: %+v", got)
	}
}

func TestEvictOldest_NeedsBytes_DeletesOldestFirstAndStopsWhenEnough(t *testing.T) {
	// Catches: the wrong order (newest first), a missing stop (everything deleted), a stop one file
	// too late or too early, and a needed amount of 0 deleting anything. Files are 100 bytes.
	cases := []struct {
		name      string
		need      uint64
		evicted   int
		survivors []bool // oldest, middle, newest
	}{
		{"need-nothing", 0, 0, []bool{true, true, true}},
		{"need-one-byte", 1, 1, []bool{false, true, true}},
		{"need-exactly-one-file", 100, 1, []bool{false, true, true}},
		{"need-101-bytes", 101, 2, []bool{false, false, true}},
		{"need-more-than-all", 10000, 3, []bool{false, false, false}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			hundred := strings.Repeat("x", 99)
			files := []stored{
				e.put("c1", "old.txt", "m", hundred+"1", t0),
				e.put("c1", "mid.txt", "m", hundred+"2", t0.Add(time.Minute)),
				e.put("c1", "new.txt", "m", hundred+"3", t0.Add(2*time.Minute)),
			}
			result, err := e.sweeper.EvictOldest(ctx, t0.Add(time.Hour), c.need)
			if err != nil || result != (retention.Result{Evicted: c.evicted}) {
				t.Fatalf("result=%+v err=%v", result, err)
			}
			for index, f := range files {
				if e.exists(f.rel) != c.survivors[index] {
					t.Fatalf("file %d exists=%v, want %v", index, e.exists(f.rel), c.survivors[index])
				}
			}
			if got := e.counts("c1"); got.Ingested != 0 || got.Evicted != int64(c.evicted) {
				t.Fatalf("ingested=%d evicted=%d", got.Ingested, got.Evicted)
			}
		})
	}
}

func TestEvictOldest_RemoveFails_RowStaysEvictingWithBufferFullReason(t *testing.T) {
	// Catches: a wrong reason for the emergency brake, a failure that is not reported, and a
	// freed amount counted for a file that is still on disk.
	e := newEnv(t)
	e.put("c1", "a.txt", "m", "aaaa", t0)
	e.put("c1", "b.txt", "m", "bbbb", t0.Add(time.Minute))
	e.ffiles.removeErr = errors.New("device busy")
	result, err := e.sweeper.EvictOldest(ctx, t0.Add(time.Hour), 4)
	// Nothing was freed, so both rows are tried.
	if !errors.Is(err, retention.ErrSweepIncomplete) || result != (retention.Result{Failed: 2}) {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	page, _ := e.store.StoredPage(ctx, 0, 10)
	if len(page) != 2 || page[0].EvictReason != state.EvictBufferFull || page[1].EvictReason != state.EvictBufferFull {
		t.Fatalf("rows = %+v", page)
	}
}

func TestEvictOldest_SharedFile_FreesNothingUntilTheLastRow(t *testing.T) {
	// Catches: counting bytes for a file that stays because another row still needs it, which
	// would stop the eviction early and leave the disk full.
	e := newEnv(t)
	a := e.put("c1", "a.txt", "m1", "identical-content", t0)
	e.put("c1", "a.txt", "m2", "identical-content", t0.Add(time.Minute))
	result, err := e.sweeper.EvictOldest(ctx, t0.Add(time.Hour), 1)
	if err != nil || result.Evicted != 2 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if e.exists(a.rel) {
		t.Fatal("shared file survived")
	}
}

func TestEvictOldest_FileTheAgentRemovedFirst_CountsAsFreedAndRowIsEvicted(t *testing.T) {
	// Catches: a file that vanished during the eviction failing the row or ending as ingested.
	// Declared deviation: such a file counts toward needBytes.
	e := newEnv(t)
	a := e.put("c1", "a.txt", "m", "aaaa", t0)
	b := e.put("c1", "b.txt", "m", "bbbb", t0.Add(time.Minute))
	if err := os.Remove(filepath.Join(e.root, a.rel)); err != nil {
		t.Fatal(err)
	}
	result, err := e.sweeper.EvictOldest(ctx, t0.Add(time.Hour), 4)
	if err != nil || result != (retention.Result{Evicted: 1}) {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if !e.exists(b.rel) {
		t.Fatal("the second file was deleted although enough was freed")
	}
	if got, want := e.ended("c1"), (finished{Stored: 1, Evicted: 1}); got != want {
		t.Fatalf("ended = %+v, want %+v", got, want)
	}
}

func TestNewSweeper_NonPositiveDefaultMaxAge_Panics(t *testing.T) {
	// Catches: a zero default silently treating every stored file as expired.
	defer func() {
		if recover() == nil {
			t.Fatal("NewSweeper with Default 0 did not panic")
		}
	}()
	retention.NewSweeper(nil, nil, config.MaxAges{}, nil)
}
