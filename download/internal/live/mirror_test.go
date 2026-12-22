package live_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logcapture"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"

	_ "modernc.org/sqlite" // the read-only connection of query()
)

// All data is synthetic. Time is passed to the mirror, so no test reads or waits for a clock.
const (
	callLog    = "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000001.txt.gzo"
	closedLog  = "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000001.txt.gz"
	tomcatRoot = "/var/log/active/tomcat/logs/"
	serviceCM  = "Cisco CallManager"
	serviceTC  = "Cisco Tomcat"
	relFirst   = "live/c1/n1/CiscoCallManager/calllogs_00000001~g20261120T101500Z.txt"

	maxContent = 1 << 20
)

var (
	ctx = context.Background()
	t0  = time.Date(2026, 11, 20, 10, 15, 0, 0, time.UTC)
)

// rig is the real store and spool below a temporary folder, with a mirror on top.
type rig struct {
	t      *testing.T
	store  *state.Store
	spool  *spool.Spool
	root   string
	dbPath string
	logs   *logcapture.Capture
	mirror *live.Mirror
	files  live.Files
}

// newRig makes a rig. mutate may change the dependencies, for example the limit or the max age.
func newRig(t *testing.T, mutate func(d *live.MirrorDeps)) *rig {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "state.db")
	store, err := state.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	for _, name := range []string{"c1", "c2", "c3"} {
		if err := store.ReplaceNodes(ctx, name, []state.NodeInfo{{Name: "n1", Usage: "Publisher"}}, t0); err != nil {
			t.Fatal(err)
		}
	}
	root := filepath.Join(dir, "data")
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	files, err := spool.New(root)
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{t: t, store: store, spool: files, root: root, dbPath: dbPath, logs: logcapture.New(), files: files}
	deps := live.MirrorDeps{Store: store, Files: files, MaxContentBytes: maxContent, MaxAges: config.MaxAges{Default: 24 * time.Hour}, Log: r.logs.Logger()}
	if mutate != nil {
		mutate(&deps)
	}
	r.files = deps.Files
	r.mirror = live.NewMirror(deps)
	return r
}

func serviceOf(path string) string {
	if strings.HasPrefix(path, tomcatRoot) {
		return serviceTC
	}
	return serviceCM
}

// list records the active file of a listing for cluster c1, node n1.
func (r *rig) list(path, modified string, size int64) {
	r.t.Helper()
	r.listIn("c1", path, modified, size)
}

func (r *rig) listIn(cluster, path, modified string, size int64) {
	r.t.Helper()
	_, err := r.store.DiscoverLive(ctx, cluster, "n1", serviceOf(path), []state.LiveListed{{RemotePath: path, Modified: modified, Size: size}}, false, t0, nil)
	if err != nil {
		r.t.Fatal(err)
	}
}

func fetchOf(text string, calls *int) live.Fetch {
	return func(context.Context) (io.ReadCloser, error) {
		if calls != nil {
			*calls++
		}
		return io.NopCloser(strings.NewReader(text)), nil
	}
}

// storeNothing is a live.StoreClosed that ignores the closed file.
func storeNothing(context.Context, io.Reader, int64) {}

// closedStore is a live.StoreClosed that records what Absorb hands over.
type closedStore struct {
	calls   int
	content string
	size    int64
}

func (s *closedStore) store(_ context.Context, content io.Reader, size int64) {
	s.calls++
	bytes, _ := io.ReadAll(content)
	s.content, s.size = string(bytes), size
}

func failingFetch(err error) live.Fetch {
	return func(context.Context) (io.ReadCloser, error) { return nil, err }
}

func jobOf(cluster, path, modified string, size int64) live.Job {
	return live.Job{
		Cluster: cluster, Node: "n1", Service: serviceOf(path), RemotePath: path, ListedModified: modified, ListedSize: size,
	}
}

// refresh lists a version of the file with the size of the text and refreshes it.
func (r *rig) refresh(path, modified, text string, now time.Time) live.Outcome {
	r.t.Helper()
	return r.refreshIn("c1", path, modified, text, now)
}

func (r *rig) refreshIn(cluster, path, modified, text string, now time.Time) live.Outcome {
	r.t.Helper()
	r.listIn(cluster, path, modified, int64(len(text)))
	outcome, err := r.mirror.Refresh(ctx, jobOf(cluster, path, modified, int64(len(text))), fetchOf(text, nil), now)
	if err != nil {
		r.t.Fatalf("Refresh: %v", err)
	}
	return outcome
}

func pack(t *testing.T, text string) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	if _, err := io.WriteString(writer, text); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

// successor is the closed version of the call log that holds the text.
func successor(t *testing.T, text string) (state.DiscoveredFile, []byte) {
	t.Helper()
	packed := pack(t, text)
	return state.DiscoveredFile{
		Key:     state.FileKey{Cluster: "c1", Node: "n1", RemotePath: closedLog, RemoteModified: "cm1", RemoteSize: int64(len(packed))},
		Service: serviceCM, Name: "calllogs_00000001.txt.gz", Priority: 2,
	}, packed
}

// absorb closes the call log with the text and returns the outcome.
func (r *rig) absorb(t *testing.T, text string, now time.Time) live.Outcome {
	t.Helper()
	file, packed := successor(t, text)
	outcome, err := r.mirror.Absorb(ctx, jobOf("c1", callLog, "", 0), file, fetchOf(string(packed), nil), storeNothing, now)
	if err != nil {
		t.Fatalf("Absorb: %v", err)
	}
	return outcome
}

func (r *rig) entry(path string) state.LiveEntry {
	r.t.Helper()
	return r.entryIn("c1", path)
}

func (r *rig) entryIn(cluster, path string) state.LiveEntry {
	r.t.Helper()
	entry, found, err := r.store.LiveEntryFor(ctx, cluster, "n1", path)
	if err != nil || !found {
		r.t.Fatalf("LiveEntryFor(%s) = found %v, %v", path, found, err)
	}
	return entry
}

func (r *rig) read(rel string) string {
	r.t.Helper()
	data, err := os.ReadFile(filepath.Join(r.root, filepath.FromSlash(rel)))
	if err != nil {
		r.t.Fatal(err)
	}
	return string(data)
}

func (r *rig) exists(rel string) bool {
	_, err := os.Stat(filepath.Join(r.root, filepath.FromSlash(rel)))
	return err == nil
}

// liveFiles lists the regular files below live/, relative to the root, sorted.
func (r *rig) liveFiles() []string {
	r.t.Helper()
	listed, err := r.spool.ListLive()
	if err != nil {
		r.t.Fatal(err)
	}
	var names []string
	for _, file := range listed {
		names = append(names, filepath.ToSlash(file.RelPath))
	}
	slices.Sort(names)
	return names
}

// noTemporaryFiles checks that no staged file is left: the temporary area is empty.
func (r *rig) noTemporaryFiles() {
	r.t.Helper()
	found, err := os.ReadDir(filepath.Join(r.root, ".tmp"))
	if err != nil || len(found) != 0 {
		r.t.Fatalf(".tmp holds %d entries (%v), want none", len(found), err)
	}
}

func (r *rig) counters(cluster string) state.LiveReport {
	r.t.Helper()
	report, err := r.store.Report(ctx, t0)
	if err != nil {
		r.t.Fatal(err)
	}
	for _, node := range report.Nodes {
		if node.Cluster == cluster && node.Node == "n1" {
			return node.Live
		}
	}
	r.t.Fatalf("node %s/n1 is not in the report", cluster)
	return state.LiveReport{}
}

func (r *rig) query(query string, args ...any) []string {
	r.t.Helper()
	target := url.URL{Scheme: "file", Path: r.dbPath, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", target.String())
	if err != nil {
		r.t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(query, args...)
	if err != nil {
		r.t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	columns, _ := rows.Columns()
	var lines []string
	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for index := range values {
			pointers[index] = &values[index]
		}
		if err := rows.Scan(pointers...); err != nil {
			r.t.Fatal(err)
		}
		cells := make([]string, len(values))
		for index, value := range values {
			cells[index] = fmt.Sprint(value)
		}
		lines = append(lines, strings.Join(cells, "|"))
	}
	return lines
}

func (r *rig) dueCount() int {
	r.t.Helper()
	due, err := r.store.DueLive(ctx, "c1", "n1")
	if err != nil {
		r.t.Fatal(err)
	}
	return len(due)
}

func (r *rig) logsAt(level slog.Level) []logcapture.Record { return r.logs.AtLevel(level) }

// ---------------------------------------------------------------------------------------------
// Refresh

func TestRefresh_FirstSight_MirrorsTheCompleteLinesIntoAFirstGeneration(t *testing.T) {
	// "L1\nL2\npart" is 10 bytes and its complete lines are 6. Expected by hand (L1 of the contract):
	// the file live/c1/n1/CiscoCallManager/calllogs_00000001~g20261120T101500Z.txt holds "L1\nL2\n",
	// the entry took 6 bytes with the hash of them, and counters read fetch 1 of 10 bytes, append 6
	// bytes, 1 generation. Catches: the incomplete tail appended, the whole fetch size taken as the
	// offset, a wrong path or tag, a prefix hash of the wrong range, and a generation row that is
	// missing or has a wrong start, size or time.
	r := newRig(t, nil)
	outcome := r.refresh(callLog, "m1", "L1\nL2\npart", t0)
	if want := (live.Outcome{Appended: 6, Started: live.ReasonFirst}); outcome != want {
		t.Fatalf("Outcome = %+v, want %+v", outcome, want)
	}
	if got := r.read(relFirst); got != "L1\nL2\n" {
		t.Fatalf("live file = %q, want the two complete lines", got)
	}
	if got := r.liveFiles(); len(got) != 1 || got[0] != relFirst {
		t.Fatalf("files below live/ = %v, want only %s", got, relFirst)
	}
	entry := r.entry(callLog)
	if entry.Offset != 6 || entry.PrefixSHA256 != sum("L1\nL2\n") || entry.FetchedModified != "m1" || entry.FetchedSize != 10 ||
		entry.ContentSize != 10 || !entry.SealedAt.IsZero() || entry.LastError != "" {
		t.Fatalf("entry = %+v", entry)
	}
	generation := entry.Generation
	if generation == nil || generation.RelPath != relFirst || generation.StartOffset != 0 || generation.Size != 6 ||
		!generation.CreatedAt.Equal(t0) || !generation.LastAppendAt.Equal(t0) {
		t.Fatalf("generation = %+v", generation)
	}
	want := state.LiveReport{Files: 1, Generations: 1, Bytes: 6, Fetches: 1, FetchedBytes: 10, AppendedBytes: 6, GenerationsStarted: 1}
	if got := r.counters("c1"); got.Files != want.Files || got.Generations != want.Generations || got.Bytes != want.Bytes ||
		got.Fetches != want.Fetches || got.FetchedBytes != want.FetchedBytes || got.AppendedBytes != want.AppendedBytes ||
		got.GenerationsStarted != want.GenerationsStarted || got.Mismatches != 0 {
		t.Fatalf("counters = %+v, want %+v", got, want)
	}
	if infos := r.logs.Find("live generation started"); len(infos) != 1 || infos[0].Attrs["reason"] != "first" || infos[0].Attrs["rel_path"] != relFirst {
		t.Fatalf("log records %+v, want one 'live generation started' with reason first", infos)
	}
	r.noTemporaryFiles()
}

func TestRefresh_Growth_AppendsOnlyTheNewCompleteLinesToTheSameFile(t *testing.T) {
	// The first refresh took "L1\nL2\n". The file then grew to 17 bytes: "L1\nL2\npartial\nL3\n". The new
	// complete lines are "partial\nL3\n" (8 + 3 = 11 bytes). Catches: a second generation for plain
	// growth, the old lines appended again, an offset or hash that does not move, and a generation
	// size that is replaced instead of added.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\npart", t0)
	text := "L1\nL2\npartial\nL3\n"
	outcome := r.refresh(callLog, "m2", text, t0.Add(time.Minute))
	if want := (live.Outcome{Appended: 11}); outcome != want {
		t.Fatalf("Outcome = %+v, want %+v", outcome, want)
	}
	if got := r.read(relFirst); got != text {
		t.Fatalf("live file = %q, want %q", got, text)
	}
	entry := r.entry(callLog)
	if entry.Offset != 17 || entry.PrefixSHA256 != sum(text) || entry.Generation.Size != 17 ||
		!entry.Generation.LastAppendAt.Equal(t0.Add(time.Minute)) || !entry.Generation.CreatedAt.Equal(t0) {
		t.Fatalf("entry = %+v generation = %+v", entry, entry.Generation)
	}
	if got := r.liveFiles(); len(got) != 1 {
		t.Fatalf("files below live/ = %v, want one", got)
	}
}

func TestRefresh_ChangedVersionWithoutNewBytes_AppendsNothingAndKeepsTheAppendTime(t *testing.T) {
	// Catches: an empty append that moves the append time (the generation would never expire), a
	// refresh that rewrites the file, and an append counter that counts it.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	outcome := r.refresh(callLog, "m2", "L1\nL2\n", t0.Add(time.Hour))
	if outcome != (live.Outcome{}) {
		t.Fatalf("Outcome = %+v, want nothing done", outcome)
	}
	if got := r.read(relFirst); got != "L1\nL2\n" {
		t.Fatalf("live file = %q", got)
	}
	entry := r.entry(callLog)
	if !entry.Generation.LastAppendAt.Equal(t0) || entry.FetchedModified != "m2" {
		t.Fatalf("entry = %+v generation = %+v", entry, entry.Generation)
	}
	if got := r.counters("c1"); got.Fetches != 2 || got.AppendedBytes != 6 {
		t.Fatalf("counters = %+v, want 2 fetches and 6 appended bytes", got)
	}
}

func TestRefresh_Rewrite_StartsANewGenerationAndNeverTouchesTheOldFile(t *testing.T) {
	// On a prefix mismatch a new generation starts and a live file is never rewritten. The new
	// content "N1\nN2\nN3\n" (9 bytes) replaces "L1\nL2\n" at t0 + 2 h, so the new file is
	// ...~g20261120T121500Z.txt (L5 of the contract). Catches: an in-place rewrite, a missing
	// mismatch count, an old generation that is not closed with "rewritten", an offset taken from the
	// old file, and a prefix hash of the old content.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	later := t0.Add(2 * time.Hour)
	outcome := r.refresh(callLog, "m2", "N1\nN2\nN3\n", later)
	if want := (live.Outcome{Appended: 9, Started: live.ReasonRewritten}); outcome != want {
		t.Fatalf("Outcome = %+v, want %+v", outcome, want)
	}
	second := "live/c1/n1/CiscoCallManager/calllogs_00000001~g20261120T121500Z.txt"
	if got := r.read(relFirst); got != "L1\nL2\n" {
		t.Fatalf("the old generation = %q, want it untouched", got)
	}
	if got := r.read(second); got != "N1\nN2\nN3\n" {
		t.Fatalf("the new generation = %q", got)
	}
	entry := r.entry(callLog)
	if entry.Offset != 9 || entry.PrefixSHA256 != sum("N1\nN2\nN3\n") || entry.Generation.RelPath != second || entry.Generation.StartOffset != 0 {
		t.Fatalf("entry = %+v generation = %+v", entry, entry.Generation)
	}
	closed := r.query(`SELECT rel_path, close_reason, closed_at FROM live_generations ORDER BY id LIMIT 1`)
	if want := fmt.Sprintf("%s|rewritten|%d", relFirst, later.UnixMilli()); len(closed) != 1 || closed[0] != want {
		t.Fatalf("old generation row = %v, want %s", closed, want)
	}
	if got := r.counters("c1"); got.Mismatches != 1 || got.GenerationsStarted != 2 {
		t.Fatalf("counters = %+v, want 1 mismatch and 2 generations", got)
	}
}

func TestRefresh_ShorterContent_IsARewrite(t *testing.T) {
	// A file that was truncated (catalina.out at 02:00). Catches: shorter content that is
	// taken as "nothing new" and stays unmirrored for ever.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\nL3\n", t0)
	outcome := r.refresh(callLog, "m2", "L1\n", t0.Add(time.Minute))
	if outcome.Started != live.ReasonRewritten || outcome.Appended != 3 {
		t.Fatalf("Outcome = %+v, want a rewrite of 3 bytes", outcome)
	}
	if got := len(r.liveFiles()); got != 2 {
		t.Fatalf("%d live files, want 2", got)
	}
}

func TestRefresh_NewGenerationInTheSameSecondAsAnExistingFile_IsDroppedAndTheFileStaysAsItIs(t *testing.T) {
	// The name of a generation is never reused. A rewrite at the very second of the first
	// generation would give the same name, so the create fails with ErrExists, the refresh is
	// dropped, and nothing is committed. Catches: a missing O_EXCL (the file would be extended or
	// truncated and the state would not know), a refresh that is reported as done, and a commit
	// after the failed write.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	r.listIn("c1", callLog, "m2", 9)
	outcome, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m2", 9), fetchOf("N1\nN2\nN3\n", nil), t0)
	if err != nil {
		t.Fatal(err)
	}
	if outcome != (live.Outcome{Retry: true}) {
		t.Fatalf("Outcome = %+v, want a retry", outcome)
	}
	if got := r.read(relFirst); got != "L1\nL2\n" {
		t.Fatalf("live file = %q, want it unchanged", got)
	}
	entry := r.entry(callLog)
	if entry.Offset != 6 || entry.FetchedModified != "m1" || entry.Generation.RelPath != relFirst {
		t.Fatalf("entry = %+v, want the state of the first refresh", entry)
	}
	if got := r.logs.Find("live file exists, refresh dropped"); len(got) != 1 {
		t.Fatalf("%d warnings 'live file exists, refresh dropped', want 1", len(got))
	}
	if got := r.counters("c1"); got.Fetches != 1 || got.Mismatches != 0 {
		t.Fatalf("counters = %+v, want only the first fetch", got)
	}
}

func TestRefresh_GzipContent_IsRefusedRecordedAndWarnedOncePerVersion(t *testing.T) {
	// A live file whose content starts with 1f 8b is not appended. The version counts as
	// taken, so it is not fetched again before it changes, the error is on the entry, and the WARN
	// appears once per listed version. Catches: a gzip file appended as text, a version that stays
	// due (a fetch at every listing), no error on the entry, and a WARN per refresh.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	outcome := r.refresh(callLog, "m2", "\x1f\x8b\x08 compressed", t0.Add(time.Minute))
	if outcome != (live.Outcome{}) {
		t.Fatalf("Outcome = %+v, want nothing", outcome)
	}
	if got := r.read(relFirst); got != "L1\nL2\n" {
		t.Fatalf("live file = %q, want it unchanged", got)
	}
	entry := r.entry(callLog)
	if entry.LastError != "live file is gzip, not supported" || entry.FetchedModified != "m2" || entry.Offset != 6 {
		t.Fatalf("entry = %+v", entry)
	}
	if r.dueCount() != 0 {
		t.Fatal("the version is still due after it was refused")
	}
	if got := r.logs.Find("live file is gzip, not supported"); len(got) != 1 || got[0].Level != slog.LevelWarn {
		t.Fatalf("log = %+v, want one WARN", got)
	}
	r.refresh(callLog, "m3", "\x1f\x8b\x08 other", t0.Add(2*time.Minute))
	if got := r.logs.Find("live file is gzip, not supported"); len(got) != 2 {
		t.Fatalf("%d warnings after two versions, want 2", len(got))
	}
	r.refresh(callLog, "m4", "L1\nL2\nL3\n", t0.Add(3*time.Minute))
	if got := r.entry(callLog); got.LastError != "" || got.Offset != 9 {
		t.Fatalf("entry after a good refresh = %+v, want the error cleared and 9 bytes taken", got)
	}
	r.noTemporaryFiles()
}

func TestRefresh_ListedSizeAboveTheLimit_IsRefusedWithoutATransferAndWarnedOnce(t *testing.T) {
	// The limit is 10 bytes. A listed size of 11 is refused before any transfer, 10 is
	// mirrored (n - 1, n, n + 1 with the 9 case below). Catches: a transfer of a file that is too
	// large, a limit compared with ">=", no too_large_at, a missing error on the entry, and a WARN at
	// every version.
	r := newRig(t, func(d *live.MirrorDeps) { d.MaxContentBytes = 10 })
	calls := 0
	r.list(callLog, "m1", 11)
	outcome, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m1", 11), fetchOf("0123456789A", &calls), t0)
	if err != nil || outcome != (live.Outcome{}) {
		t.Fatalf("Refresh = %+v, %v; want nothing", outcome, err)
	}
	if calls != 0 {
		t.Fatalf("%d transfers, want none for a listed size above the limit", calls)
	}
	entry := r.entry(callLog)
	if !entry.TooLargeAt.Equal(t0) || entry.LastError != spool.ErrTooLarge.Error() || entry.FetchedModified != "m1" || entry.Generation != nil {
		t.Fatalf("entry = %+v", entry)
	}
	if r.dueCount() != 0 {
		t.Fatal("the version is due again although it was refused")
	}
	r.list(callLog, "m2", 12)
	if _, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m2", 12), fetchOf("0123456789AB", &calls), t0.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if got := r.logs.Find("live file too large, not mirrored"); len(got) != 1 {
		t.Fatalf("%d warnings, want exactly one per entry", len(got))
	}
	if got := r.liveFiles(); len(got) != 0 {
		t.Fatalf("live files = %v, want none", got)
	}
	// n and n - 1: files of exactly 10 and of 9 bytes are mirrored.
	for name, text := range map[string]string{"axl-tomcat/": "123456789\n", "uds-tomcat/": "12345678\n"} {
		if got := r.refresh(tomcatRoot+name+"catalina.out", "m1", text, t0); got.Appended != int64(len(text)) {
			t.Fatalf("%s: Outcome = %+v, want %d bytes appended", name, got, len(text))
		}
	}
	// A version below the limit is mirrored from the start and clears too_large_at.
	if got := r.refresh(callLog, "m3", "01234567\n", t0.Add(2*time.Minute)); got.Started != live.ReasonFirst || !r.entry(callLog).TooLargeAt.IsZero() {
		t.Fatalf("a version below the limit: Outcome = %+v, TooLargeAt = %v; want it mirrored and the flag cleared", got, r.entry(callLog).TooLargeAt)
	}
}

func TestRefresh_ContentAboveTheLimitInTheTransfer_IsRefusedLikeAListedSizeAboveIt(t *testing.T) {
	// The listing said 5 bytes, the transfer delivers 20 and the limit is 10. The limit applies to
	// the decoded bytes. Catches: a limit that is only checked against the listing.
	r := newRig(t, func(d *live.MirrorDeps) { d.MaxContentBytes = 10 })
	r.list(callLog, "m1", 5)
	outcome, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m1", 5), fetchOf(strings.Repeat("a", 19)+"\n", nil), t0)
	if err != nil || outcome != (live.Outcome{}) {
		t.Fatalf("Refresh = %+v, %v", outcome, err)
	}
	if entry := r.entry(callLog); !entry.TooLargeAt.Equal(t0) || entry.LastError != spool.ErrTooLarge.Error() {
		t.Fatalf("entry = %+v", entry)
	}
	if got := r.liveFiles(); len(got) != 0 {
		t.Fatalf("live files = %v", got)
	}
	r.noTemporaryFiles()
}

func TestRefresh_FewerBytesThanListed_RecordsTheErrorAndKeepsTheVersionDue(t *testing.T) {
	// ErrSizeMismatch appends nothing, the next listing tries again. Listed 10, delivered
	// 6. Catches: a short transfer that is mirrored (a truncated file would then look like a rewrite
	// later), a version that counts as taken, and no error on the entry.
	r := newRig(t, nil)
	r.list(callLog, "m1", 10)
	outcome, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m1", 10), fetchOf("L1\nL2\n", nil), t0)
	if err != nil || outcome != (live.Outcome{Retry: true}) {
		t.Fatalf("Refresh = %+v, %v; want a retry", outcome, err)
	}
	entry := r.entry(callLog)
	if !strings.Contains(entry.LastError, spool.ErrSizeMismatch.Error()) || entry.FetchedSize != -1 || entry.Generation != nil || entry.Offset != 0 {
		t.Fatalf("entry = %+v", entry)
	}
	if r.dueCount() != 1 {
		t.Fatal("the version is not due any more after a failed transfer")
	}
	if got := r.liveFiles(); len(got) != 0 {
		t.Fatalf("live files = %v", got)
	}
	if got := r.logs.Find("live refresh failed, will be tried again"); len(got) != 1 || got[0].Level != slog.LevelWarn {
		t.Fatalf("log = %+v, want one WARN", got)
	}
	r.noTemporaryFiles()
}

func TestRefresh_MoreBytesThanListed_IsNormalAndRecordsTheDeliveredSize(t *testing.T) {
	// A file that grew between listing and transfer: listed 6, delivered 12. All complete
	// lines are mirrored and content_size is 12. Catches: an exact size check on a live fetch.
	r := newRig(t, nil)
	r.list(callLog, "m1", 6)
	outcome, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m1", 6), fetchOf("L1\nL2\nL3\nL4\n", nil), t0)
	if err != nil || outcome.Appended != 12 {
		t.Fatalf("Refresh = %+v, %v; want 12 bytes appended", outcome, err)
	}
	if entry := r.entry(callLog); entry.ContentSize != 12 || entry.FetchedSize != 6 || entry.Offset != 12 {
		t.Fatalf("entry = %+v, want content_size 12, fetched size 6", entry)
	}
}

func TestRefresh_FaultsOfTheNode_AreReturnedAndNothingIsRecorded(t *testing.T) {
	// ErrAuth, ErrThrottled and ErrUnavailable say something about the node, not the file.
	// Catches: an error text on the entry for a node fault, a swallowed fault (the caller could not
	// penalise the node), and a version that counts as taken.
	for _, cause := range []error{cucm.ErrAuth, cucm.ErrThrottled, cucm.ErrUnavailable} {
		t.Run(cause.Error(), func(t *testing.T) {
			r := newRig(t, nil)
			r.list(callLog, "m1", 6)
			outcome, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m1", 6), failingFetch(fmt.Errorf("get: %w", cause)), t0)
			if !errors.Is(err, cause) || outcome != (live.Outcome{Retry: true}) {
				t.Fatalf("Refresh = %+v, %v; want the fault and a retry", outcome, err)
			}
			if entry := r.entry(callLog); entry.LastError != "" || entry.FetchedSize != -1 {
				t.Fatalf("entry = %+v, want nothing recorded", entry)
			}
		})
	}
}

func TestRefresh_FileGoneOfAnOpenEntry_RecordsTheErrorAndRetries(t *testing.T) {
	// ErrFileGone records last_error, and the entry stays unsealed. Catches: a vanished file
	// that is silent for an open entry (the quiet path is for a sealed one only).
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	r.list(callLog, "m2", 9)
	outcome, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m2", 9), failingFetch(fmt.Errorf("%w: %s", cucm.ErrFileGone, callLog)), t0.Add(time.Minute))
	if err != nil || outcome != (live.Outcome{Retry: true}) {
		t.Fatalf("Refresh = %+v, %v", outcome, err)
	}
	entry := r.entry(callLog)
	if !strings.Contains(entry.LastError, cucm.ErrFileGone.Error()) || !entry.SealedAt.IsZero() || entry.FetchedModified != "m1" {
		t.Fatalf("entry = %+v", entry)
	}
	if r.dueCount() != 1 {
		t.Fatal("the version is not due although it was not fetched")
	}
}

func TestRefresh_FileGoneOfASealedEntry_IsQuietAndTheEntryIsNoLongerDue(t *testing.T) {
	// settleGone is checked here. A call log was sealed by its closed file; the active name
	// was listed again with a new version, but the file is gone when it is fetched. Nothing is
	// recorded: no last_error, no WARN or ERROR, and the entry takes its fetched version as the
	// listed one so that it is not fetched at every listing. Catches: an error on a sealed entry
	// that shows in status for ever, a WARN per listing, and an entry that stays due.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	if outcome := r.absorb(t, "L1\nL2\nL3\n", t0.Add(time.Minute)); !outcome.Sealed {
		t.Fatalf("test bug: the call log is not sealed: %+v", outcome)
	}
	r.list(callLog, "m9", 40)
	outcome, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m9", 40), failingFetch(fmt.Errorf("%w: %s", cucm.ErrFileGone, callLog)), t0.Add(2*time.Minute))
	if err != nil || outcome != (live.Outcome{}) {
		t.Fatalf("Refresh = %+v, %v; want a quiet no-op without a retry", outcome, err)
	}
	entry := r.entry(callLog)
	if entry.LastError != "" || !entry.LastErrorAt.IsZero() || entry.SealedAt.IsZero() {
		t.Fatalf("entry = %+v, want it sealed and without an error", entry)
	}
	if r.dueCount() != 0 {
		t.Fatal("the entry is still due")
	}
	for _, level := range []slog.Level{slog.LevelWarn, slog.LevelError} {
		if got := r.logsAt(level); len(got) != 0 {
			t.Fatalf("records at %v: %+v, want none", level, got)
		}
	}
}

func TestRefresh_ContextCancelledDuringTheTransfer_IsDroppedAndRecordsNothing(t *testing.T) {
	// The service shuts down while the file is fetched. Catches: a cancelled transfer that is recorded
	// as an error of the file (it would show in status after every restart), and a lost cancellation.
	r := newRig(t, nil)
	r.list(callLog, "m1", 6)
	cancelled, cancel := context.WithCancel(ctx)
	fetch := func(context.Context) (io.ReadCloser, error) {
		cancel()
		return nil, context.Canceled
	}
	outcome, err := r.mirror.Refresh(cancelled, jobOf("c1", callLog, "m1", 6), fetch, t0)
	if !errors.Is(err, context.Canceled) || outcome != (live.Outcome{Dropped: true}) {
		t.Fatalf("Refresh = %+v, %v; want Dropped and context.Canceled", outcome, err)
	}
	if entry := r.entry(callLog); entry.LastError != "" || entry.FetchedSize != -1 {
		t.Fatalf("entry = %+v, want nothing recorded", entry)
	}
}

func TestRefresh_UnknownEntry_IsDroppedForARetryWithoutATransfer(t *testing.T) {
	// Catches: a refresh without a state entry that fetches the file or writes a live file.
	r := newRig(t, nil)
	calls := 0
	outcome, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m1", 6), fetchOf("L1\nL2\n", &calls), t0)
	if err != nil || outcome != (live.Outcome{Dropped: true, Retry: true}) || calls != 0 {
		t.Fatalf("Refresh = %+v, %v after %d transfers; want a dropped retry and no transfer", outcome, err, calls)
	}
}

func TestRefresh_EntryChangedWhileFetching_IsDroppedAndWritesNothing(t *testing.T) {
	// The fetch happens outside the lock. If another refresh moved the offset meanwhile, the
	// first one was checked against an older prefix and is dropped. Catches: a stale refresh that
	// appends at an offset that is no longer right.
	r := newRig(t, nil)
	r.list(callLog, "m1", 9)
	inner := func(context.Context) (io.ReadCloser, error) {
		out, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m1", 6), fetchOf("L1\nL2\n", nil), t0)
		if err != nil || out.Appended != 6 {
			t.Errorf("inner Refresh = %+v, %v", out, err)
		}
		return io.NopCloser(strings.NewReader("X1\nX2\nX3\n")), nil
	}
	outcome, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m1", 9), inner, t0.Add(time.Second))
	if err != nil || outcome != (live.Outcome{Dropped: true}) {
		t.Fatalf("Refresh = %+v, %v; want Dropped without a retry", outcome, err)
	}
	if got := r.read(relFirst); got != "L1\nL2\n" || len(r.liveFiles()) != 1 {
		t.Fatalf("live file = %q, files %v; want only the inner refresh", got, r.liveFiles())
	}
	if entry := r.entry(callLog); entry.Offset != 6 || entry.PrefixSHA256 != sum("L1\nL2\n") {
		t.Fatalf("entry = %+v", entry)
	}
}

func TestRefresh_ExpiredGeneration_StartsANewOneWithOnlyTheNewLines(t *testing.T) {
	// Expiry with live_max_age of 1 h for cluster c1. n - 1 s: still the same file. n: expired, so
	// the new file holds only "L3\n" (L2 of the contract), and the old one is closed as "expired".
	// Catches: ">" in Expired, a start at 0 (lines repeated), and a missing close reason.
	cases := []struct {
		name      string
		after     time.Duration
		wantFiles int
		wantNew   string
	}{
		{"one-second-before", time.Hour - time.Second, 1, ""},
		{"exactly", time.Hour, 2, "L3\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, func(d *live.MirrorDeps) { d.MaxAges.PerCluster = map[string]time.Duration{"c1": time.Hour} })
			r.refresh(callLog, "m1", "L1\nL2\n", t0)
			outcome := r.refresh(callLog, "m2", "L1\nL2\nL3\n", t0.Add(c.after))
			files := r.liveFiles()
			if len(files) != c.wantFiles {
				t.Fatalf("%d files, want %d: %v", len(files), c.wantFiles, files)
			}
			if c.wantNew == "" {
				if got := r.read(relFirst); got != "L1\nL2\nL3\n" || outcome.Started != "" {
					t.Fatalf("file = %q, Outcome = %+v; want growth in place", got, outcome)
				}
				return
			}
			if outcome.Started != live.ReasonExpired || outcome.Appended != 3 {
				t.Fatalf("Outcome = %+v, want a new generation by expiry with 3 bytes", outcome)
			}
			if got := r.read(relFirst); got != "L1\nL2\n" {
				t.Fatalf("old file = %q, want it untouched", got)
			}
			entry := r.entry(callLog)
			if got := r.read(entry.Generation.RelPath); got != c.wantNew || entry.Generation.StartOffset != 6 {
				t.Fatalf("new file = %q starting at %d, want %q starting at 6", got, entry.Generation.StartOffset, c.wantNew)
			}
			if rows := r.query(`SELECT close_reason FROM live_generations ORDER BY id LIMIT 1`); len(rows) != 1 || rows[0] != "expired" {
				t.Fatalf("close reason of the old generation = %v, want expired", rows)
			}
			if entry.Offset != 9 || entry.PrefixSHA256 != sum("L1\nL2\nL3\n") {
				t.Fatalf("entry = %+v", entry)
			}
		})
	}
}

func TestRefresh_GenerationFileMissingOrOfAnotherSize_StartsANewGenerationAtTheOffset(t *testing.T) {
	// The file was removed, or has another size than recorded. The new generation starts
	// at the recorded offset 6 and holds "L3\n". Catches: an append to a file the state does not
	// describe, and the old lines repeated.
	cases := map[string]func(t *testing.T, r *rig){
		"removed":   func(t *testing.T, r *rig) { _ = os.Remove(filepath.Join(r.root, filepath.FromSlash(relFirst))) },
		"truncated": func(t *testing.T, r *rig) { _ = os.Truncate(filepath.Join(r.root, filepath.FromSlash(relFirst)), 3) },
		"longer": func(t *testing.T, r *rig) {
			f, err := os.OpenFile(filepath.Join(r.root, filepath.FromSlash(relFirst)), os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = f.WriteString("junk\n")
			_ = f.Close()
		},
	}
	for name, damage := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			r.refresh(callLog, "m1", "L1\nL2\n", t0)
			damage(t, r)
			outcome := r.refresh(callLog, "m2", "L1\nL2\nL3\n", t0.Add(time.Minute))
			if outcome.Started != live.ReasonMissing || outcome.Appended != 3 {
				t.Fatalf("Outcome = %+v, want a new generation (missing) with 3 bytes", outcome)
			}
			entry := r.entry(callLog)
			if got := r.read(entry.Generation.RelPath); got != "L3\n" || entry.Generation.StartOffset != 6 || entry.Generation.RelPath == relFirst {
				t.Fatalf("new generation %s = %q starting at %d", entry.Generation.RelPath, got, entry.Generation.StartOffset)
			}
			if rows := r.query(`SELECT close_reason FROM live_generations ORDER BY id LIMIT 1`); len(rows) != 1 || rows[0] != "missing" {
				t.Fatalf("close reason = %v, want missing", rows)
			}
		})
	}
}

func TestRefresh_TheFourTomcatFolders_GiveFourSeparateLiveFilesWithTheirOwnState(t *testing.T) {
	// L3 and L4 of the contract. catalina.out lies in the log root and in three instance folders. The
	// paths below live/ differ by <dir>, each entry has its own offset and generation. Catches: a
	// dropped <dir> (two instances write one file), entries that share state, and a wrong path.
	r := newRig(t, nil)
	folders := map[string]string{"": "catalina~g20261120T101500Z.out", "axl-tomcat/": "axl-tomcat/catalina~g20261120T101500Z.out",
		"ssosp-tomcat/": "ssosp-tomcat/catalina~g20261120T101500Z.out", "uds-tomcat/": "uds-tomcat/catalina~g20261120T101500Z.out"}
	for folder, rel := range folders {
		text := "line of [" + folder + "]\n"
		outcome := r.refresh(tomcatRoot+folder+"catalina.out", "m1", text, t0)
		if outcome.Started != live.ReasonFirst || outcome.Appended != int64(len(text)) {
			t.Fatalf("%q: Outcome = %+v", folder, outcome)
		}
		full := "live/c1/n1/CiscoTomcat/" + rel
		if got := r.read(full); got != text {
			t.Fatalf("%s = %q, want %q", full, got, text)
		}
	}
	if got := len(r.liveFiles()); got != 4 {
		t.Fatalf("%d live files, want 4: %v", got, r.liveFiles())
	}
	r.refresh(tomcatRoot+"axl-tomcat/catalina.out", "m2", "line of [axl-tomcat/]\nmore\n", t0.Add(time.Minute))
	if got := r.read("live/c1/n1/CiscoTomcat/axl-tomcat/catalina~g20261120T101500Z.out"); got != "line of [axl-tomcat/]\nmore\n" {
		t.Fatalf("axl-tomcat = %q", got)
	}
	if got := r.read("live/c1/n1/CiscoTomcat/uds-tomcat/catalina~g20261120T101500Z.out"); got != "line of [uds-tomcat/]\n" {
		t.Fatalf("uds-tomcat = %q, want it untouched by another folder", got)
	}
}

func TestRefresh_NameThatCannotBecomeAPath_IsRefusedRecordedAndWarned(t *testing.T) {
	// A name of more than 190 bytes is ErrInvalidName, recorded on the entry with one WARN.
	// Catches: a file that is created under a bad name, and a refusal without a trace.
	r := newRig(t, nil)
	path := tomcatRoot + strings.Repeat("a", 195) + ".out"
	outcome := r.refresh(path, "m1", "L1\n", t0)
	if outcome != (live.Outcome{}) {
		t.Fatalf("Outcome = %+v, want a refusal without retry", outcome)
	}
	entry := r.entry(path)
	if !strings.Contains(entry.LastError, spool.ErrInvalidName.Error()) || entry.Generation != nil || entry.FetchedModified != "m1" {
		t.Fatalf("entry = %+v", entry)
	}
	if got := r.liveFiles(); len(got) != 0 {
		t.Fatalf("live files = %v", got)
	}
	if got := r.logs.Find("live file name is invalid, not mirrored"); len(got) != 1 || got[0].Level != slog.LevelWarn {
		t.Fatalf("log = %+v, want one WARN", got)
	}
}

func TestRefresh_ReusedNameAfterASeal_IsMirroredAgainAndUnseals(t *testing.T) {
	// The unseal path. The call log is sealed by its closed file. The active name is then reused for
	// new content "N1\nN2\n" at t0 + 3 h. The prefix differs, so a generation starts at 0, the entry
	// is open again, the old generation file and the ingested row stay. Catches: a sealed entry that
	// never mirrors its new file, an entry that is still sealed, a rewrite of the sealed file, and a
	// mismatch that is not counted.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	r.absorb(t, "L1\nL2\nL3\n", t0.Add(time.Minute))
	later := t0.Add(3 * time.Hour)
	outcome := r.refresh(callLog, "m9", "N1\nN2\n", later)
	if want := (live.Outcome{Appended: 6, Started: live.ReasonRewritten}); outcome != want {
		t.Fatalf("Outcome = %+v, want %+v", outcome, want)
	}
	entry := r.entry(callLog)
	if !entry.SealedAt.IsZero() || entry.SealReason != "" || entry.Offset != 6 || entry.PrefixSHA256 != sum("N1\nN2\n") {
		t.Fatalf("entry = %+v, want it open on the new content", entry)
	}
	if got := r.read(relFirst); got != "L1\nL2\nL3\n" {
		t.Fatalf("the sealed generation = %q, want it untouched", got)
	}
	if got := r.read(entry.Generation.RelPath); got != "N1\nN2\n" || entry.Generation.RelPath == relFirst {
		t.Fatalf("new generation %s = %q", entry.Generation.RelPath, got)
	}
	if got := r.counters("c1"); got.Mismatches != 1 {
		t.Fatalf("mismatches = %d, want 1", got.Mismatches)
	}
	if rows := r.query(`SELECT status FROM files WHERE remote_path = ?`, closedLog); len(rows) != 1 || rows[0] != "pending" {
		t.Fatalf("closed row = %v, want it pending for the store", rows)
	}
}

func TestRefresh_SealedEntryWithoutBytes_IsMirroredAsAFirstGenerationAndUnseals(t *testing.T) {
	// decideSealed with offset 0. The closed file was too large for the limit of 100 bytes (200
	// listed), so the entry was sealed without a byte taken. The active name then holds new content.
	// The hash of no bytes always matches, so only the offset tells it from a continuation. Catches:
	// an entry that stays sealed for ever and never mirrors the file, and the wrong reason.
	r := newRig(t, func(d *live.MirrorDeps) { d.MaxContentBytes = 100 })
	r.list(callLog, "m1", 5)
	file, packed := successor(t, "unused")
	file.Key.RemoteSize = 200
	absorbed, err := r.mirror.Absorb(ctx, jobOf("c1", callLog, "m1", 5), file, fetchOf(string(packed), nil), storeNothing, t0)
	if err != nil || !absorbed.Sealed {
		t.Fatalf("Absorb = %+v, %v; want sealed, left to the bulk lane", absorbed, err)
	}
	r.list(callLog, "m2", 6)
	outcome, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m2", 6), fetchOf("N1\nN2\n", nil), t0.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if want := (live.Outcome{Appended: 6, Started: live.ReasonFirst}); outcome != want {
		t.Fatalf("Outcome = %+v, want %+v", outcome, want)
	}
	entry := r.entry(callLog)
	if !entry.SealedAt.IsZero() || entry.Offset != 6 || r.read(entry.Generation.RelPath) != "N1\nN2\n" {
		t.Fatalf("entry = %+v", entry)
	}
}

func TestRefresh_SealedEntryWhoseContentContinues_StaysSealedAndAppendsNothing(t *testing.T) {
	// Decision 3: a match stays sealed. The new version of the active path starts with the sealed
	// content. Catches: an append to a sealed generation (the file would grow after its closed
	// copy), and an unseal.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	r.absorb(t, "L1\nL2\nL3\n", t0.Add(time.Minute))
	outcome := r.refresh(callLog, "m9", "L1\nL2\nL3\nL4\n", t0.Add(2*time.Minute))
	if outcome != (live.Outcome{}) {
		t.Fatalf("Outcome = %+v, want nothing", outcome)
	}
	if got := r.read(relFirst); got != "L1\nL2\nL3\n" || len(r.liveFiles()) != 1 {
		t.Fatalf("live file = %q, files %v", got, r.liveFiles())
	}
	entry := r.entry(callLog)
	if entry.SealedAt.IsZero() || entry.FetchedModified != "m9" || r.dueCount() != 0 {
		t.Fatalf("entry = %+v, due %d; want it sealed and not due", entry, r.dueCount())
	}
}

// ---------------------------------------------------------------------------------------------
// Absorb

func TestAbsorb_ClosedFileThatContinuesTheLiveCopy_AppendsTheRestSealsAndRecordsThePendingRow(t *testing.T) {
	// The live copy holds "L1\nL2\n" (6 bytes). The closed content is
	// "L1\nL2\nL3\nL4" (11 bytes, no final line feed). The rest "L3\nL4" is appended with one added
	// line feed (6 bytes). The entry is sealed with offset 11 and the hash of the 11 remote bytes
	// (the added line feed is not part of the remote content), the generation is closed as sealed,
	// the closed version is a pending files row,
	// and the node counts one unterminated closed call log. Catches: a
	// missing final line feed, a hash that includes it, a missing pending row, a double count,
	// and a missing count.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\npart", t0)
	sealAt := t0.Add(time.Hour)
	outcome := r.absorb(t, "L1\nL2\nL3\nL4", sealAt)
	if want := (live.Outcome{Appended: 6, Sealed: true, ClosedNew: true}); outcome != want {
		t.Fatalf("Outcome = %+v, want %+v", outcome, want)
	}
	if got := r.read(relFirst); got != "L1\nL2\nL3\nL4\n" {
		t.Fatalf("live file = %q, want the rest and a final line feed", got)
	}
	entry := r.entry(callLog)
	if entry.SealedAt.IsZero() || !entry.SealedAt.Equal(sealAt) || entry.SealReason != state.SealSuccessor ||
		entry.Offset != 11 || entry.PrefixSHA256 != sum("L1\nL2\nL3\nL4") {
		t.Fatalf("entry = %+v", entry)
	}
	if entry.Generation.CloseReason != state.CloseSealed || !entry.Generation.ClosedAt.Equal(sealAt) || entry.Generation.Size != 12 {
		t.Fatalf("generation = %+v, want size 12 and closed as sealed", entry.Generation)
	}
	row := r.query(`SELECT status, COALESCE(rel_path, '-'), remote_size, service, name FROM files WHERE remote_path = ?`, closedLog)
	_, packed := successor(t, "L1\nL2\nL3\nL4")
	want := fmt.Sprintf("pending|-|%d|%s|calllogs_00000001.txt.gz", len(packed), serviceCM)
	if len(row) != 1 || row[0] != want {
		t.Fatalf("files row = %v, want %s", row, want)
	}
	if got := r.counters("c1"); got.Unterminated != 1 {
		t.Fatalf("unterminated = %d, want 1 (the closed content has no final line feed)", got.Unterminated)
	}
}

func TestAbsorb_ContinuingClosedFile_HandsTheStagedContentToStoreAfterTheSeal(t *testing.T) {
	// The decoded bytes of the closed file go to the callback as they are, without the added
	// final line feed of the live copy. Catches: a callback that is not called, one that gets the live
	// bytes, and one that is called for a file that does not continue.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	file, packed := successor(t, "L1\nL2\nL3")
	var stored closedStore
	outcome, err := r.mirror.Absorb(ctx, jobOf("c1", callLog, "", 0), file, fetchOf(string(packed), nil), stored.store, t0.Add(time.Minute))
	if err != nil || !outcome.Sealed {
		t.Fatalf("Absorb = %+v, %v", outcome, err)
	}
	if stored.calls != 1 || stored.content != "L1\nL2\nL3" || stored.size != 8 {
		t.Fatalf("store = %+v, want one call with the 8 closed bytes", stored)
	}
}

func TestAbsorb_ClosedContentEndingInALineFeed_AddsNoLineFeed(t *testing.T) {
	// Catches: an extra blank line at the end of a sealed call log.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	outcome := r.absorb(t, "L1\nL2\nL3\n", t0.Add(time.Minute))
	if outcome.Appended != 3 || r.read(relFirst) != "L1\nL2\nL3\n" {
		t.Fatalf("Outcome = %+v, file = %q", outcome, r.read(relFirst))
	}
}

func TestAbsorb_ClosedFileThatDoesNotContinue_SealsAsMismatchAndHandsItToStore(t *testing.T) {
	// The closed content does not start with the live copy. The entry is sealed as
	// successor_mismatch, the live file is untouched, a mismatch is counted, the WARN names the
	// cause, the closed version is a pending files row, and store gets the closed file in full.
	// Catches: a rewrite generation started by the seal, a missing WARN, and a missing row (the
	// bulk lane would never fetch the file if store fails).
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	outcome := r.absorb(t, "X1\nL2\nL3\n", t0.Add(time.Hour))
	if want := (live.Outcome{Sealed: true, ClosedNew: true}); outcome != want {
		t.Fatalf("Outcome = %+v, want %+v", outcome, want)
	}
	if got := r.read(relFirst); got != "L1\nL2\n" || len(r.liveFiles()) != 1 {
		t.Fatalf("live file = %q, files %v; want it untouched", got, r.liveFiles())
	}
	entry := r.entry(callLog)
	if entry.SealedAt.IsZero() || entry.SealReason != state.SealSuccessorMismatch || entry.Offset != 6 ||
		entry.Generation.CloseReason != state.SealSuccessorMismatch {
		t.Fatalf("entry = %+v generation = %+v", entry, entry.Generation)
	}
	if rows := r.query(`SELECT COUNT(*) FROM files WHERE remote_path = ?`, closedLog); rows[0] != "1" {
		t.Fatalf("%s rows for the closed file, want the pending row", rows[0])
	}
	warnings := r.logs.Find("closed call log does not continue the live copy, stored in full")
	if len(warnings) != 1 || warnings[0].Level != slog.LevelWarn || warnings[0].Attrs["reason"] != "prefix" {
		t.Fatalf("log = %+v, want one WARN with reason prefix", warnings)
	}
	if got := r.counters("c1"); got.Mismatches != 1 {
		t.Fatalf("mismatches = %d, want 1", got.Mismatches)
	}
}

func TestAbsorb_ClosedFileThatCannotBeUsed_SealsAsMismatchWithTheCause(t *testing.T) {
	// ErrCorrupt, ErrSizeMismatch and ErrTooLarge (also from the listed-size pre-check) seal
	// the entry as successor_mismatch and leave the pending row to the bulk lane, with no store call. Catches: a corrupt file that is
	// retried for ever, one that is absorbed, a wrong cause in the WARN, and a transfer for a file
	// that is too large by its listing.
	big := pack(t, strings.Repeat("a", 199)+"\n")
	cases := []struct {
		name      string
		listed    int64
		body      []byte
		limit     int64
		cause     string
		wantFetch bool
	}{
		{"corrupt", 8, []byte("not gzip"), maxContent, "corrupt", true},
		{"listed-size-differs", 0, pack(t, "L1\nL2\nL3\n"), maxContent, "size_mismatch", true},
		{"listed-size-above-the-limit", 500, pack(t, "L1\n"), 100, "too_large", false},
		{"decoded-content-above-the-limit", int64(len(big)), big, 100, "too_large", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, func(d *live.MirrorDeps) { d.MaxContentBytes = c.limit })
			r.refresh(callLog, "m1", "L1\nL2\n", t0)
			file, _ := successor(t, "unused")
			file.Key.RemoteSize = c.listed
			if c.name == "listed-size-differs" {
				file.Key.RemoteSize = int64(len(c.body)) + 1
			}
			calls := 0
			var stored closedStore
			outcome, err := r.mirror.Absorb(ctx, jobOf("c1", callLog, "", 0), file, fetchOf(string(c.body), &calls), stored.store, t0.Add(time.Hour))
			if err != nil || outcome != (live.Outcome{Sealed: true, ClosedNew: true}) {
				t.Fatalf("Absorb = %+v, %v; want sealed without a store call", outcome, err)
			}
			if (calls == 1) != c.wantFetch {
				t.Fatalf("%d transfers, want fetch = %v", calls, c.wantFetch)
			}
			entry := r.entry(callLog)
			if entry.SealReason != state.SealSuccessorMismatch || r.read(relFirst) != "L1\nL2\n" {
				t.Fatalf("entry = %+v, live file = %q", entry, r.read(relFirst))
			}
			warnings := r.logs.Find("closed call log does not continue the live copy, stored in full")
			if len(warnings) != 1 || warnings[0].Attrs["reason"] != c.cause {
				t.Fatalf("log = %+v, want one WARN with reason %s", warnings, c.cause)
			}
			if stored.calls != 0 {
				t.Fatalf("store was called %d times, want none", stored.calls)
			}
			if rows := r.query(`SELECT COUNT(*) FROM files WHERE remote_path = ?`, closedLog); rows[0] != "1" {
				t.Fatalf("%s rows for the closed file", rows[0])
			}
			if got := r.counters("c1"); got.Mismatches != 1 {
				t.Fatalf("mismatches = %d, want 1", got.Mismatches)
			}
			r.noTemporaryFiles()
		})
	}
}

func TestAbsorb_FileGoneOrNodeFault_LeavesTheEntryUnsealedAndRecordsNothing(t *testing.T) {
	// ErrFileGone records nothing and the entry stays unsealed. The faults of the node are
	// returned. Catches: a seal after a failed fetch (the call log would never be absorbed), and an
	// error text on the entry.
	cases := []struct {
		name    string
		cause   error
		wantErr bool
	}{
		{"file-gone", fmt.Errorf("%w: x", cucm.ErrFileGone), false},
		{"auth", cucm.ErrAuth, true},
		{"throttled", cucm.ErrThrottled, true},
		{"unavailable", cucm.ErrUnavailable, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, nil)
			r.refresh(callLog, "m1", "L1\nL2\n", t0)
			file, _ := successor(t, "L1\nL2\nL3\n")
			outcome, err := r.mirror.Absorb(ctx, jobOf("c1", callLog, "", 0), file, failingFetch(c.cause), storeNothing, t0.Add(time.Hour))
			if (err != nil) != c.wantErr || (err != nil && !errors.Is(err, c.cause)) || outcome != (live.Outcome{Retry: true}) {
				t.Fatalf("Absorb = %+v, %v", outcome, err)
			}
			entry := r.entry(callLog)
			if !entry.SealedAt.IsZero() || entry.LastError != "" {
				t.Fatalf("entry = %+v, want it open and without error", entry)
			}
			if rows := r.query(`SELECT COUNT(*) FROM files WHERE remote_path = ?`, closedLog); rows[0] != "0" {
				t.Fatalf("a row was inserted")
			}
		})
	}
}

func TestAbsorb_NoEntryOrAlreadySealed_IsDroppedForARetry(t *testing.T) {
	// A closed file is absorbed only by an entry that is not sealed. Catches: a second absorb of the
	// same call log that appends again, and an absorb without an entry.
	r := newRig(t, nil)
	if outcome := r.absorb(t, "L1\n", t0); outcome != (live.Outcome{Dropped: true, Retry: true}) {
		t.Fatalf("without entry: Outcome = %+v", outcome)
	}
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	if outcome := r.absorb(t, "L1\nL2\nL3\n", t0.Add(time.Minute)); !outcome.Sealed {
		t.Fatalf("first absorb: %+v", outcome)
	}
	calls := 0
	file, packed := successor(t, "L1\nL2\nL3\nL4\n")
	outcome, err := r.mirror.Absorb(ctx, jobOf("c1", callLog, "", 0), file, fetchOf(string(packed), &calls), storeNothing, t0.Add(2*time.Minute))
	if err != nil || outcome != (live.Outcome{Dropped: true, Retry: true}) || calls != 0 {
		t.Fatalf("second absorb = %+v, %v after %d transfers; want a dropped retry without a transfer", outcome, err, calls)
	}
	if got := r.read(relFirst); got != "L1\nL2\nL3\n" {
		t.Fatalf("live file = %q", got)
	}
}

func TestAbsorb_EntryThatTookNothing_MirrorsTheWholeContentAndSeals(t *testing.T) {
	// The entry exists (listed) but was never fetched. The closed content "A\nB" goes into a first
	// generation with a final line feed. Catches: a seal without a generation (the row would refer to
	// nothing), and the content lost.
	r := newRig(t, nil)
	r.list(callLog, "m1", 4)
	outcome := r.absorb(t, "A\nB", t0)
	if want := (live.Outcome{Appended: 4, Started: live.ReasonFirst, Sealed: true, ClosedNew: true}); outcome != want {
		t.Fatalf("Outcome = %+v, want %+v", outcome, want)
	}
	if got := r.read(relFirst); got != "A\nB\n" {
		t.Fatalf("live file = %q", got)
	}
	if rows := r.query(`SELECT status FROM files WHERE remote_path = ?`, closedLog); len(rows) != 1 || rows[0] != "pending" {
		t.Fatalf("closed row = %v", rows)
	}
}

func TestAbsorb_ExpiredGeneration_AppendsTheRestToANewGeneration(t *testing.T) {
	// The live copy expired (1 h) before the call log closed. The rest "L3\n"
	// goes to a new generation. Catches: an append to an expired or
	// removed file.
	r := newRig(t, func(d *live.MirrorDeps) { d.MaxAges.PerCluster = map[string]time.Duration{"c1": time.Hour} })
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	outcome := r.absorb(t, "L1\nL2\nL3\n", t0.Add(2*time.Hour))
	if outcome.Started != live.ReasonExpired || !outcome.Sealed || outcome.Appended != 3 {
		t.Fatalf("Outcome = %+v", outcome)
	}
	entry := r.entry(callLog)
	if entry.Generation.RelPath == relFirst || r.read(entry.Generation.RelPath) != "L3\n" || r.read(relFirst) != "L1\nL2\n" {
		t.Fatalf("generation %s = %q, old = %q", entry.Generation.RelPath, r.read(entry.Generation.RelPath), r.read(relFirst))
	}
	if rows := r.query(`SELECT status FROM files WHERE remote_path = ?`, closedLog); len(rows) != 1 || rows[0] != "pending" {
		t.Fatalf("closed row = %v, want it pending", rows)
	}
}

// ---------------------------------------------------------------------------------------------
// Sweep

func TestSweep_ExpiryUsesTheLiveMaxAgeOfTheClusterOfEachFile(t *testing.T) {
	// Created at t0 in three clusters: c1 has 1 h, c2 has 48 h, and c3 has no entry in the
	// configuration, so it uses 24 h. A sweep one millisecond before 1 h removes nothing; at 1 h
	// only c1's file goes; at 24 h c3's; at 48 h c2's. The row gets removed_at and the reason idle,
	// the file is gone, and live_removed counts. Catches: one age for all clusters, a default that
	// is not 24 h, ">" in the comparison, a file that stays after the row says removed, and a row
	// that is not marked.
	r := newRig(t, func(d *live.MirrorDeps) {
		d.MaxAges.PerCluster = map[string]time.Duration{"c1": time.Hour, "c2": 48 * time.Hour}
	})
	rels := map[string]string{}
	for _, cluster := range []string{"c1", "c2", "c3"} {
		r.refreshIn(cluster, callLog, "m1", "L1\nL2\n", t0)
		rels[cluster] = "live/" + cluster + "/n1/CiscoCallManager/calllogs_00000001~g20261120T101500Z.txt"
	}
	steps := []struct {
		after   time.Duration
		removed int
		gone    []string
	}{
		{time.Hour - time.Millisecond, 0, nil},
		{time.Hour, 1, []string{"c1"}},
		{24*time.Hour - time.Millisecond, 0, []string{"c1"}},
		{24 * time.Hour, 1, []string{"c1", "c3"}},
		{48 * time.Hour, 1, []string{"c1", "c2", "c3"}},
	}
	for _, step := range steps {
		result, err := r.mirror.Sweep(ctx, t0.Add(step.after))
		if err != nil {
			t.Fatalf("Sweep at %v: %v", step.after, err)
		}
		if result.Removed != step.removed || result.Failed != 0 || result.Orphans != 0 {
			t.Fatalf("Sweep at %v = %+v, want %d removed", step.after, result, step.removed)
		}
		for cluster, rel := range rels {
			if gone := slices.Contains(step.gone, cluster); r.exists(rel) == gone {
				t.Fatalf("at %v: file of %s exists = %v, want %v", step.after, cluster, r.exists(rel), !gone)
			}
		}
	}
	generation := r.entry(callLog).Generation
	if generation.RemoveReason != "idle" || !generation.RemovedAt.Equal(t0.Add(time.Hour)) {
		t.Fatalf("generation of c1 = %+v, want removed at t0 + 1 h as idle", generation)
	}
	for _, cluster := range []string{"c1", "c2", "c3"} {
		if got := r.counters(cluster).Removed; got != 1 {
			t.Errorf("live_removed of %s = %d, want 1", cluster, got)
		}
	}
	if got := r.logs.Find("live file removed"); len(got) != 3 || got[0].Level != slog.LevelInfo || got[0].Attrs["reason"] != "idle" {
		t.Fatalf("log = %+v, want three INFO records with reason idle", got)
	}
}

func TestSweep_LastChangeIsTheLastAppend_SoAGrowingFileIsNotRemoved(t *testing.T) {
	// A generation created at t0 and appended to at t0 + 23 h is removed at t0 + 47 h, not at 24 h.
	// Catches: expiry measured from the creation only.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	r.refresh(callLog, "m2", "L1\nL2\nL3\n", t0.Add(23*time.Hour))
	if result, _ := r.mirror.Sweep(ctx, t0.Add(24*time.Hour)); result.Removed != 0 || !r.exists(relFirst) {
		t.Fatalf("Sweep at 24 h = %+v, file exists %v; want nothing removed", result, r.exists(relFirst))
	}
	if result, _ := r.mirror.Sweep(ctx, t0.Add(47*time.Hour)); result.Removed != 1 || r.exists(relFirst) {
		t.Fatalf("Sweep at 47 h = %+v, file exists %v; want the file removed", result, r.exists(relFirst))
	}
}

func TestSweep_RemoveReason_IsSupersededSealedOrIdle(t *testing.T) {
	// The sweep stores one remove reason per generation: superseded, sealed or idle. A rewritten
	// file leaves a superseded generation, a sealed call log a sealed one, and the rest are idle.
	// Catches: one reason for all.
	r := newRig(t, nil)
	other := tomcatRoot + "catalina.out"
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	r.refresh(callLog, "m2", "N1\nN2\nN3\n", t0.Add(time.Second))
	r.refresh(other, "m1", "T1\n", t0)
	rewritten := r.entry(callLog).Generation.RelPath
	sealedPath := "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000002.txt.gzo"
	r.refresh(sealedPath, "m1", "S1\n", t0)
	file, packed := successor(t, "S1\nS2\n")
	file.Key.RemotePath = "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000002.txt.gz"
	if out, err := r.mirror.Absorb(ctx, jobOf("c1", sealedPath, "", 0), file, fetchOf(string(packed), nil), storeNothing, t0.Add(2*time.Second)); err != nil || !out.Sealed {
		t.Fatalf("Absorb = %+v, %v", out, err)
	}
	result, err := r.mirror.Sweep(ctx, t0.Add(48*time.Hour))
	if err != nil || result.Removed != 4 {
		t.Fatalf("Sweep = %+v, %v; want 4 removed", result, err)
	}
	reasons := r.query(`SELECT rel_path, remove_reason FROM live_generations ORDER BY rel_path`)
	want := []string{
		relFirst + "|superseded",
		"live/c1/n1/CiscoCallManager/calllogs_00000002~g20261120T101500Z.txt|sealed",
		rewritten + "|idle",
		"live/c1/n1/CiscoTomcat/catalina~g20261120T101500Z.out|idle",
	}
	slices.Sort(want)
	if !slices.Equal(reasons, want) {
		t.Fatalf("remove reasons = %v\nwant %v", reasons, want)
	}
}

func TestSweep_Orphans_AreRemovedOnlyWhenOlderThanTheMaxAgeOfTheirCluster(t *testing.T) {
	// A file below live/ that no row names (a crash between the create and the commit). The age is
	// the live_max_age of the cluster in its path: c1 has 24 h, c2 has 48 h. "Older than" is strict:
	// n - 1 s kept, exactly n kept, n + 1 s removed. Catches: an inclusive comparison, one age for
	// all clusters, an orphan that is kept for ever, a file that a row names (an old modification
	// time but a young generation) that is removed as an orphan, and a missing counter and WARN.
	r := newRig(t, func(d *live.MirrorDeps) {
		d.MaxAges.PerCluster = map[string]time.Duration{"c1": 24 * time.Hour, "c2": 48 * time.Hour}
	})
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	now := t0.Add(10 * time.Minute)
	named := filepath.Join(r.root, filepath.FromSlash(relFirst))
	if err := os.Chtimes(named, now.Add(-100*time.Hour), now.Add(-100*time.Hour)); err != nil {
		t.Fatal(err)
	}
	orphans := map[string]time.Duration{
		"live/c1/n1/CiscoTomcat/young~g1.out":    24*time.Hour - time.Second,
		"live/c1/n1/CiscoTomcat/exact~g1.out":    24 * time.Hour,
		"live/c1/n1/CiscoTomcat/old~g1.out":      24*time.Hour + time.Second,
		"live/c2/n1/CiscoTomcat/c2-young~g1.out": 30 * time.Hour,
		"live/c2/n1/CiscoTomcat/c2-old~g1.out":   48*time.Hour + time.Second,
	}
	for rel, age := range orphans {
		if _, err := r.spool.AppendLive(rel, strings.NewReader("x\n"), true); err != nil {
			t.Fatal(err)
		}
		modified := now.Add(-age)
		if err := os.Chtimes(filepath.Join(r.root, filepath.FromSlash(rel)), modified, modified); err != nil {
			t.Fatal(err)
		}
	}
	result, err := r.mirror.Sweep(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	if result.Orphans != 2 || result.Removed != 0 || result.Failed != 0 {
		t.Fatalf("Sweep = %+v, want 2 orphans removed", result)
	}
	wantKept := map[string]bool{
		"live/c1/n1/CiscoTomcat/young~g1.out": true, "live/c1/n1/CiscoTomcat/exact~g1.out": true,
		"live/c2/n1/CiscoTomcat/c2-young~g1.out": true, relFirst: true,
	}
	for rel := range orphans {
		if wantKept[rel] != r.exists(rel) {
			t.Errorf("%s exists = %v, want %v", rel, r.exists(rel), wantKept[rel])
		}
	}
	if !r.exists(relFirst) {
		t.Fatal("a file that a generation row names was removed as an orphan")
	}
	if got := r.counters("c1").Orphans; got != 1 {
		t.Fatalf("live_orphan of c1 = %d, want 1", got)
	}
	if got := r.counters("c2").Orphans; got != 1 {
		t.Fatalf("live_orphan of c2 = %d, want 1", got)
	}
	if got := r.logs.Find("live orphan removed"); len(got) != 2 || got[0].Level != slog.LevelWarn {
		t.Fatalf("log = %+v, want two WARN records", got)
	}
}

func TestSweep_PathBelowLiveThatIsNoLivePath_IsLeftAloneAndReportedOnce(t *testing.T) {
	// A path that is not a valid live path is left alone and logged at ERROR once. Catches:
	// the removal of a file that the producer does not own, an ERROR per sweep, and a missing report.
	r := newRig(t, nil)
	stray := []string{"live/stray.txt", "live/c1/n1/short.txt"}
	for _, rel := range stray {
		if _, err := r.spool.AppendLive(rel, strings.NewReader("x\n"), true); err != nil {
			t.Fatal(err)
		}
		old := t0.Add(-1000 * time.Hour)
		if err := os.Chtimes(filepath.Join(r.root, filepath.FromSlash(rel)), old, old); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		result, err := r.mirror.Sweep(ctx, t0)
		if err != nil || result != (live.SweepResult{}) {
			t.Fatalf("Sweep = %+v, %v; want nothing done", result, err)
		}
	}
	for _, rel := range stray {
		if !r.exists(rel) {
			t.Errorf("%s was removed", rel)
		}
	}
	errorsLogged := r.logsAt(slog.LevelError)
	if len(errorsLogged) != 2 {
		t.Fatalf("%d ERROR records after two sweeps, want one per path: %+v", len(errorsLogged), errorsLogged)
	}
}

// failingRemove wraps the spool and fails the first removals.
type failingRemove struct {
	live.Files
	failures int
	calls    int
}

func (f *failingRemove) RemoveLive(relPath string) error {
	f.calls++
	if f.failures > 0 {
		f.failures--
		return errors.New("device busy")
	}
	return f.Files.RemoveLive(relPath)
}

func TestSweep_FailedRemoval_IsCountedLoggedAndRetriedAtTheNextSweep(t *testing.T) {
	// A failure logs ERROR "live file not removed" and is retried. The row is not marked
	// removed while the file is there. Catches: a row that is marked removed although the file stays
	// (it would never be removed), a failure that is not counted, and a retry that does not happen.
	var wrapper *failingRemove
	r := newRig(t, func(d *live.MirrorDeps) {
		wrapper = &failingRemove{Files: d.Files, failures: 1}
		d.Files = wrapper
	})
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	later := t0.Add(25 * time.Hour)
	result, err := r.mirror.Sweep(ctx, later)
	if err != nil || result.Failed != 1 || result.Removed != 0 {
		t.Fatalf("first Sweep = %+v, %v; want 1 failure", result, err)
	}
	if !r.exists(relFirst) || !r.entry(callLog).Generation.RemovedAt.IsZero() {
		t.Fatal("after a failed removal the file or the row is gone")
	}
	if got := r.logs.Find("live file not removed"); len(got) != 1 || got[0].Level != slog.LevelError || got[0].Attrs["reason"] != "idle" {
		t.Fatalf("log = %+v, want one ERROR", got)
	}
	result, err = r.mirror.Sweep(ctx, later.Add(time.Minute))
	if err != nil || result.Removed != 1 || result.Failed != 0 {
		t.Fatalf("second Sweep = %+v, %v; want the removal retried and done", result, err)
	}
	if r.exists(relFirst) || r.entry(callLog).Generation.RemovedAt.IsZero() {
		t.Fatal("after the retry the file or the row is still there")
	}
	if got := r.counters("c1").Removed; got != 1 {
		t.Fatalf("live_removed = %d, want 1", got)
	}
}

func TestSweep_FileAlreadyGone_CountsAsRemoved(t *testing.T) {
	// A missing file counts as removed (RemoveLive), so the row is marked and the sweep does not loop.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	if err := os.Remove(filepath.Join(r.root, filepath.FromSlash(relFirst))); err != nil {
		t.Fatal(err)
	}
	result, err := r.mirror.Sweep(ctx, t0.Add(25*time.Hour))
	if err != nil || result.Removed != 1 || result.Failed != 0 {
		t.Fatalf("Sweep = %+v, %v", result, err)
	}
	if r.entry(callLog).Generation.RemovedAt.IsZero() {
		t.Fatal("the row is not marked removed")
	}
}

func TestSweep_PurgesRowsOnlyLongAfterTheRemoval(t *testing.T) {
	// Rows are purged after 14 days. After a rewrite the sweep removes both generations at
	// t0 + 25 h. A sweep one hour later purges nothing. A sweep after more than 14 days purges the
	// generations of the entry and the entry itself (no full listing showed it): 3 rows. Catches: a
	// purge on the same sweep as the removal (a refresh would find no state), and one that never
	// happens.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	r.refresh(callLog, "m2", "N1\nN2\nN3\n", t0.Add(time.Second))
	removedAt := t0.Add(25 * time.Hour)
	first, err := r.mirror.Sweep(ctx, removedAt)
	if err != nil || first.Removed != 2 || first.Purged != 0 {
		t.Fatalf("Sweep = %+v, %v; want 2 removed and nothing purged", first, err)
	}
	second, err := r.mirror.Sweep(ctx, removedAt.Add(time.Hour))
	if err != nil || second.Purged != 0 || second.Removed != 0 {
		t.Fatalf("Sweep an hour later = %+v, %v", second, err)
	}
	third, err := r.mirror.Sweep(ctx, removedAt.Add(15*24*time.Hour))
	if err != nil || third.Purged != 3 {
		t.Fatalf("Sweep after 15 days = %+v, %v; want 3 rows purged", third, err)
	}
}

func TestNewMirror_NonPositiveDefaultMaxAge_Panics(t *testing.T) {
	// Catches: a zero default silently treating every live file as expired.
	defer func() {
		if recover() == nil {
			t.Fatal("NewMirror with MaxAges.Default 0 did not panic")
		}
	}()
	live.NewMirror(live.MirrorDeps{MaxAges: config.MaxAges{}})
}
