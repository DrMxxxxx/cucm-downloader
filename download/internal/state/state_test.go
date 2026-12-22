package state_test

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"

	_ "modernc.org/sqlite" // the raw connection of lostReason and the schema test
)

var (
	ctx = context.Background()
	t0  = time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)
)

func newStore(t *testing.T) (*state.Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "state.db")
	store, err := state.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, path
}

func keyOf(remotePath, modified string, size int64) state.FileKey {
	return state.FileKey{Cluster: "c1", Node: "n1", RemotePath: remotePath, RemoteModified: modified, RemoteSize: size}
}

func discoverFile(key state.FileKey) state.DiscoveredFile {
	return state.DiscoveredFile{Key: key, Service: "SDL", Name: "a.gz", Priority: 1}
}

func mustDiscover(t *testing.T, s *state.Store, key state.FileKey, full bool, now time.Time) state.DiscoverResult {
	t.Helper()
	result, err := s.Discover(ctx, []state.DiscoveredFile{discoverFile(key)}, full, now)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	return result
}

// mustStore takes a version through discover and stored, with the given stored size and time.
func mustStore(t *testing.T, s *state.Store, key state.FileKey, size int64, at time.Time) {
	t.Helper()
	mustDiscover(t, s, key, false, at)
	info := state.StoredInfo{RelPath: "logs/" + key.RemotePath, SHA256: "x", Size: size}
	if err := s.MarkStored(ctx, key, info, at); err != nil {
		t.Fatalf("MarkStored: %v", err)
	}
}

func tasks(t *testing.T, s *state.Store, now time.Time) []state.Task {
	t.Helper()
	got, err := s.NextTasks(ctx, "c1", "n1", 100, now)
	if err != nil {
		t.Fatalf("NextTasks: %v", err)
	}
	return got
}

func report(t *testing.T, s *state.Store, now time.Time) state.Report {
	t.Helper()
	got, err := s.Report(ctx, now)
	if err != nil {
		t.Fatalf("Report: %v", err)
	}
	return got
}

func cluster(t *testing.T, s *state.Store, name string) state.ClusterReport {
	t.Helper()
	for _, c := range report(t, s, t0).Clusters {
		if c.Cluster == name {
			return c
		}
	}
	t.Fatalf("cluster %s not in report", name)
	return state.ClusterReport{}
}

// rawDB opens a second, read-only connection, to read columns the API does not expose.
func rawDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	target := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", target.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func lostReason(t *testing.T, path, remotePath, modified string) string {
	t.Helper()
	var reason sql.NullString
	err := rawDB(t, path).QueryRow(
		`SELECT lost_reason FROM files WHERE remote_path = ? AND remote_modified = ?`,
		remotePath, modified).Scan(&reason)
	if err != nil {
		t.Fatalf("lost_reason: %v", err)
	}
	if !reason.Valid {
		return "<null>"
	}
	return reason.String
}

func TestDiscover_NewKey_BecomesPendingAndDue(t *testing.T) {
	// Catches: a discovered file that is not offered as a task, or offered with wrong fields.
	s, _ := newStore(t)
	key := keyOf("/a/f1.gz", "m1", 10)
	result := mustDiscover(t, s, key, false, t0)
	if want := (state.DiscoverResult{New: 1}); result != want {
		t.Fatalf("result = %+v, want %+v", result, want)
	}
	want := []state.Task{{Key: key, Service: "SDL", Name: "a.gz", Priority: 1, Attempts: 0, FirstSeenAt: t0}}
	if got := tasks(t, s, t0); !reflect.DeepEqual(got, want) {
		t.Fatalf("tasks = %+v, want %+v", got, want)
	}
}

func TestDiscover_SameKeyTwice_CountsNothingNew(t *testing.T) {
	// Catches: a duplicate listing entry creating a second row.
	s, _ := newStore(t)
	key := keyOf("/a/f1.gz", "m1", 10)
	mustDiscover(t, s, key, false, t0)
	if got := mustDiscover(t, s, key, false, t0.Add(time.Minute)); got != (state.DiscoverResult{}) {
		t.Fatalf("second result = %+v, want zero", got)
	}
	if got := cluster(t, s, "c1"); got.Pending != 1 {
		t.Fatalf("pending = %d, want 1", got.Pending)
	}
}

func TestDiscover_KnownLostKey_IsNotResurrected(t *testing.T) {
	// Catches: a listing that still shows a lost version turning it pending again.
	s, _ := newStore(t)
	key := keyOf("/a/f1.gz", "m1", 10)
	mustDiscover(t, s, key, false, t0)
	if err := s.MarkLost(ctx, key, "gone", t0); err != nil {
		t.Fatal(err)
	}
	if got := mustDiscover(t, s, key, true, t0.Add(time.Hour)); got != (state.DiscoverResult{}) {
		t.Fatalf("result = %+v, want zero", got)
	}
	got := cluster(t, s, "c1")
	if got.Lost != 1 || got.Pending != 0 || len(tasks(t, s, t0.Add(time.Hour))) != 0 {
		t.Fatalf("lost=%d pending=%d, want 1 and 0", got.Lost, got.Pending)
	}
}

func TestDiscover_NewVersionOfPath_LosesOpenOlderVersionAsSuperseded(t *testing.T) {
	// Catches: an older open version staying downloadable (it would store new content under the
	// old version), or the reason not being "superseded".
	s, path := newStore(t)
	old := keyOf("/a/f1.gz", "m1", 10)
	next := keyOf("/a/f1.gz", "m2", 12)
	other := keyOf("/a/f2.gz", "m1", 10)
	mustDiscover(t, s, old, false, t0)
	mustDiscover(t, s, other, false, t0)
	if _, err := s.MarkFailed(ctx, old, errors.New("boom"), t0); err != nil {
		t.Fatal(err)
	}
	result := mustDiscover(t, s, next, false, t0.Add(time.Minute))
	if want := (state.DiscoverResult{New: 1, Superseded: 1}); result != want {
		t.Fatalf("result = %+v, want %+v", result, want)
	}
	if got := lostReason(t, path, "/a/f1.gz", "m1"); got != "superseded" {
		t.Fatalf("lost_reason = %q, want superseded", got)
	}
	// Only the new version and the unrelated path stay open.
	got := cluster(t, s, "c1")
	if got.Lost != 1 || got.Pending != 2 || got.Failed != 0 {
		t.Fatalf("lost=%d pending=%d failed=%d, want 1, 2, 0", got.Lost, got.Pending, got.Failed)
	}
}

func TestDiscover_NewVersionOfPath_LeavesStoredVersionAlone(t *testing.T) {
	// Catches: superseding a stored file, which would hide an unread file from retention.
	s, _ := newStore(t)
	old := keyOf("/a/f1.gz", "m1", 10)
	mustStore(t, s, old, 10, t0)
	result := mustDiscover(t, s, keyOf("/a/f1.gz", "m2", 12), false, t0.Add(time.Minute))
	if want := (state.DiscoverResult{New: 1}); result != want {
		t.Fatalf("result = %+v, want %+v", result, want)
	}
	if got := cluster(t, s, "c1"); got.Stored != 1 || got.Lost != 0 {
		t.Fatalf("stored=%d lost=%d, want 1 and 0", got.Stored, got.Lost)
	}
}

func TestDiscover_SamePathOnOtherNode_IsNotSuperseded(t *testing.T) {
	// Catches: the supersede rule ignoring cluster and node.
	s, _ := newStore(t)
	a := keyOf("/a/f1.gz", "m1", 10)
	b := a
	b.Node = "n2"
	b.RemoteModified = "m2"
	mustDiscover(t, s, a, false, t0)
	mustDiscover(t, s, b, false, t0)
	if got := cluster(t, s, "c1"); got.Pending != 2 || got.Lost != 0 {
		t.Fatalf("pending=%d lost=%d, want 2 and 0", got.Pending, got.Lost)
	}
}

func TestMarkStored_SupersededVersionWithRunningDownload_IsStored(t *testing.T) {
	// Catches: a download that finished after a newer version appeared being refused, or
	// the lost reason surviving the transition.
	s, path := newStore(t)
	old := keyOf("/a/f1.gz", "m1", 10)
	mustDiscover(t, s, old, false, t0)
	mustDiscover(t, s, keyOf("/a/f1.gz", "m2", 12), false, t0)
	if err := s.MarkStored(ctx, old, state.StoredInfo{RelPath: "logs/x", SHA256: "h", Size: 10}, t0); err != nil {
		t.Fatalf("MarkStored: %v", err)
	}
	if got := lostReason(t, path, "/a/f1.gz", "m1"); got != "<null>" {
		t.Fatalf("lost_reason = %q, want it cleared", got)
	}
	if got := cluster(t, s, "c1"); got.Stored != 1 || got.Lost != 0 || got.Pending != 1 {
		t.Fatalf("stored=%d lost=%d pending=%d, want 1, 0, 1", got.Stored, got.Lost, got.Pending)
	}
}

func TestMarkStored_LostForAnotherReason_IsRefused(t *testing.T) {
	// Catches: any lost row being accepted as stored.
	s, _ := newStore(t)
	key := keyOf("/a/f1.gz", "m1", 10)
	mustDiscover(t, s, key, false, t0)
	if err := s.MarkLost(ctx, key, "gone", t0); err != nil {
		t.Fatal(err)
	}
	err := s.MarkStored(ctx, key, state.StoredInfo{RelPath: "logs/x"}, t0)
	if !errors.Is(err, state.ErrInvalidTransition) {
		t.Fatalf("err = %v, want ErrInvalidTransition", err)
	}
	if got := cluster(t, s, "c1"); got.Stored != 0 {
		t.Fatalf("stored = %d, want 0", got.Stored)
	}
}

func TestMarkStored_AlreadyStoredOrUnknown_IsRefused(t *testing.T) {
	// Catches: a second MarkStored overwriting the recorded file, and a missing row passing.
	s, _ := newStore(t)
	key := keyOf("/a/f1.gz", "m1", 10)
	mustStore(t, s, key, 10, t0)
	if err := s.MarkStored(ctx, key, state.StoredInfo{}, t0); !errors.Is(err, state.ErrInvalidTransition) {
		t.Fatalf("again: err = %v, want ErrInvalidTransition", err)
	}
	unknown := keyOf("/nope", "m", 1)
	if err := s.MarkStored(ctx, unknown, state.StoredInfo{}, t0); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("unknown: err = %v, want ErrNotFound", err)
	}
}

func TestMarkFailed_BackoffSchedule_FollowsOneToSixtyMinutes(t *testing.T) {
	// Catches: a wrong backoff step, an off-by-one in the due check, or a failed file being
	// treated as stored. Expected delays are the retry backoff: 1 minute doubling up to 1 hour.
	s, _ := newStore(t)
	key := keyOf("/a/f1.gz", "m1", 10)
	mustDiscover(t, s, key, false, t0)
	delays := []time.Duration{1, 2, 4, 8, 16, 32, 60, 60, 60}
	for index, minutes := range delays {
		attempt := index + 1
		delay := minutes * time.Minute
		status, err := s.MarkFailed(ctx, key, errors.New("boom"), t0)
		if err != nil || status != state.StatusFailed {
			t.Fatalf("attempt %d: status=%q err=%v, want failed", attempt, status, err)
		}
		if got := tasks(t, s, t0.Add(delay-time.Millisecond)); len(got) != 0 {
			t.Fatalf("attempt %d: due before %v", attempt, delay)
		}
		got := tasks(t, s, t0.Add(delay))
		if len(got) != 1 || got[0].Attempts != attempt {
			t.Fatalf("attempt %d: tasks at the delay = %+v", attempt, got)
		}
	}
	if got := cluster(t, s, "c1"); got.Stored != 0 || got.Failed != 1 {
		t.Fatalf("stored=%d failed=%d, want 0 and 1", got.Stored, got.Failed)
	}
}

func TestMarkFailed_TenthAttempt_LosesFileWithExhaustedReason(t *testing.T) {
	// Catches: endless retries, or the limit being 9 or 11 attempts.
	s, path := newStore(t)
	key := keyOf("/a/f1.gz", "m1", 10)
	mustDiscover(t, s, key, false, t0)
	for attempt := 1; attempt < 10; attempt++ { // the limit is 10 attempts, not read from the code
		if status, _ := s.MarkFailed(ctx, key, errors.New("boom"), t0); status != state.StatusFailed {
			t.Fatalf("attempt %d: status = %q, want failed", attempt, status)
		}
	}
	status, err := s.MarkFailed(ctx, key, errors.New("boom"), t0)
	if err != nil || status != state.StatusLost {
		t.Fatalf("attempt 10: status=%q err=%v, want lost", status, err)
	}
	if got := lostReason(t, path, "/a/f1.gz", "m1"); got != "attempts_exhausted" {
		t.Fatalf("lost_reason = %q", got)
	}
	if got := tasks(t, s, t0.Add(24*time.Hour)); len(got) != 0 {
		t.Fatalf("lost file still due: %+v", got)
	}
}

func TestMarkFailedAndMarkLost_StoredRow_AreRefused(t *testing.T) {
	// Catches: a late failure report turning a stored file into failed or lost.
	s, _ := newStore(t)
	key := keyOf("/a/f1.gz", "m1", 10)
	mustStore(t, s, key, 10, t0)
	if _, err := s.MarkFailed(ctx, key, errors.New("x"), t0); !errors.Is(err, state.ErrInvalidTransition) {
		t.Fatalf("MarkFailed err = %v", err)
	}
	if err := s.MarkLost(ctx, key, "gone", t0); !errors.Is(err, state.ErrInvalidTransition) {
		t.Fatalf("MarkLost err = %v", err)
	}
	if got := cluster(t, s, "c1"); got.Stored != 1 {
		t.Fatalf("stored = %d, want 1", got.Stored)
	}
}

func TestNextTasks_Order_IsPriorityThenFirstSeen(t *testing.T) {
	// Catches: a wrong download order: priority 1 first, then older first_seen.
	s, _ := newStore(t)
	add := func(name string, priority int, seen time.Time) {
		_, err := s.Discover(ctx, []state.DiscoveredFile{{
			Key: keyOf("/a/"+name, "m", 1), Service: "S", Name: name, Priority: priority,
		}}, false, seen)
		if err != nil {
			t.Fatal(err)
		}
	}
	add("low-old", 2, t0)
	add("high-new", 1, t0.Add(2*time.Minute))
	add("high-old", 1, t0.Add(time.Minute))
	var names []string
	for _, task := range tasks(t, s, t0.Add(time.Hour)) {
		names = append(names, task.Name)
	}
	if want := []string{"high-old", "high-new", "low-old"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("order = %v, want %v", names, want)
	}
	if limited, _ := s.NextTasks(ctx, "c1", "n1", 2, t0.Add(time.Hour)); len(limited) != 2 {
		t.Fatalf("limit 2 returned %d tasks", len(limited))
	}
	if _, err := s.NextTasks(ctx, "c1", "n1", 0, t0); err == nil {
		t.Fatal("limit 0 was accepted")
	}
}

func TestEviction_TwoSteps_EndsEvictedAndNeverIngested(t *testing.T) {
	// Catches: an evicting row being allowed to become ingested, a skipped evicting step, and
	// unknown reasons being stored.
	s, _ := newStore(t)
	mustStore(t, s, keyOf("/a/f1.gz", "m1", 10), 10, t0)
	page, err := s.StoredPage(ctx, 0, 10)
	if err != nil || len(page) != 1 {
		t.Fatalf("StoredPage = %+v, %v", page, err)
	}
	id := page[0].ID

	if err := s.MarkEvicted(ctx, id, t0); !errors.Is(err, state.ErrInvalidTransition) {
		t.Fatalf("MarkEvicted from stored: err = %v, want ErrInvalidTransition", err)
	}
	if err := s.MarkEvicting(ctx, id, "because"); err == nil {
		t.Fatal("unknown reason accepted")
	}
	if err := s.MarkEvicting(ctx, id, state.EvictMaxAge); err != nil {
		t.Fatalf("MarkEvicting: %v", err)
	}
	if err := s.MarkIngested(ctx, id, t0); !errors.Is(err, state.ErrInvalidTransition) {
		t.Fatalf("MarkIngested from evicting: err = %v, want ErrInvalidTransition", err)
	}
	if err := s.MarkEvicting(ctx, id, state.EvictBufferFull); !errors.Is(err, state.ErrInvalidTransition) {
		t.Fatalf("second MarkEvicting: err = %v, want ErrInvalidTransition", err)
	}
	page, _ = s.StoredPage(ctx, 0, 10)
	if len(page) != 1 || page[0].EvictReason != "max_age" {
		t.Fatalf("evicting row not listed with its reason: %+v", page)
	}
	if err := s.MarkEvicted(ctx, id, t0); err != nil {
		t.Fatalf("MarkEvicted: %v", err)
	}
	got := cluster(t, s, "c1")
	if got.Evicted != 1 || got.Ingested != 0 || got.Evicting != 0 || got.Stored != 0 {
		t.Fatalf("evicted=%d ingested=%d evicting=%d stored=%d, want 1,0,0,0",
			got.Evicted, got.Ingested, got.Evicting, got.Stored)
	}
	if err := s.MarkEvicted(ctx, 9999, t0); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("unknown id: err = %v, want ErrNotFound", err)
	}
}

func TestMarkIngested_OnlyFromStored(t *testing.T) {
	// Catches: a pending file counting as ingested.
	s, _ := newStore(t)
	mustDiscover(t, s, keyOf("/a/f1.gz", "m1", 10), false, t0)
	if err := s.MarkIngested(ctx, 1, t0); !errors.Is(err, state.ErrInvalidTransition) {
		t.Fatalf("err = %v, want ErrInvalidTransition", err)
	}
}

func TestHoldsFiles_StoredAndEvictingCount_FinishedRowsDoNot(t *testing.T) {
	// Catches: the volume check ignoring evicting rows, or counting finished rows.
	s, _ := newStore(t)
	if got, err := s.HoldsFiles(ctx); err != nil || got {
		t.Fatalf("empty: %v, %v, want false", got, err)
	}
	mustStore(t, s, keyOf("/a/a", "m", 1), 1, t0)
	mustStore(t, s, keyOf("/a/b", "m", 1), 1, t0)
	if got, _ := s.HoldsFiles(ctx); !got {
		t.Fatal("stored rows: false, want true")
	}
	if err := s.MarkIngested(ctx, 1, t0); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkEvicting(ctx, 2, state.EvictMaxAge); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.HoldsFiles(ctx); !got {
		t.Fatal("only an evicting row left: false, want true")
	}
	if err := s.MarkEvicted(ctx, 2, t0); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.HoldsFiles(ctx); got {
		t.Fatal("only finished rows left: true, want false")
	}
}

func TestOtherStoredRefs_CountsOnlyStoredRowsOfTheSameFile(t *testing.T) {
	// Catches: deleting a file that another row still waits for, or counting finished rows.
	s, _ := newStore(t)
	for index, name := range []string{"a", "b", "c"} {
		key := keyOf("/a/"+name, "m", 1)
		mustDiscover(t, s, key, false, t0)
		info := state.StoredInfo{RelPath: "logs/shared", SHA256: "h", Size: 1}
		if index == 2 {
			info.RelPath = "logs/own"
		}
		if err := s.MarkStored(ctx, key, info, t0); err != nil {
			t.Fatal(err)
		}
	}
	if got, _ := s.OtherStoredRefs(ctx, "logs/shared", 1); got != 1 {
		t.Fatalf("refs = %d, want 1", got)
	}
	if err := s.MarkIngested(ctx, 2, t0); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.OtherStoredRefs(ctx, "logs/shared", 1); got != 0 {
		t.Fatalf("refs after the other was ingested = %d, want 0", got)
	}
}

func TestPurgeRows_Rules_CutoffExclusiveAndListedRowsStay(t *testing.T) {
	// Catches: purging evicting or stored rows, an inclusive cutoff, purging a version that was
	// seen in a full listing since the cutoff (it would be downloaded again), and keeping rows
	// that were not seen.
	s, _ := newStore(t)
	cutoff := t0.Add(-14 * 24 * time.Hour)
	before := cutoff.Add(-time.Millisecond)
	finish := func(name string, seen time.Time, end func(id int64)) {
		key := keyOf("/a/"+name, "m", 1)
		mustStore(t, s, key, 1, before)
		if !seen.IsZero() {
			mustDiscover(t, s, key, true, seen)
		}
		page, _ := s.StoredPage(ctx, 0, 100)
		for _, row := range page {
			if row.Key.RemotePath == "/a/"+name {
				end(row.ID)
			}
		}
	}
	ingest := func(at time.Time) func(int64) {
		return func(id int64) {
			if err := s.MarkIngested(ctx, id, at); err != nil {
				t.Fatal(err)
			}
		}
	}
	finish("A-ingested-before", time.Time{}, ingest(before))
	finish("B-ingested-at-cutoff", time.Time{}, ingest(cutoff))
	finish("C-evicted-before", time.Time{}, func(id int64) {
		_ = s.MarkEvicting(ctx, id, state.EvictMaxAge)
		_ = s.MarkEvicted(ctx, id, before)
	})
	finish("E-evicting", time.Time{}, func(id int64) { _ = s.MarkEvicting(ctx, id, state.EvictMaxAge) })
	finish("F-stored", time.Time{}, func(int64) {})
	finish("G-listed-at-cutoff", cutoff, ingest(before))
	finish("H-listed-before-cutoff", before, ingest(before))
	lost := keyOf("/a/D-lost-before", "m", 1)
	mustDiscover(t, s, lost, false, before)
	if err := s.MarkLost(ctx, lost, "gone", before); err != nil {
		t.Fatal(err)
	}

	purged, err := s.PurgeRows(ctx, cutoff)
	if err != nil {
		t.Fatal(err)
	}
	// Purged: A, C, D, H.
	if purged != 4 {
		t.Fatalf("purged = %d, want 4", purged)
	}
	got := cluster(t, s, "c1")
	// Kept: B and G ingested, E evicting, F stored.
	if got.Ingested != 2 || got.Evicting != 1 || got.Stored != 1 || got.Evicted != 0 || got.Lost != 0 {
		t.Fatalf("ingested=%d evicting=%d stored=%d evicted=%d lost=%d, want 2,1,1,0,0",
			got.Ingested, got.Evicting, got.Stored, got.Evicted, got.Lost)
	}
}

func TestReport_ClustersAndAges_AreCountedPerCluster(t *testing.T) {
	// Catches: wrong status counts, ages measured from the wrong column, and unsorted clusters.
	s, _ := newStore(t)
	other := keyOf("/z/z", "m", 1)
	other.Cluster = "a1"
	mustDiscover(t, s, other, false, t0.Add(-time.Hour))
	mustDiscover(t, s, keyOf("/a/p", "m", 1), false, t0.Add(-3*time.Hour))
	failed := keyOf("/a/f", "m", 1)
	mustDiscover(t, s, failed, false, t0.Add(-5*time.Hour))
	if _, err := s.MarkFailed(ctx, failed, errors.New("x"), t0); err != nil {
		t.Fatal(err)
	}
	mustStore(t, s, keyOf("/a/s1", "m", 1), 100, t0.Add(-2*time.Hour))
	mustStore(t, s, keyOf("/a/s2", "m", 1), 50, t0.Add(-time.Hour))

	got := report(t, s, t0)
	want := []state.ClusterReport{
		{Cluster: "a1", Pending: 1, OldestOpenAge: time.Hour},
		{
			Cluster: "c1", Pending: 1, Failed: 1, Stored: 2, StoredBytes: 150,
			OldestOpenAge: 5 * time.Hour, OldestStoredAge: 2 * time.Hour,
		},
	}
	if !reflect.DeepEqual(got.Clusters, want) {
		t.Fatalf("clusters = %+v, want %+v", got.Clusters, want)
	}
	if !got.GeneratedAt.Equal(t0) {
		t.Fatalf("GeneratedAt = %v", got.GeneratedAt)
	}
}

func TestReport_EmptyDatabase_HasNoClustersAndNoHeartbeat(t *testing.T) {
	// Catches: a nil or invented cluster and a made-up heartbeat on a new database.
	s, _ := newStore(t)
	got := report(t, s, t0)
	if len(got.Clusters) != 0 || !got.Heartbeat.IsZero() || got.Clusters == nil {
		t.Fatalf("report = %+v", got)
	}
}

func TestRecordDiskAndSweep_RoundTrip_KeepsEveryField(t *testing.T) {
	// Catches: a lost column, and free bytes above the int64 range being corrupted.
	s, _ := newStore(t)
	disk := state.DiskStatus{
		Level: "pause", FreeBytes: 1<<63 + 5, Since: t0, CheckedAt: t0.Add(time.Minute), Error: "volume x",
	}
	sweep := state.SweepStatus{
		At: t0, Ingested: 1, Evicted: 2, Failed: 3, PurgedRows: 4, PrunedDirs: 5, Error: "e",
	}
	if err := s.RecordDisk(ctx, disk); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordSweep(ctx, sweep); err != nil {
		t.Fatal(err)
	}
	got := report(t, s, t0)
	if !reflect.DeepEqual(got.Disk, disk) || !reflect.DeepEqual(got.Sweep, sweep) {
		t.Fatalf("disk=%+v sweep=%+v", got.Disk, got.Sweep)
	}
	if err := s.RecordDisk(ctx, state.DiskStatus{Level: "ok"}); err != nil {
		t.Fatal(err)
	}
	if got := report(t, s, t0).Disk; got.Error != "" || !got.Since.IsZero() || got.Level != "ok" {
		t.Fatalf("second record did not replace the first: %+v", got)
	}
}

func TestHeartbeatAndVolumeID_RoundTrip(t *testing.T) {
	// Catches: a heartbeat that is not stored, and a volume id that is not replaced.
	s, _ := newStore(t)
	if got, _ := s.LastHeartbeat(ctx); !got.IsZero() {
		t.Fatalf("heartbeat before any = %v", got)
	}
	if err := s.Heartbeat(ctx, t0); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.LastHeartbeat(ctx); !got.Equal(t0) {
		t.Fatalf("heartbeat = %v, want %v", got, t0)
	}
	if got, _ := s.VolumeID(ctx); got != "" {
		t.Fatalf("volume id on a new database = %q", got)
	}
	_ = s.SetVolumeID(ctx, "one")
	_ = s.SetVolumeID(ctx, "two")
	if got, _ := s.VolumeID(ctx); got != "two" {
		t.Fatalf("volume id = %q, want two", got)
	}
}

func TestOpen_FolderMissing_WrapsErrNotWritable(t *testing.T) {
	// Catches: an unwritable database location not being reported as ErrNotWritable (exit 78).
	_, err := state.Open(filepath.Join(t.TempDir(), "missing", "state.db"))
	if !errors.Is(err, state.ErrNotWritable) {
		t.Fatalf("err = %v, want ErrNotWritable", err)
	}
}

func TestOpenReadOnly_MissingFile_FailsAndCreatesNothing(t *testing.T) {
	// Catches: status or health creating an empty database.
	path := filepath.Join(t.TempDir(), "state.db")
	if _, err := state.OpenReadOnly(path); err == nil {
		t.Fatal("no error for a missing database")
	}
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Stat err = %v, want the file to be absent", err)
	}
}

func TestOpen_DatabaseNewerThanBinary_IsRefusedWithoutNotWritable(t *testing.T) {
	// Catches: a downgrade silently running on a newer schema, or being blamed on file rights.
	path := filepath.Join(t.TempDir(), "state.db")
	raw, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: path}).String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec("PRAGMA user_version = 99"); err != nil {
		t.Fatal(err)
	}
	_ = raw.Close()
	_, openErr := state.Open(path)
	if openErr == nil || errors.Is(openErr, state.ErrNotWritable) {
		t.Fatalf("Open err = %v, want a refusal that is not ErrNotWritable", openErr)
	}
	if _, err := state.OpenReadOnly(path); err == nil {
		t.Fatal("OpenReadOnly accepted a foreign schema")
	}
}

func TestOpenReadOnly_ExistingDatabase_ReadsWhatTheWriterStored(t *testing.T) {
	// Catches: the read-only status path not seeing committed data.
	s, path := newStore(t)
	if err := s.Heartbeat(ctx, t0); err != nil {
		t.Fatal(err)
	}
	reader, err := state.OpenReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if got, _ := reader.LastHeartbeat(ctx); !got.Equal(t0) {
		t.Fatalf("heartbeat = %v, want %v", got, t0)
	}
}

func TestMarkEvicting_RestoresNormalSynchronous(t *testing.T) {
	// Catches: the connection staying on synchronous=FULL after MarkEvicting, on success or on
	// error, which would tie every later commit to fsync latency. Whether FULL is really active
	// during the commit cannot be seen offline.
	const normal = 1
	s, _ := newStore(t)
	mustStore(t, s, keyOf("/a/f1.gz", "m1", 10), 10, t0)
	page, err := s.StoredPage(ctx, 0, 10)
	if err != nil || len(page) != 1 {
		t.Fatalf("StoredPage = %+v, %v", page, err)
	}
	id := page[0].ID

	check := func(step string) {
		t.Helper()
		level, err := s.Synchronous(ctx)
		if err != nil {
			t.Fatalf("%s: read level: %v", step, err)
		}
		if level != normal {
			t.Fatalf("%s: synchronous = %d, want %d", step, level, normal)
		}
	}

	check("before")
	if err := s.MarkEvicting(ctx, id, state.EvictMaxAge); err != nil {
		t.Fatalf("MarkEvicting: %v", err)
	}
	check("after success")
	if err := s.MarkEvicting(ctx, id, state.EvictMaxAge); !errors.Is(err, state.ErrInvalidTransition) {
		t.Fatalf("second MarkEvicting: err = %v, want ErrInvalidTransition", err)
	}
	check("after invalid transition")
	if err := s.MarkEvicting(ctx, id+1000, state.EvictMaxAge); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("unknown id: err = %v, want ErrNotFound", err)
	}
	check("after unknown id")
}
