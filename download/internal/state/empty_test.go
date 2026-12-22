package state_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// Buffer contract 6, section 3: a version without content is not stored. MarkEmpty records it as
// handled: status ingested, no path, no hash, 0 bytes, node counter empty +1. The status trigger adds
// ingested +1 for the change of status, and nothing is added to stored.

func seedNode(t *testing.T, s *state.Store) {
	t.Helper()
	if err := s.ReplaceNodes(ctx, "c1", []state.NodeInfo{{Name: "n1", Usage: "Publisher"}}, t0); err != nil {
		t.Fatal(err)
	}
}

// nodeCounters returns the cumulative counters of c1/n1 as "name files bytes" text, sorted by name.
func nodeCounters(t *testing.T, path string) []string {
	t.Helper()
	return dump(t, path, `SELECT name, files, bytes FROM node_counters WHERE cluster = 'c1' AND node = 'n1' ORDER BY name`)
}

// rowOf returns the columns that MarkEmpty sets, as text: status, rel_path, sha256, stored_size,
// stored_at, ingested_at, lost_reason, lost_at.
func rowOf(t *testing.T, path, remotePath, modified string) string {
	t.Helper()
	got := dump(t, path, `SELECT status, COALESCE(rel_path, '<null>'), COALESCE(sha256, '<null>'), COALESCE(stored_size, '<null>'),
		COALESCE(stored_at, '<null>'), COALESCE(ingested_at, '<null>'), COALESCE(lost_reason, '<null>'), COALESCE(lost_at, '<null>')
		FROM files WHERE remote_path = '`+remotePath+`' AND remote_modified = '`+modified+`'`)
	if len(got) != 1 {
		t.Fatalf("rows of %s = %v, want one", remotePath, got)
	}
	return got[0]
}

func TestMarkEmpty_PendingVersion_IsIngestedWithoutPathHashOrBytesAndCountedAsEmpty(t *testing.T) {
	// now = t0 + 5 s = 2026-11-06 12:00:05 UTC = 1793966405000 ms; the clock is passed in, so the
	// milliseconds are worked out by hand: 2026-11-06T12:00:00Z is 1793966400 s since the epoch.
	// Catches: a status that stays pending (the file would be fetched again at every poll), a path or
	// a hash on a row without a file, a stored_at or ingested_at that is missing (the purge never
	// removes the row), the counter empty not written, a bump of stored (an unread eviction later),
	// and an ingested counter without the +1 of the status trigger.
	s, path := newStore(t)
	seedNode(t, s)
	key := keyOf("/a/e.gz", "m1", 20)
	mustDiscover(t, s, key, false, t0)
	now := t0.Add(5 * time.Second)
	if err := s.MarkEmpty(ctx, key, now); err != nil {
		t.Fatalf("MarkEmpty: %v", err)
	}
	const want = "ingested|<null>|<null>|0|1793966405000|1793966405000|<null>|<null>"
	if got := rowOf(t, path, "/a/e.gz", "m1"); got != want {
		t.Fatalf("row = %s\nwant  %s", got, want)
	}
	// ingested 1 file 0 bytes (trigger), empty 1 file 0 bytes; no stored and no download counter.
	if got, wantCounters := nodeCounters(t, path), []string{"empty|1|0", "ingested|1|0"}; !slices.Equal(got, wantCounters) {
		t.Fatalf("node counters = %v, want %v", got, wantCounters)
	}
	if got := tasks(t, s, now.Add(time.Hour)); len(got) != 0 {
		t.Fatalf("tasks = %+v, want none: the version is handled", got)
	}
	c := cluster(t, s, "c1")
	if c.Pending != 0 || c.Ingested != 1 || c.Stored != 0 || c.StoredBytes != 0 {
		t.Fatalf("cluster = pending %d ingested %d stored %d stored_bytes %d, want 0, 1, 0, 0", c.Pending, c.Ingested, c.Stored, c.StoredBytes)
	}
}

func TestMarkEmpty_NodeReport_ShowsTheEmptyCounter(t *testing.T) {
	// Two versions of 0 bytes. Catches: a NodeReport.Empty that is not filled (the status and the
	// metrics would never show the counter) or filled from ingested, and bytes that are not 0.
	s, _ := newStore(t)
	seedNode(t, s)
	for _, remote := range []string{"/a/e1.gz", "/a/e2.gz"} {
		key := keyOf(remote, "m1", 20)
		mustDiscover(t, s, key, false, t0)
		if err := s.MarkEmpty(ctx, key, t0); err != nil {
			t.Fatal(err)
		}
	}
	nodes := report(t, s, t0).Nodes
	if len(nodes) != 1 {
		t.Fatalf("nodes = %+v, want one", nodes)
	}
	n := nodes[0]
	if n.Empty.Files != 2 || n.Empty.Bytes != 0 || n.Ingested.Files != 2 || n.Ingested.Bytes != 0 || n.Stored.Files != 0 {
		t.Fatalf("node = empty %+v ingested %+v stored %+v, want empty 2/0, ingested 2/0, stored 0", n.Empty, n.Ingested, n.Stored)
	}
}

func TestMarkEmpty_FailedVersion_IsIngestedAndKeepsItsFailedAttempt(t *testing.T) {
	// A version that failed once and then turned out to be empty. The attempt stays counted (it
	// happened), the row is handled. Catches: MarkEmpty that accepts only pending rows (the retry of
	// an empty file would end in an invalid transition and loop for ever).
	s, path := newStore(t)
	seedNode(t, s)
	key := keyOf("/a/e.gz", "m1", 20)
	mustDiscover(t, s, key, false, t0)
	if _, err := s.MarkFailed(ctx, key, errors.New("boom"), t0); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkEmpty(ctx, key, t0.Add(time.Minute)); err != nil {
		t.Fatalf("MarkEmpty: %v", err)
	}
	want := "ingested|<null>|<null>|0|1793966460000|1793966460000|<null>|<null>"
	if got := rowOf(t, path, "/a/e.gz", "m1"); got != want {
		t.Fatalf("row = %s\nwant  %s", got, want)
	}
	if got, wantCounters := nodeCounters(t, path), []string{"empty|1|0", "failed|1|0", "ingested|1|0"}; !slices.Equal(got, wantCounters) {
		t.Fatalf("node counters = %v, want %v", got, wantCounters)
	}
	if c := cluster(t, s, "c1"); c.Failed != 0 || c.Ingested != 1 {
		t.Fatalf("cluster failed %d ingested %d, want 0 and 1", c.Failed, c.Ingested)
	}
}

func TestMarkEmpty_SupersededVersion_IsIngestedAndTheLostFieldsAreCleared(t *testing.T) {
	// A download that was already running when a newer version appeared still delivers a valid
	// result (canBeStored). Here it is empty. The old row was lost as superseded, which the status
	// trigger does not count. Catches: a refusal of a superseded row, lost_reason or lost_at that stay
	// on an ingested row, and a lost counter that grows.
	s, path := newStore(t)
	seedNode(t, s)
	old := keyOf("/a/f1.gz", "m1", 10)
	mustDiscover(t, s, old, false, t0)
	mustDiscover(t, s, keyOf("/a/f1.gz", "m2", 12), false, t0.Add(time.Minute))
	if got := lostReason(t, path, "/a/f1.gz", "m1"); got != "superseded" {
		t.Fatalf("test bug: lost_reason = %q, want superseded", got)
	}
	if err := s.MarkEmpty(ctx, old, t0.Add(2*time.Minute)); err != nil {
		t.Fatalf("MarkEmpty: %v", err)
	}
	want := "ingested|<null>|<null>|0|1793966520000|1793966520000|<null>|<null>"
	if got := rowOf(t, path, "/a/f1.gz", "m1"); got != want {
		t.Fatalf("row = %s\nwant  %s", got, want)
	}
	if got, wantCounters := nodeCounters(t, path), []string{"empty|1|0", "ingested|1|0"}; !slices.Equal(got, wantCounters) {
		t.Fatalf("node counters = %v, want %v", got, wantCounters)
	}
}

func TestMarkEmpty_RowThatStillHoldsAPathAndAHash_LosesBothSoItRecordsNoContent(t *testing.T) {
	// The row of a pending version is given a path and a hash directly in the database, which stands
	// for any leftover of an earlier write. An empty version has no file, so a row that is handled as
	// empty must not keep recording content at that path: RecordsOtherContent would then block a
	// name for nothing. Catches: a MarkEmpty that does not clear rel_path or sha256.
	s, path := newStore(t)
	key := keyOf("/a/e.gz", "m1", 20)
	mustDiscover(t, s, key, false, t0)
	if _, err := writableDB(t, path).Exec(`UPDATE files SET rel_path = 'logs/c1/n1/S/2026-11-06/e.txt', sha256 = 'aa' WHERE remote_path = '/a/e.gz'`); err != nil {
		t.Fatal(err)
	}
	if blocked, err := s.RecordsOtherContent(ctx, "logs/c1/n1/S/2026-11-06/e.txt", "bb"); err != nil || !blocked {
		t.Fatalf("test bug: RecordsOtherContent = %v, %v; want true before MarkEmpty", blocked, err)
	}
	if err := s.MarkEmpty(ctx, key, t0); err != nil {
		t.Fatal(err)
	}
	const want = "ingested|<null>|<null>|0|1793966400000|1793966400000|<null>|<null>"
	if got := rowOf(t, path, "/a/e.gz", "m1"); got != want {
		t.Fatalf("row = %s\nwant  %s", got, want)
	}
	if blocked, err := s.RecordsOtherContent(ctx, "logs/c1/n1/S/2026-11-06/e.txt", "bb"); err != nil || blocked {
		t.Fatalf("RecordsOtherContent after MarkEmpty = %v, %v; want false", blocked, err)
	}
}

func TestMarkEmpty_UnknownKey_ReturnsErrNotFoundAndCountsNothing(t *testing.T) {
	// Catches: an upsert that creates a row for an unknown key, and a counter that grows anyway.
	s, path := newStore(t)
	seedNode(t, s)
	mustDiscover(t, s, keyOf("/a/other.gz", "m1", 20), false, t0)
	cases := map[string]state.FileKey{
		"unknown-path":   keyOf("/a/none.gz", "m1", 20),
		"other-modified": keyOf("/a/other.gz", "m2", 20),
		"other-size":     keyOf("/a/other.gz", "m1", 21),
		"other-node":     {Cluster: "c1", Node: "n2", RemotePath: "/a/other.gz", RemoteModified: "m1", RemoteSize: 20},
		"other-cluster":  {Cluster: "c2", Node: "n1", RemotePath: "/a/other.gz", RemoteModified: "m1", RemoteSize: 20},
	}
	for name, key := range cases {
		t.Run(name, func(t *testing.T) {
			if err := s.MarkEmpty(ctx, key, t0); !errors.Is(err, state.ErrNotFound) {
				t.Fatalf("err = %v, want ErrNotFound", err)
			}
		})
	}
	if got := nodeCounters(t, path); len(got) != 0 {
		t.Fatalf("node counters = %v, want none", got)
	}
	if got := rowOf(t, path, "/a/other.gz", "m1"); !strings.HasPrefix(got, "pending|") {
		t.Fatalf("the other row changed: %s", got)
	}
}

func TestMarkEmpty_VersionInAnyOtherStatus_ReturnsErrInvalidTransitionAndChangesNothing(t *testing.T) {
	// A stored, ingested, evicted or lost version has an outcome already. Catches: a second call (the
	// worker repeats a download after a failed bookkeeping) that counts empty twice, an empty record
	// over a stored file (the unread file would leave the retention and the file stay for ever), and a
	// lost row that becomes ingested.
	steps := map[string]func(t *testing.T, s *state.Store, key state.FileKey){
		"stored": func(t *testing.T, s *state.Store, key state.FileKey) {
			mustStore(t, s, key, 40, t0)
		},
		"ingested": func(t *testing.T, s *state.Store, key state.FileKey) {
			mustStore(t, s, key, 40, t0)
			if err := s.MarkIngested(ctx, onlyStoredID(t, s), t0); err != nil {
				t.Fatal(err)
			}
		},
		"evicted": func(t *testing.T, s *state.Store, key state.FileKey) {
			mustStore(t, s, key, 40, t0)
			id := onlyStoredID(t, s)
			if err := s.MarkEvicting(ctx, id, state.EvictMaxAge); err != nil {
				t.Fatal(err)
			}
			if err := s.MarkEvicted(ctx, id, t0); err != nil {
				t.Fatal(err)
			}
		},
		"lost-file-gone": func(t *testing.T, s *state.Store, key state.FileKey) {
			mustDiscover(t, s, key, false, t0)
			if err := s.MarkLost(ctx, key, "file_gone", t0); err != nil {
				t.Fatal(err)
			}
		},
		"already-empty": func(t *testing.T, s *state.Store, key state.FileKey) {
			mustDiscover(t, s, key, false, t0)
			if err := s.MarkEmpty(ctx, key, t0); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, step := range steps {
		t.Run(name, func(t *testing.T) {
			s, path := newStore(t)
			key := keyOf("/a/f.gz", "m1", 20)
			step(t, s, key)
			beforeRow, beforeCounters := rowOf(t, path, "/a/f.gz", "m1"), nodeCounters(t, path)
			err := s.MarkEmpty(ctx, key, t0.Add(time.Hour))
			if !errors.Is(err, state.ErrInvalidTransition) {
				t.Fatalf("err = %v, want ErrInvalidTransition", err)
			}
			if got := rowOf(t, path, "/a/f.gz", "m1"); got != beforeRow {
				t.Fatalf("row changed from %s to %s", beforeRow, got)
			}
			if got := nodeCounters(t, path); !slices.Equal(got, beforeCounters) {
				t.Fatalf("node counters changed from %v to %v", beforeCounters, got)
			}
		})
	}
}

func TestMarkEmpty_VersionIsNotQueuedAgainByLaterListings(t *testing.T) {
	// The listing shows the same version again, windowed and full. Catches: a Discover that inserts
	// the version anew (the key is unique, so it must find the ingested row), which would fetch the
	// empty file at every listing for ever.
	s, _ := newStore(t)
	seedNode(t, s)
	key := keyOf("/a/e.gz", "m1", 20)
	mustDiscover(t, s, key, false, t0)
	if err := s.MarkEmpty(ctx, key, t0); err != nil {
		t.Fatal(err)
	}
	for _, full := range []bool{false, true} {
		if got := mustDiscover(t, s, key, full, t0.Add(time.Minute)); got != (state.DiscoverResult{}) {
			t.Fatalf("Discover(full=%v) = %+v, want nothing new", full, got)
		}
	}
	if got := tasks(t, s, t0.Add(time.Hour)); len(got) != 0 {
		t.Fatalf("tasks = %+v, want none", got)
	}
	if c := cluster(t, s, "c1"); c.Pending != 0 || c.Ingested != 1 {
		t.Fatalf("cluster pending %d ingested %d, want 0 and 1", c.Pending, c.Ingested)
	}
}

func TestMarkEmpty_IngestedRowCountsForTheRenamedFileOfARotation(t *testing.T) {
	// vos-audit.log.1 was empty and is handled. After a rotation CUCM lists the same content as
	// vos-audit.log.2 (same modified date and size). The family check finds the ingested row, so the
	// file is a rename and is not fetched again. Catches: an empty row that the rename check does not
	// see, which would fetch the same empty file again under every new number.
	s, _ := newStore(t)
	first := state.FileKey{Cluster: "c1", Node: "n1", RemotePath: "/var/log/active/audit/vos-audit.log.1", RemoteModified: "m1", RemoteSize: 20}
	mustDiscover(t, s, first, false, t0)
	if err := s.MarkEmpty(ctx, first, t0); err != nil {
		t.Fatal(err)
	}
	renamed := state.DiscoveredFile{
		Key:     state.FileKey{Cluster: "c1", Node: "n1", RemotePath: "/var/log/active/audit/vos-audit.log.2", RemoteModified: "m1", RemoteSize: 20},
		Service: "S", Name: "vos-audit.log.2", Priority: 1, RenamePrefix: "/var/log/active/audit/vos-audit.log.",
	}
	got, err := s.Discover(ctx, []state.DiscoveredFile{renamed}, false, t0.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if want := (state.DiscoverResult{Renamed: 1}); got != want {
		t.Fatalf("Discover = %+v, want %+v", got, want)
	}
}

func TestMarkEmpty_RowIsPurgedOnlyAfterTheRetention(t *testing.T) {
	// An ingested row goes with PurgeRows when ingested_at is older than the cutoff (strictly). The
	// cutoff t0 does not purge a row ingested at t0, the cutoff t0 + 1 ms does. Catches: an
	// ingested_at that is not set (the row stays for ever and the table grows), and one that is set
	// to another time.
	s, _ := newStore(t)
	key := keyOf("/a/e.gz", "m1", 20)
	mustDiscover(t, s, key, false, t0)
	if err := s.MarkEmpty(ctx, key, t0); err != nil {
		t.Fatal(err)
	}
	if purged, err := s.PurgeRows(ctx, t0); err != nil || purged != 0 {
		t.Fatalf("PurgeRows(t0) = %d, %v; want 0", purged, err)
	}
	if purged, err := s.PurgeRows(ctx, t0.Add(time.Millisecond)); err != nil || purged != 1 {
		t.Fatalf("PurgeRows(t0 + 1 ms) = %d, %v; want 1", purged, err)
	}
}

func TestLiveReport_IsZero_IsFalseWithOnlyIncomplete(t *testing.T) {
	// Catches: an IsZero that forgets the field, so that a node whose only live datum is an abandoned
	// live file with an incomplete end prints no live line in the status.
	if (state.LiveReport{Incomplete: 1}).IsZero() {
		t.Fatal("IsZero() is true with only Incomplete set")
	}
}

func TestRecordLiveCounter_Incomplete_AppearsInTheNodeReportAndAddsUp(t *testing.T) {
	// Two removals of files with an incomplete end add 1 and 2. Catches: a counter name that the
	// report does not read (the count would be written and never shown), a counter that is set
	// instead of added, and one that lands in the unterminated field.
	s, _ := newStore(t)
	seedNode(t, s)
	for _, files := range []int64{1, 2} {
		if err := s.RecordLiveCounter(ctx, "c1", "n1", state.CounterLiveIncomplete, files, 0); err != nil {
			t.Fatal(err)
		}
	}
	live := report(t, s, t0).Nodes[0].Live
	if live.Incomplete != 3 || live.Unterminated != 0 || live.Orphans != 0 {
		t.Fatalf("live report = %+v, want Incomplete 3 and nothing else", live)
	}
}
