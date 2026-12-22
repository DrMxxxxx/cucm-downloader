package state_test

import (
	"slices"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// The tests of this file cover what a seal records and counts, contract 5. All data
// is synthetic. closedCallLog, filesRow and ptr come from live_test.go.

// knownClosedVersion is the key of closedCallLog().
func knownClosedVersion() state.FileKey { return keyOf(closedPath, "cm1", 40) }

func sealWithClosed(t *testing.T, s *state.Store, now time.Time, closedNew *bool, unterminated bool) {
	t.Helper()
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: now, Version: &state.LiveVersion{Modified: "m1", Size: 100, ContentSize: 100},
		Offset: 11, PrefixSHA256: "hash11", Seal: state.SealSuccessor,
		Closed: ptr(closedCallLog()), ClosedNew: closedNew, Unterminated: unterminated,
	})
}

func TestCommitLive_SealOnAKnownVersion_LeavesTheRowAndTheCountsAndClearsClosedNew(t *testing.T) {
	// The bulk lane or an earlier seal knows the version already. The seal must not insert, change or
	// count it again, and ClosedNew must say false, because the caller stores the file only for a new
	// row. closedNew starts true, so that a commit that never writes the flag is caught.
	// Catches: ClosedNew left at its old value, a second row, a stored row reset to pending, and a
	// count that moves.
	cases := []struct {
		name       string
		prepare    func(t *testing.T, s *state.Store)
		wantStatus string
		wantRel    string
		wantReport state.ClusterReport
	}{
		{"stored_row", func(t *testing.T, s *state.Store) { mustStore(t, s, knownClosedVersion(), 77, t0) },
			"stored", "logs/" + closedPath, state.ClusterReport{Stored: 1, StoredBytes: 77}},
		{"pending_row", func(t *testing.T, s *state.Store) { mustDiscover(t, s, knownClosedVersion(), false, t0) },
			"pending", "", state.ClusterReport{Pending: 1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, path := newStore(t)
			withNode(t, s)
			c.prepare(t, s)
			before := cluster(t, s, "c1")
			closedNew := true
			sealWithClosed(t, s, l0.Add(time.Hour), &closedNew, false)
			if closedNew {
				t.Fatal("ClosedNew = true for a known version, want false")
			}
			status, rel, _, count := filesRow(t, path, closedPath)
			if count != 1 || status != c.wantStatus || rel.String != c.wantRel {
				t.Fatalf("row: count %d status %q rel %q, want 1, %q, %q", count, status, rel.String, c.wantStatus, c.wantRel)
			}
			after := cluster(t, s, "c1")
			if after.Pending != c.wantReport.Pending || after.Stored != c.wantReport.Stored ||
				after.StoredBytes != c.wantReport.StoredBytes || after.Ingested != 0 || after.Lost != 0 || after.Failed != 0 {
				t.Fatalf("cluster = %+v, want %+v", after, c.wantReport)
			}
			if after.Pending != before.Pending || after.Stored != before.Stored || after.StoredBytes != before.StoredBytes {
				t.Fatalf("counts changed by the seal: before %+v after %+v", before, after)
			}
			entry := liveEntry(t, s, callLogPath)
			if entry.SealReason != state.SealSuccessor || entry.SealedAt.IsZero() {
				t.Fatalf("entry = %+v, want it sealed although the row is known", entry)
			}
		})
	}
}

func TestCommitLive_SealOnANewVersion_SetsClosedNewAndCountsTheFileOnce(t *testing.T) {
	// Catches: ClosedNew false for a new row (the file would never be stored by the live lane), and a
	// file_counts entry that is missing or doubled (pending 1 and nothing else).
	s, path := newStore(t)
	withNode(t, s)
	var closedNew bool
	sealWithClosed(t, s, l0.Add(time.Hour), &closedNew, false)
	if !closedNew {
		t.Fatal("ClosedNew = false for a new version, want true")
	}
	if _, _, _, count := filesRow(t, path, closedPath); count != 1 {
		t.Fatalf("%d rows, want 1", count)
	}
	got := cluster(t, s, "c1")
	if got.Pending != 1 || got.Stored != 0 || got.Ingested != 0 || got.Failed != 0 || got.Lost != 0 {
		t.Fatalf("cluster = %+v, want only pending 1", got)
	}
}

func TestCommitLive_SealWithClosedAndNoClosedNewPointer_StillInsertsTheRow(t *testing.T) {
	// ClosedNew is optional. Catches: a nil pointer dereference, or a row that is skipped when the
	// caller does not ask whether it is new.
	s, path := newStore(t)
	withNode(t, s)
	sealWithClosed(t, s, l0.Add(time.Hour), nil, false)
	if status, _, _, count := filesRow(t, path, closedPath); count != 1 || status != "pending" {
		t.Fatalf("row: count %d status %q, want one pending row", count, status)
	}
}

func TestCommitLive_ClosedWithoutSeal_InsertsNoRow(t *testing.T) {
	// Closed belongs to a seal. Catches: a row recorded by a commit that seals nothing.
	s, path := newStore(t)
	withNode(t, s)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: l0.Add(time.Hour), Offset: 11, PrefixSHA256: "hash11", Appended: 5,
		Closed: ptr(closedCallLog()),
	})
	if _, _, _, count := filesRow(t, path, closedPath); count != 0 {
		t.Fatalf("%d rows for the closed file, want none without a seal", count)
	}
	if got := liveEntry(t, s, callLogPath); !got.SealedAt.IsZero() {
		t.Fatalf("entry sealed at %v by a commit without Seal", got.SealedAt)
	}
}

func TestCommitLive_Unterminated_IncrementsLiveUnterminatedOnceAndOnlyWhenSet(t *testing.T) {
	// Catches: a counter that is not written, written for a commit that did not set the
	// flag, or one that adds the file count twice (the value must be exactly 1, then 1 again).
	s, _ := newStore(t)
	withNode(t, s)
	sealWithClosed(t, s, l0.Add(time.Hour), nil, true)
	live := nodeReport(t, s, "c1", "n1", l0).Live
	if live.Unterminated != 1 {
		t.Fatalf("Unterminated = %d after one unterminated seal, want 1", live.Unterminated)
	}
	if live.IsZero() {
		t.Fatal("IsZero is true for a node with an unterminated call log")
	}
	// A plain commit on a second entry does not move the counter.
	second := firstSight(t, s, callLogPath+"2", "m1", 100, genTwo, l0)
	commitLive(t, s, state.LiveCommit{
		EntryID: second.ID, Now: l0.Add(2 * time.Hour), Offset: 7, PrefixSHA256: "hash7", Appended: 1,
	})
	if got := nodeReport(t, s, "c1", "n1", l0).Live.Unterminated; got != 1 {
		t.Fatalf("Unterminated = %d after a commit without the flag, want 1", got)
	}
}

func TestLiveReport_IsZero_IsFalseWithOnlyUnterminated(t *testing.T) {
	// Catches: IsZero that forgets the new field, so a node whose only live datum is an unterminated
	// closed call log would print no live line.
	if (state.LiveReport{Unterminated: 1}).IsZero() {
		t.Fatal("IsZero() is true with only Unterminated set")
	}
}

func TestOpen_FreshDatabase_IsSchema7WithoutMergedIntoAndWithFilesRelPath(t *testing.T) {
	// A new database runs all seven migrations. Catches: a user_version that stays below 7, a
	// column merged_into or index files_merged that a fresh schema still creates, a missing index
	// files_rel_path (the check for other content under a path would scan the table), and a migration
	// list that lost an entry (the literal 7 is the number of migrations of contract 6).
	_, path := newStore(t)
	if got := userVersion(t, path); got != 7 {
		t.Fatalf("user_version = %d, want 7", got)
	}
	if got := state.SchemaVersion(); got != 7 {
		t.Fatalf("SchemaVersion() = %d, want 7", got)
	}
	if got := dump(t, path, `SELECT sql FROM sqlite_master WHERE name = 'files_rel_path'`); !slices.Equal(got, []string{"CREATE INDEX files_rel_path ON files (rel_path) WHERE rel_path IS NOT NULL"}) {
		t.Fatalf("index files_rel_path = %v", got)
	}
	if slices.Contains(columnsOf(t, path, "files"), "merged_into") {
		t.Fatal("column merged_into exists in a fresh database")
	}
	if got := dump(t, path, `SELECT name FROM sqlite_master WHERE name = 'files_merged'`); len(got) != 0 {
		t.Fatalf("index files_merged exists in a fresh database: %v", got)
	}
}
