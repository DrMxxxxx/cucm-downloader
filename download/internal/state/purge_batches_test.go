package state_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// PurgeRows in batches of 1000 and MarkEvictingAll. All data is synthetic.

// purgeCutoff is the cutoff of the purge tests. A row is purgeable if it reached its final status
// strictly before it. Milliseconds since the epoch.
var purgeCutoff = time.UnixMilli(100_000)

// seedPurgeRows inserts rows with the ids 1..total in one transaction. keeper(id) says if the row at
// that id stays: it is then a stored row. The others are purgeable: ingested before the cutoff.
func seedPurgeRows(t *testing.T, path string, total int, keeper func(id int) bool) {
	t.Helper()
	db := writableDB(t, path)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	// 500 rows per statement: far fewer round trips than one INSERT per row, and well below SQLite's
	// limit on the length of a statement. Only integers and fixed words are formatted in.
	const rowsPerInsert = 500
	for first := 1; first <= total; first += rowsPerInsert {
		var values []string
		for id := first; id < first+rowsPerInsert && id <= total; id++ {
			status, ingestedAt := "ingested", "50000"
			if keeper(id) {
				status, ingestedAt = "stored", "NULL"
			}
			values = append(values, fmt.Sprintf("(%d, 'c1', 'n1', '/f%d', 'm', 1, 'S', 'x', 1, '%s', 1, 1, %s, 1, 1)", id, id, status, ingestedAt))
		}
		_, err := tx.Exec(`INSERT INTO files (id, cluster, node, remote_path, remote_modified, remote_size, service, name,
			priority, status, first_seen_at, next_attempt_at, ingested_at, stored_size, stored_at)
			VALUES ` + strings.Join(values, ", "))
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// remainingIDs returns the ids of the rows that are left.
func remainingIDs(t *testing.T, path string) []string {
	t.Helper()
	return dump(t, path, `SELECT id FROM files ORDER BY id`)
}

func idsOf(from, to int, keep func(int) bool) []string {
	var ids []string
	for id := from; id <= to; id++ {
		if keep(id) {
			ids = append(ids, fmt.Sprint(id))
		}
	}
	return ids
}

func TestPurgeRows_AroundTheBatchSize_DeletesEveryPurgeableRowAndOnlyThose(t *testing.T) {
	// The batch size is 1000. Every second row (the even ids) stays, so n purgeable rows span 2n ids and
	// the pages by id are crossed many times. Counts are n - 1, n and n + 1 around 1000 and 2000,
	// plus 0 and 1. Expected by hand: the call returns n and exactly the even ids remain. Catches: a
	// batch that skips rows behind a keeper (paging by the wrong id), a batch boundary that loses or
	// repeats a row (the ids 1000, 1001), a loop that ends after the first full batch, and a
	// returned total that counts only the last batch.
	for _, n := range []int{0, 1, 999, 1000, 1001, 1999, 2000, 2001, 2500} {
		t.Run(fmt.Sprintf("%d-purgeable", n), func(t *testing.T) {
			store, path := newStore(t)
			keeper := func(id int) bool { return id%2 == 0 }
			seedPurgeRows(t, path, 2*n, keeper)
			purged, err := store.PurgeRows(ctx, purgeCutoff)
			if err != nil || purged != int64(n) {
				t.Fatalf("PurgeRows = %d, %v; want %d", purged, err, n)
			}
			if got, want := remainingIDs(t, path), idsOf(1, 2*n, keeper); !slices.Equal(got, want) {
				t.Fatalf("%d rows remain, want the %d keepers; first difference at %v", len(got), len(want), firstDifference(got, want))
			}
			if again, err := store.PurgeRows(ctx, purgeCutoff); err != nil || again != 0 {
				t.Fatalf("second PurgeRows = %d, %v; want 0", again, err)
			}
		})
	}
}

func firstDifference(got, want []string) string {
	for i := range min(len(got), len(want)) {
		if got[i] != want[i] {
			return fmt.Sprintf("index %d: got %s, want %s", i, got[i], want[i])
		}
	}
	return fmt.Sprintf("length %d against %d", len(got), len(want))
}

func TestPurgeRows_ThousandsOfKeepersBeforeThePurgeableRows_AreSkippedWithoutLoss(t *testing.T) {
	// The first 1500 ids stay, then 2100 purgeable rows follow, then 3 keepers. A batch must not
	// stop at the keepers in front, and the last short batch must not be taken for the end too early.
	// Expected by hand: 2100 purged, 1503 rows remain. Catches: a loop that stops at the first batch
	// with fewer than 1000 deletions when keepers fill the page (it must stop on a short DELETE, not
	// on a short scan), and a page start that is not advanced past the highest deleted id.
	store, path := newStore(t)
	keeper := func(id int) bool { return id <= 1500 || id > 3600 }
	seedPurgeRows(t, path, 3603, keeper)
	purged, err := store.PurgeRows(ctx, purgeCutoff)
	if err != nil || purged != 2100 {
		t.Fatalf("PurgeRows = %d, %v; want 2100", purged, err)
	}
	if got, want := remainingIDs(t, path), idsOf(1, 3603, keeper); !slices.Equal(got, want) {
		t.Fatalf("remaining rows differ: %v", firstDifference(got, want))
	}
}

func TestPurgeRows_KeepsWhatCucmStillListsAndTheRowsOnTheCutoff(t *testing.T) {
	// Eleven rows around one batch boundary of mixed reasons. Expected by hand:
	//   id 1  ingested_at 99999            purged (before the cutoff)
	//   id 2  ingested_at 100000           stays (the cutoff is exclusive)
	//   id 3  ingested_at 99999, last_seen_full_at 100000   stays (still listed)
	//   id 4  ingested_at 99999, last_seen_full_at 99999    purged
	//   id 5  evicted_at 99999             purged
	//   id 6  lost_at 100000               stays
	//   id 7  lost_at 99999                purged
	//   id 8  evicting, evicted_at 1       stays (not finished)
	//   id 9  pending                      stays
	// Catches: the cutoff taken as inclusive, last_seen_full_at ignored, a status that is purged
	// although it is not final, and any of this changing with the batching.
	store, path := newStore(t)
	db := writableDB(t, path)
	rows := []string{
		`(1, 'ingested', 99999, NULL, NULL, NULL)`,
		`(2, 'ingested', 100000, NULL, NULL, NULL)`,
		`(3, 'ingested', 99999, NULL, NULL, 100000)`,
		`(4, 'ingested', 99999, NULL, NULL, 99999)`,
		`(5, 'evicted', NULL, 99999, NULL, NULL)`,
		`(6, 'lost', NULL, NULL, 100000, NULL)`,
		`(7, 'lost', NULL, NULL, 99999, NULL)`,
		`(8, 'evicting', NULL, 1, NULL, NULL)`,
		`(9, 'pending', NULL, NULL, NULL, NULL)`,
	}
	for _, row := range rows {
		if _, err := db.Exec(`INSERT INTO files (id, cluster, node, remote_path, remote_modified, remote_size, service, name,
			priority, status, first_seen_at, next_attempt_at, ingested_at, evicted_at, lost_at, last_seen_full_at, stored_size)
			SELECT column1, 'c1', 'n1', '/f' || column1, 'm', 1, 'S', 'x', 1, column2, 1, 1, column3, column4, column5, column6, 1
			FROM (VALUES ` + row + `)`); err != nil {
			t.Fatalf("%s: %v", row, err)
		}
	}
	purged, err := store.PurgeRows(ctx, purgeCutoff)
	if err != nil || purged != 4 {
		t.Fatalf("PurgeRows = %d, %v; want 4 (ids 1, 4, 5, 7)", purged, err)
	}
	if got, want := remainingIDs(t, path), []string{"2", "3", "6", "8", "9"}; !slices.Equal(got, want) {
		t.Fatalf("remaining = %v, want %v", got, want)
	}
}

// failDeleteAbove makes every DELETE of a row with an id above limit fail, to end a purge early.
func failDeleteAbove(t *testing.T, path string, limit int) {
	t.Helper()
	trigger := fmt.Sprintf(`CREATE TRIGGER fail_delete BEFORE DELETE ON files WHEN OLD.id > %d
		BEGIN SELECT RAISE(ABORT, 'synthetic delete failure'); END`, limit)
	if _, err := writableDB(t, path).Exec(trigger); err != nil {
		t.Fatal(err)
	}
}

func TestPurgeRows_FailureInALaterBatch_ReturnsTheRowsDeletedSoFarWithTheError(t *testing.T) {
	// 2500 purgeable rows. The delete of every id above 1500 fails, so batch 1 (ids 1 to 1000) is
	// deleted and committed, and batch 2 (ids 1001 to 2000) is refused as a whole. Expected by hand:
	// the call returns 1000 together with an error, and 1500 rows remain. Catches: a total that is
	// dropped on error (0 returned although 1000 rows are gone, so the sweep reports no purge), an
	// error that is swallowed, and a batch that is half applied.
	store, path := newStore(t)
	seedPurgeRows(t, path, 2500, func(int) bool { return false })
	failDeleteAbove(t, path, 1500)
	purged, err := store.PurgeRows(ctx, purgeCutoff)
	if err == nil || !strings.Contains(err.Error(), "synthetic delete failure") || !strings.HasPrefix(err.Error(), "state: purge rows: ") {
		t.Fatalf("error = %v, want 'state: purge rows: ...synthetic delete failure'", err)
	}
	if purged != 1000 {
		t.Fatalf("purged = %d, want 1000 together with the error", purged)
	}
	if got, want := remainingIDs(t, path), idsOf(1001, 2500, func(int) bool { return true }); !slices.Equal(got, want) {
		t.Fatalf("remaining rows differ: %v", firstDifference(got, want))
	}
}

func TestPurgeRows_FailureInTheFirstBatch_ReturnsZeroAndTheError(t *testing.T) {
	// Catches: a count that is invented on error, and an error that is not returned.
	store, path := newStore(t)
	seedPurgeRows(t, path, 10, func(int) bool { return false })
	failDeleteAbove(t, path, 0)
	purged, err := store.PurgeRows(ctx, purgeCutoff)
	if err == nil || purged != 0 {
		t.Fatalf("PurgeRows = %d, %v; want 0 and an error", purged, err)
	}
	if got := remainingIDs(t, path); len(got) != 10 {
		t.Fatalf("%d rows remain, want all 10", len(got))
	}
}

func TestPurgeRows_CancelledContext_ReturnsTheErrorAndDeletesNothing(t *testing.T) {
	// Catches: a purge that ignores the context, and one that reports a success count.
	store, path := newStore(t)
	seedPurgeRows(t, path, 5, func(int) bool { return false })
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	purged, err := store.PurgeRows(cancelled, purgeCutoff)
	if !errors.Is(err, cancelled.Err()) || purged != 0 {
		t.Fatalf("PurgeRows = %d, %v; want 0 and the context error", purged, err)
	}
	if got := remainingIDs(t, path); len(got) != 5 {
		t.Fatalf("%d rows remain, want all 5", len(got))
	}
}

// ---------------------------------------------------------------------------------------------
// MarkEvictingAll

// storedIDs stores n files of 10 bytes each and returns their ids in order.
func storedIDs(t *testing.T, s *state.Store, n int) []int64 {
	t.Helper()
	for i := 1; i <= n; i++ {
		mustStore(t, s, keyOf(fmt.Sprintf("/s%d", i), "m", int64(i)), 10, t0.Add(time.Duration(i)*time.Minute))
	}
	page, err := s.StoredPage(ctx, 0, n+5)
	if err != nil || len(page) != n {
		t.Fatalf("StoredPage = %d rows, %v; want %d", len(page), err, n)
	}
	ids := make([]int64, n)
	for i, file := range page {
		ids[i] = file.ID
	}
	return ids
}

func evictReasons(t *testing.T, path string) []string {
	t.Helper()
	return dump(t, path, `SELECT id, status, COALESCE(evict_reason, '-') FROM files ORDER BY id`)
}

func TestMarkEvictingAll_StoredRows_AreAllEvictingWithTheReasonAndNoFailure(t *testing.T) {
	// Catches: a row that is not marked, a wrong reason, a failure list of the wrong length or with
	// an error for a good row, and a connection that stays on synchronous=FULL (1 is NORMAL).
	store, path := newStore(t)
	ids := storedIDs(t, store, 3)
	failures, err := store.MarkEvictingAll(ctx, ids, state.EvictBufferFull)
	if err != nil || len(failures) != 3 || failures[0] != nil || failures[1] != nil || failures[2] != nil {
		t.Fatalf("MarkEvictingAll = %v, %v; want three nil failures", failures, err)
	}
	want := []string{"1|evicting|buffer_full", "2|evicting|buffer_full", "3|evicting|buffer_full"}
	if got := evictReasons(t, path); !slices.Equal(got, want) {
		t.Fatalf("rows = %v, want %v", got, want)
	}
	if level, err := store.Synchronous(ctx); err != nil || level != 1 {
		t.Fatalf("synchronous = %d, %v; want 1 (NORMAL)", level, err)
	}
}

func TestMarkEvictingAll_MaxAgeReason_IsAccepted(t *testing.T) {
	// Catches: a reason check that knows only the emergency brake.
	store, path := newStore(t)
	ids := storedIDs(t, store, 1)
	if failures, err := store.MarkEvictingAll(ctx, ids, state.EvictMaxAge); err != nil || failures[0] != nil {
		t.Fatalf("MarkEvictingAll = %v, %v", failures, err)
	}
	if got, want := evictReasons(t, path), []string{"1|evicting|max_age"}; !slices.Equal(got, want) {
		t.Fatalf("rows = %v, want %v", got, want)
	}
}

func TestMarkEvictingAll_UnknownIdNotStoredRowAndDuplicate_FailOneByOneInTheOrderOfTheIds(t *testing.T) {
	// ids in this order: row 3 (stored), 9999 (unknown), row 1 (stored, then ingested before the
	// call), row 2 (stored), row 2 again. Expected by hand: failures[0] nil, [1] ErrNotFound, [2]
	// ErrInvalidTransition, [3] nil, [4] ErrInvalidTransition (the second mention meets an evicting
	// row), the second call result is nil as a whole, and rows 2 and 3 are evicting while row 1 stays
	// ingested. Catches: one bad row that stops the others, failures in the wrong order (sorted or
	// by the order of the rows), an unknown id that is reported as the wrong error, a duplicate that
	// marks twice, and a not-stored row that is changed.
	store, path := newStore(t)
	ids := storedIDs(t, store, 3)
	if err := store.MarkIngested(ctx, ids[0], t0); err != nil {
		t.Fatal(err)
	}
	failures, err := store.MarkEvictingAll(ctx, []int64{ids[2], 9999, ids[0], ids[1], ids[1]}, state.EvictBufferFull)
	if err != nil || len(failures) != 5 {
		t.Fatalf("MarkEvictingAll = %v, %v", failures, err)
	}
	if failures[0] != nil || failures[3] != nil {
		t.Fatalf("good rows failed: %v", failures)
	}
	if !errors.Is(failures[1], state.ErrNotFound) {
		t.Errorf("failure of the unknown id = %v, want ErrNotFound", failures[1])
	}
	if !errors.Is(failures[2], state.ErrInvalidTransition) {
		t.Errorf("failure of the ingested row = %v, want ErrInvalidTransition", failures[2])
	}
	if !errors.Is(failures[4], state.ErrInvalidTransition) {
		t.Errorf("failure of the repeated row = %v, want ErrInvalidTransition", failures[4])
	}
	want := []string{"1|ingested|-", "2|evicting|buffer_full", "3|evicting|buffer_full"}
	if got := evictReasons(t, path); !slices.Equal(got, want) {
		t.Fatalf("rows = %v, want %v", got, want)
	}
}

func TestMarkEvictingAll_UnknownReason_IsAWholeCallErrorAndChangesNothing(t *testing.T) {
	// Catches: a reason that is not checked (the CHECK-free column would take any text), and a
	// partial change before the refusal.
	store, path := newStore(t)
	ids := storedIDs(t, store, 2)
	for _, reason := range []string{"", "other", "MAX_AGE"} {
		failures, err := store.MarkEvictingAll(ctx, ids, reason)
		if err == nil || failures != nil {
			t.Fatalf("reason %q: MarkEvictingAll = %v, %v; want nil failures and an error", reason, failures, err)
		}
	}
	if got, want := evictReasons(t, path), []string{"1|stored|-", "2|stored|-"}; !slices.Equal(got, want) {
		t.Fatalf("rows = %v, want %v", got, want)
	}
}

func TestMarkEvictingAll_NoIds_ReturnsNilAndNil(t *testing.T) {
	// Catches: an empty call that opens a transaction and fails, or returns an empty non-nil list.
	store, _ := newStore(t)
	for _, ids := range [][]int64{nil, {}} {
		failures, err := store.MarkEvictingAll(ctx, ids, state.EvictBufferFull)
		if failures != nil || err != nil {
			t.Fatalf("MarkEvictingAll(%v) = %v, %v; want nil, nil", ids, failures, err)
		}
	}
}

func TestMarkEvictingAll_DatabaseFailureOnALaterRow_MarksNoRowAndRestoresTheLevel(t *testing.T) {
	// A trigger makes the update of row 3 fail with a database error. The three rows are marked in
	// one transaction, so the whole call fails: nil failures, an error, rows 1 and 2 still stored, and
	// the connection back on NORMAL. Catches: a commit per row (rows 1 and 2 would be evicting), a
	// transaction that is not rolled back, and a restore of the level that is skipped on error.
	store, path := newStore(t)
	ids := storedIDs(t, store, 3)
	trigger := fmt.Sprintf(`CREATE TRIGGER fail_mark BEFORE UPDATE OF status ON files WHEN NEW.id = %d AND NEW.status = 'evicting'
		BEGIN SELECT RAISE(ABORT, 'synthetic mark failure'); END`, ids[2])
	if _, err := writableDB(t, path).Exec(trigger); err != nil {
		t.Fatal(err)
	}
	failures, err := store.MarkEvictingAll(ctx, ids, state.EvictBufferFull)
	if err == nil || !strings.Contains(err.Error(), "synthetic mark failure") || failures != nil {
		t.Fatalf("MarkEvictingAll = %v, %v; want nil failures and the database error", failures, err)
	}
	if got, want := evictReasons(t, path), []string{"1|stored|-", "2|stored|-", "3|stored|-"}; !slices.Equal(got, want) {
		t.Fatalf("rows = %v, want none marked", got)
	}
	if level, err := store.Synchronous(ctx); err != nil || level != 1 {
		t.Fatalf("synchronous = %d, %v; want 1 (NORMAL)", level, err)
	}
}

func TestMarkEvictingAll_CancelledContext_ReturnsAnErrorAndRestoresTheLevel(t *testing.T) {
	// Catches: a restore of the level that uses the cancelled context and so never runs, which would
	// leave every later commit of the process on FULL.
	store, path := newStore(t)
	ids := storedIDs(t, store, 2)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	failures, err := store.MarkEvictingAll(cancelled, ids, state.EvictBufferFull)
	if err == nil || failures != nil {
		t.Fatalf("MarkEvictingAll = %v, %v; want an error", failures, err)
	}
	if got, want := evictReasons(t, path), []string{"1|stored|-", "2|stored|-"}; !slices.Equal(got, want) {
		t.Fatalf("rows = %v, want none marked", got)
	}
	if level, err := store.Synchronous(ctx); err != nil || level != 1 {
		t.Fatalf("synchronous = %d, %v; want 1 (NORMAL)", level, err)
	}
}

func TestMarkEvicting_SingleRow_KeepsItsErrorsAndMessage(t *testing.T) {
	// MarkEvicting now runs on the shared code of MarkEvictingAll. Catches: an unknown id that is
	// not ErrNotFound, a row that is not stored and is not ErrInvalidTransition, a message that lost
	// the row id, and a stored row that is not marked.
	store, path := newStore(t)
	ids := storedIDs(t, store, 2)
	if err := store.MarkEvicting(ctx, ids[0], state.EvictMaxAge); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkEvicting(ctx, ids[0], state.EvictMaxAge); !errors.Is(err, state.ErrInvalidTransition) {
		t.Fatalf("second MarkEvicting = %v, want ErrInvalidTransition", err)
	}
	err := store.MarkEvicting(ctx, 9999, state.EvictMaxAge)
	if !errors.Is(err, state.ErrNotFound) || !strings.Contains(err.Error(), "9999") {
		t.Fatalf("MarkEvicting(9999) = %v, want ErrNotFound naming the id", err)
	}
	if err := store.MarkEvicting(ctx, ids[1], "nonsense"); err == nil || !strings.Contains(err.Error(), "unknown reason") {
		t.Fatalf("MarkEvicting with an unknown reason = %v", err)
	}
	if got, want := evictReasons(t, path), []string{"1|evicting|max_age", "2|stored|-"}; !slices.Equal(got, want) {
		t.Fatalf("rows = %v, want %v", got, want)
	}
}
