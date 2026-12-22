package state_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// Buffer contract 6, section 2.2: the producer does not store other content under a stored path that
// it still records. RecordsOtherContent answers for one path and the hash of the new content: true if
// any row, in any status, records that path with another hash, or with no hash at all.

const (
	pathA = "logs/c1/n1/CiscoTomcat/2026-11-06/catalina.out"
	hashX = "1111111111111111111111111111111111111111111111111111111111111111"
	hashY = "2222222222222222222222222222222222222222222222222222222222222222"
)

// storeAt takes a version through discover and stored with the given path and hash.
func storeAt(t *testing.T, s *state.Store, remote, rel, sha string) state.FileKey {
	t.Helper()
	key := keyOf(remote, "m1", 10)
	mustDiscover(t, s, key, false, t0)
	if err := s.MarkStored(ctx, key, state.StoredInfo{RelPath: rel, SHA256: sha, Size: 10}, t0); err != nil {
		t.Fatalf("MarkStored: %v", err)
	}
	return key
}

func recordsOther(t *testing.T, s *state.Store, rel, sha string) bool {
	t.Helper()
	got, err := s.RecordsOtherContent(ctx, rel, sha)
	if err != nil {
		t.Fatalf("RecordsOtherContent(%q): %v", rel, err)
	}
	return got
}

func TestRecordsOtherContent_NoRowForThePath_IsFalse(t *testing.T) {
	// Catches: an answer that is true for an unknown path (every file would get a suffix) and one
	// that depends on rows of other paths.
	s, _ := newStore(t)
	storeAt(t, s, "/a", pathA, hashX)
	for _, rel := range []string{pathA + "2", "logs/c1/n1/CiscoTomcat/2026-11-06/catalina.ou", "logs/c1/n1/CiscoTomcat/2026-11-06/CATALINA.OUT", "", "%"} {
		if recordsOther(t, s, rel, hashY) {
			t.Errorf("RecordsOtherContent(%q) = true, want false: no row records that exact path", rel)
		}
	}
}

func TestRecordsOtherContent_PendingAndEmptyRowsHoldNoPath_AreFalse(t *testing.T) {
	// A pending row and a row recorded as empty have rel_path NULL. Catches: NULL = NULL taken as a
	// match (the empty path would be taken by every row without a path).
	s, _ := newStore(t)
	mustDiscover(t, s, keyOf("/pending", "m1", 10), false, t0)
	empty := keyOf("/empty", "m1", 10)
	mustDiscover(t, s, empty, false, t0)
	if err := s.MarkEmpty(ctx, empty, t0); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"", pathA} {
		if recordsOther(t, s, rel, hashY) {
			t.Errorf("RecordsOtherContent(%q) = true, want false", rel)
		}
	}
}

func TestRecordsOtherContent_SameHash_IsFalseOtherHash_IsTrue(t *testing.T) {
	// The same bytes may use the path again (relink, reuse); other bytes may not. Catches: an
	// inverted comparison and a comparison on a prefix of the hash.
	s, _ := newStore(t)
	storeAt(t, s, "/a", pathA, hashX)
	cases := []struct {
		name string
		sha  string
		want bool
	}{
		{"same", hashX, false},
		{"other", hashY, true},
		{"same-prefix-only", hashX[:8] + hashY[8:], true},
		{"empty-hash", "", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := recordsOther(t, s, pathA, c.sha); got != c.want {
				t.Fatalf("RecordsOtherContent(path, %q) = %v, want %v", c.sha, got, c.want)
			}
		})
	}
}

func TestRecordsOtherContent_RowInEveryStatusThatKeepsThePath_CountsAsRecorded(t *testing.T) {
	// The path stays in the row after the reader deleted the file (ingested), after the eviction
	// (evicting, evicted) and after a loss. Catches: a status filter, for instance 'stored' only,
	// which is the very hole of contract 5 (a freed name used for other content), and a missing
	// answer for the rows that the retention keeps for 14 days.
	steps := map[string]func(t *testing.T, s *state.Store, path string, key state.FileKey){
		"stored": func(*testing.T, *state.Store, string, state.FileKey) {},
		"ingested": func(t *testing.T, s *state.Store, _ string, _ state.FileKey) {
			if err := s.MarkIngested(ctx, onlyStoredID(t, s), t0); err != nil {
				t.Fatal(err)
			}
		},
		"evicting": func(t *testing.T, s *state.Store, _ string, _ state.FileKey) {
			if err := s.MarkEvicting(ctx, onlyStoredID(t, s), state.EvictMaxAge); err != nil {
				t.Fatal(err)
			}
		},
		"evicted": func(t *testing.T, s *state.Store, _ string, _ state.FileKey) {
			id := onlyStoredID(t, s)
			if err := s.MarkEvicting(ctx, id, state.EvictMaxAge); err != nil {
				t.Fatal(err)
			}
			if err := s.MarkEvicted(ctx, id, t0); err != nil {
				t.Fatal(err)
			}
		},
		// No API leads from stored to lost; the database is changed directly, as a row of an older
		// version of the program or a repair would leave it.
		"lost-with-path": func(t *testing.T, _ *state.Store, path string, _ state.FileKey) {
			if _, err := writableDB(t, path).Exec(`UPDATE files SET status = 'lost', lost_reason = 'file_gone', lost_at = 1 WHERE remote_path = '/a'`); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, step := range steps {
		t.Run(name, func(t *testing.T) {
			s, path := newStore(t)
			key := storeAt(t, s, "/a", pathA, hashX)
			step(t, s, path, key)
			wantStatus := map[string]string{"stored": "stored", "ingested": "ingested", "evicting": "evicting", "evicted": "evicted", "lost-with-path": "lost"}[name]
			if got := dump(t, path, `SELECT status FROM files`); !slices.Equal(got, []string{wantStatus}) {
				t.Fatalf("test bug: status = %v, want %s", got, wantStatus)
			}
			if !recordsOther(t, s, pathA, hashY) {
				t.Errorf("other content: false, want true")
			}
			if recordsOther(t, s, pathA, hashX) {
				t.Errorf("same content: true, want false")
			}
		})
	}
}

func TestRecordsOtherContent_SeveralRowsOnOnePath_AnyOtherHashMakesItTrue(t *testing.T) {
	// Two versions reused one file (same hash), and a third row records the path with another hash
	// (an older program). Catches: a check of the first or the latest row only, and an aggregate that
	// compares the hash of the new content with the minimum or the maximum.
	s, _ := newStore(t)
	storeAt(t, s, "/a", pathA, hashX)
	storeAt(t, s, "/b", pathA, hashX)
	if recordsOther(t, s, pathA, hashX) {
		t.Fatal("two rows with the same hash: true, want false")
	}
	storeAt(t, s, "/c", pathA, hashY)
	for _, sha := range []string{hashX, hashY} {
		if !recordsOther(t, s, pathA, sha) {
			t.Errorf("rows with hashes X, X and Y: false for %s, want true", sha[:4])
		}
	}
}

func TestRecordsOtherContent_RowWithPathAndWithoutHash_IsOtherContentForEveryHash(t *testing.T) {
	// A row that has a path but no hash records unknown content. SQL "sha256 != ?" is NULL for it and
	// would say false. Catches: the comparison <> instead of IS NOT (the unknown row would let any
	// content take the path).
	s, path := newStore(t)
	storeAt(t, s, "/a", pathA, hashX)
	if _, err := writableDB(t, path).Exec(`UPDATE files SET sha256 = NULL WHERE remote_path = '/a'`); err != nil {
		t.Fatal(err)
	}
	for _, sha := range []string{hashX, hashY, ""} {
		if !recordsOther(t, s, pathA, sha) {
			t.Errorf("RecordsOtherContent(path, %q) = false, want true for a row without hash", sha)
		}
	}
}

func TestRecordsOtherContent_PathWithQuotesPercentAndUnderscore_IsMatchedLiterally(t *testing.T) {
	// The path goes in as a parameter and is compared with =, never as a pattern. Catches: a LIKE
	// (the percent sign and the underscore would match other paths) and a statement that is built by
	// joining strings (the quote would break it or inject).
	s, _ := newStore(t)
	special := "logs/c1/n1/S/2026-11-06/100%_a'b\".txt"
	storeAt(t, s, "/a", special, hashX)
	storeAt(t, s, "/b", "logs/c1/n1/S/2026-11-06/100xxa'b\".txt", hashX)
	if !recordsOther(t, s, special, hashY) {
		t.Error("the special path itself: false, want true")
	}
	for _, rel := range []string{"logs/c1/n1/S/2026-11-06/100%", "logs/c1/n1/S/2026-11-06/100zza'b\".txt", special + "x", "x" + special} {
		if recordsOther(t, s, rel, hashY) {
			t.Errorf("RecordsOtherContent(%q) = true, want false", rel)
		}
	}
}

func TestRecordsOtherContent_DatabaseFailure_ReturnsTheErrorAndFalse(t *testing.T) {
	// A failed lookup must not read as "free" (that stores under an unchecked name) or as "taken".
	// Catches: an error that is swallowed and turned into false.
	t.Run("closed-store", func(t *testing.T) {
		s, _ := newStore(t)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		got, err := s.RecordsOtherContent(ctx, pathA, hashX)
		if err == nil || got {
			t.Fatalf("RecordsOtherContent on a closed store = %v, %v; want false and an error", got, err)
		}
	})
	t.Run("cancelled-context", func(t *testing.T) {
		s, _ := newStore(t)
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		got, err := s.RecordsOtherContent(cancelled, pathA, hashX)
		if !errors.Is(err, context.Canceled) || got {
			t.Fatalf("RecordsOtherContent = %v, %v; want false and context.Canceled", got, err)
		}
	})
}

// planOf returns the detail lines of the query plan of RecordsOtherContent on the database at path.
func planOf(t *testing.T, path string) []string {
	t.Helper()
	rows, err := rawDB(t, path).Query(`EXPLAIN QUERY PLAN `+state.OtherContentSQL, pathA, hashX)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN: %v", err)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, detail)
	}
	return lines
}

func requireIndexPlan(t *testing.T, lines []string) {
	t.Helper()
	joined := strings.Join(lines, "\n")
	if !strings.Contains(joined, "USING INDEX files_rel_path") && !strings.Contains(joined, "USING COVERING INDEX files_rel_path") {
		t.Fatalf("plan does not use index files_rel_path:\n%s", joined)
	}
	for _, line := range lines {
		if scansFilesTable(line) {
			t.Fatalf("plan scans the files table:\n%s", joined)
		}
	}
}

func TestRecordsOtherContent_QueryPlan_UsesIndexFilesRelPathOnNewAndUpgradedDatabases(t *testing.T) {
	// The check runs once per candidate name of every download, over a table of millions of rows after
	// a year. Catches: a missing index, a partial index that the statement cannot use (it must be
	// worded so that SQLite sees that rel_path = ? implies rel_path IS NOT NULL), and a migration 7
	// that does not run on an old database.
	t.Run("new-database", func(t *testing.T) {
		_, path := newStore(t)
		requireIndexPlan(t, planOf(t, path))
	})
	t.Run("upgraded-from-6", func(t *testing.T) {
		path := version6Database(t)
		store, err := state.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		requireIndexPlan(t, planOf(t, path))
	})
}

// version6Database builds a database as schema 6 left it, with one row in each of the statuses that
// keep a path, a pending row and a row without a path.
func version6Database(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "state.db")
	seed, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path))
	if err != nil {
		t.Fatal(err)
	}
	statements := append([]string{}, state.MigrationsThrough(6)...)
	statements = append(statements, `PRAGMA user_version = 6`)
	for _, row := range []struct{ remote, status, rel, sha string }{
		{"/s", "stored", "logs/c1/n1/S/2026-11-06/s.txt", "hs"},
		{"/i", "ingested", "logs/c1/n1/S/2026-11-06/i.txt", "hi"},
		{"/v", "evicted", "logs/c1/n1/S/2026-11-06/v.txt", "hv"},
		{"/p", "pending", "", ""},
	} {
		statements = append(statements, `INSERT INTO files (cluster, node, remote_path, remote_modified, remote_size, service, name,
			priority, status, first_seen_at, next_attempt_at) VALUES ('c1', 'n1', '`+row.remote+`', 'm', 10, 'S', 'x.gz', 1, 'pending', 1000, 1000)`)
		if row.status != "pending" {
			statements = append(statements, `UPDATE files SET status = '`+row.status+`', rel_path = '`+row.rel+`', sha256 = '`+row.sha+`',
				stored_size = 10, stored_at = 2000 WHERE remote_path = '`+row.remote+`'`)
		}
	}
	for _, statement := range statements {
		if _, err := seed.Exec(statement); err != nil {
			t.Fatalf("%.90s: %v", statement, err)
		}
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestMigration7_Version6Database_GainsTheIndexKeepsEverythingAndHonoursOldRows(t *testing.T) {
	// Catches: a migration that rebuilds files or changes rows and counters, an index with another
	// definition (a full index would also hold the rows without a path), a schema version that stays
	// at 6 (the migration would run at every start), and recorded paths of the old database that are
	// not honoured after the upgrade.
	path := version6Database(t)
	const filesQuery = `SELECT id, cluster, node, remote_path, remote_modified, remote_size, service, name, priority, status,
		first_seen_at, last_seen_full_at, attempts, next_attempt_at, last_error, rel_path, sha256, stored_size, stored_at,
		lost_reason, lost_at, ingested_at, evicted_at, evict_reason FROM files ORDER BY id`
	const countsQuery = `SELECT cluster, status, files, bytes FROM file_counts ORDER BY cluster, status`
	const counterQuery = `SELECT cluster, node, name, files, bytes, millis FROM node_counters ORDER BY cluster, node, name`
	rowsBefore, countsBefore, countersBefore := dump(t, path, filesQuery), dump(t, path, countsQuery), dump(t, path, counterQuery)
	objectsBefore := schemaObjects(t, path)
	if len(rowsBefore) != 4 || len(countersBefore) == 0 {
		t.Fatalf("test bug: %d rows and %d counters before the migration", len(rowsBefore), len(countersBefore))
	}
	if got := userVersion(t, path); got != 6 {
		t.Fatalf("test bug: user_version = %d, want 6", got)
	}
	if got := dump(t, path, `SELECT name FROM sqlite_master WHERE name = 'files_rel_path'`); len(got) != 0 {
		t.Fatalf("test bug: files_rel_path exists in a version 6 database")
	}

	store, err := state.Open(path)
	if err != nil {
		t.Fatalf("Open on a version 6 database: %v", err)
	}
	defer store.Close()

	if got := userVersion(t, path); got != 7 || got != state.SchemaVersion() {
		t.Fatalf("user_version = %d, want 7", got)
	}
	const wantIndex = "CREATE INDEX files_rel_path ON files (rel_path) WHERE rel_path IS NOT NULL"
	if got := dump(t, path, `SELECT sql FROM sqlite_master WHERE name = 'files_rel_path'`); !slices.Equal(got, []string{wantIndex}) {
		t.Fatalf("index files_rel_path = %v, want %s", got, wantIndex)
	}
	if got := dump(t, path, `SELECT name FROM sqlite_master WHERE name = 'files_stored_path'`); !slices.Equal(got, []string{"files_stored_path"}) {
		t.Fatalf("index files_stored_path = %v, want it to stay", got)
	}
	for query, before := range map[string][]string{filesQuery: rowsBefore, countsQuery: countsBefore, counterQuery: countersBefore} {
		if got := dump(t, path, query); !slices.Equal(got, before) {
			t.Fatalf("data changed by the migration:\n got %v\nwant %v", got, before)
		}
	}
	var added []string
	oldNames := map[string]bool{}
	for _, object := range objectsBefore {
		oldNames[object.Name] = true
	}
	for _, object := range schemaObjects(t, path) {
		if !oldNames[object.Name] {
			added = append(added, object.Name)
		}
	}
	if !slices.Equal(added, []string{"files_rel_path"}) {
		t.Fatalf("objects added by the migration = %v, want only files_rel_path", added)
	}
	for rel, sha := range map[string]string{"logs/c1/n1/S/2026-11-06/s.txt": "hs", "logs/c1/n1/S/2026-11-06/i.txt": "hi", "logs/c1/n1/S/2026-11-06/v.txt": "hv"} {
		if recordsOther(t, store, rel, sha) || !recordsOther(t, store, rel, "other") {
			t.Errorf("old row of %s: same hash true or other hash false; want false and true", rel)
		}
	}
}

func TestMigration7_ReadOnlyOpenOfVersion6_IsRefusedAndNotMigrated(t *testing.T) {
	// Like the other migrations: the reader of the status command does not migrate and does not
	// accept a schema that lacks the index. Catches: a reader that accepts the old schema or
	// migrates it.
	path := version6Database(t)
	if store, err := state.OpenReadOnly(path); err == nil {
		_ = store.Close()
		t.Fatal("OpenReadOnly accepted a version 6 database")
	}
	if got := userVersion(t, path); got != 6 {
		t.Fatalf("user_version = %d, want 6, unchanged", got)
	}
}
