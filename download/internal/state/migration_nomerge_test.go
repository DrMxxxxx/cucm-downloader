package state_test

import (
	"database/sql"
	"path/filepath"
	"slices"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// version5Database builds a database as schema 5 left it, with rows that were merged into a live
// generation, one that was not, and a pending row.
func version5Database(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "state.db")
	seed, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path))
	if err != nil {
		t.Fatal(err)
	}
	statements := append([]string{}, state.MigrationsThrough(5)...)
	statements = append(statements, `PRAGMA user_version = 5`,
		`INSERT INTO files (cluster, node, remote_path, remote_modified, remote_size, service, name, priority, status,
			first_seen_at, next_attempt_at, stored_size, sha256, ingested_at, merged_into)
			VALUES ('c1', 'n1', '/m', 'm', 10, 'Call', 'calllogs_1.txt.gz', 2, 'pending', 1000, 1000, NULL, NULL, NULL, NULL)`,
		`UPDATE files SET status = 'ingested', ingested_at = 5000, stored_size = 11, sha256 = 'abc', merged_into = 'live/g1' WHERE remote_path = '/m'`,
		`INSERT INTO files (cluster, node, remote_path, remote_modified, remote_size, service, name, priority, status,
			first_seen_at, next_attempt_at) VALUES ('c1', 'n1', '/p', 'm', 10, 'Call', 'calllogs_2.txt.gz', 2, 'pending', 2000, 2000)`)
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

func TestMigration6_Version5DatabaseWithMergedRows_DropsTheColumnAndKeepsTheRows(t *testing.T) {
	// Catches: a column or index that stays, a merged row that loses its status, its
	// ingested_at or its size (it would be fetched again or counted wrongly), a changed file_counts,
	// and a schema version that stays at 5.
	path := version5Database(t)
	const rowsQuery = `SELECT id, cluster, remote_path, status, ingested_at, stored_size, sha256, first_seen_at FROM files ORDER BY id`
	const countsQuery = `SELECT cluster, status, files, bytes FROM file_counts ORDER BY cluster, status`
	rowsBefore, countsBefore := dump(t, path, rowsQuery), dump(t, path, countsQuery)
	if got := dump(t, path, `SELECT COUNT(*) FROM files WHERE merged_into IS NOT NULL`); !slices.Equal(got, []string{"1"}) {
		t.Fatalf("test bug: merged rows before = %v, want 1", got)
	}
	if got := userVersion(t, path); got != 5 {
		t.Fatalf("test bug: user_version = %d, want 5", got)
	}

	store, err := state.Open(path)
	if err != nil {
		t.Fatalf("Open on a version 5 database: %v", err)
	}
	defer store.Close()

	// The open runs migration 6 and then migration 7, so the version is 7 and the new index exists.
	if got := userVersion(t, path); got != 7 || got != state.SchemaVersion() {
		t.Fatalf("user_version = %d, want 7", got)
	}
	if got := dump(t, path, `SELECT name FROM sqlite_master WHERE name = 'files_rel_path'`); !slices.Equal(got, []string{"files_rel_path"}) {
		t.Fatalf("index files_rel_path = %v after the open of a version 5 database", got)
	}
	if slices.Contains(columnsOf(t, path, "files"), "merged_into") {
		t.Fatal("column merged_into is still there")
	}
	if got := dump(t, path, `SELECT name FROM sqlite_master WHERE name = 'files_merged'`); len(got) != 0 {
		t.Fatalf("index files_merged is still there: %v", got)
	}
	if got := dump(t, path, rowsQuery); !slices.Equal(got, rowsBefore) {
		t.Fatalf("files rows changed:\n got %v\nwant %v", got, rowsBefore)
	}
	if got := dump(t, path, countsQuery); !slices.Equal(got, countsBefore) {
		t.Fatalf("file_counts changed:\n got %v\nwant %v", got, countsBefore)
	}
}

func TestMigration6_ReadOnlyOpenOfVersion5_IsRefusedAndNotMigrated(t *testing.T) {
	// Catches: a reader that accepts a database that still has the column, and one that migrates.
	path := version5Database(t)
	if store, err := state.OpenReadOnly(path); err == nil {
		_ = store.Close()
		t.Fatal("OpenReadOnly accepted a version 5 database")
	}
	if got := userVersion(t, path); got != 5 {
		t.Fatalf("user_version = %d, want 5, unchanged", got)
	}
}
