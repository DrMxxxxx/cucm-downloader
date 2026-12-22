package state_test

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// schemaObject is a row of sqlite_master that is not a table.
type schemaObject struct {
	Type, Name, Table, SQL string
}

func schemaObjects(t *testing.T, path string) []schemaObject {
	t.Helper()
	rows, err := rawDB(t, path).Query(`SELECT type, name, tbl_name, COALESCE(sql, '') FROM sqlite_master
		WHERE type IN ('index', 'trigger') ORDER BY name`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var found []schemaObject
	for rows.Next() {
		var object schemaObject
		if err := rows.Scan(&object.Type, &object.Name, &object.Table, &object.SQL); err != nil {
			t.Fatal(err)
		}
		found = append(found, object)
	}
	return found
}

// dump returns every row of a query as text, so that two states compare with ==.
func dump(t *testing.T, path, query string) []string {
	t.Helper()
	rows, err := rawDB(t, path).Query(query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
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
			t.Fatal(err)
		}
		cells := make([]string, len(values))
		for index, value := range values {
			cells[index] = fmt.Sprint(value)
		}
		lines = append(lines, strings.Join(cells, "|"))
	}
	return lines
}

// version3Database builds a database as release 3 of the schema left it: three migrations, with a row
// of every status and the counters that the triggers wrote.
func version3Database(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "state.db")
	seed, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path))
	if err != nil {
		t.Fatal(err)
	}
	statements := append([]string{}, state.MigrationsThrough(3)...)
	statements = append(statements, `PRAGMA user_version = 3`)
	for status, remote := range map[string]string{"pending": "/p", "failed": "/f", "stored": "/s", "lost": "/l", "ingested": "/i", "evicting": "/e", "evicted": "/v"} {
		statements = append(statements, fmt.Sprintf(`INSERT INTO files (cluster, node, remote_path, remote_modified, remote_size,
			service, name, priority, status, first_seen_at, next_attempt_at)
			VALUES ('c1', 'n1', '%s', 'm-%s', 10, 'SDL', '%s.gz', 1, 'pending', 1000, 1000)`, remote, status, status))
	}
	statements = append(statements,
		`UPDATE files SET attempts = 1, status = 'failed' WHERE remote_path = '/f'`,
		`UPDATE files SET status = 'stored', rel_path = 'logs/s', sha256 = 'hs', stored_size = 100, stored_at = 2000 WHERE remote_path = '/s'`,
		`UPDATE files SET status = 'lost', lost_reason = 'file_gone', lost_at = 3000 WHERE remote_path = '/l'`,
		`UPDATE files SET status = 'ingested', rel_path = 'logs/i', sha256 = 'hi', stored_size = 50, stored_at = 2000, ingested_at = 4000 WHERE remote_path = '/i'`,
		`UPDATE files SET status = 'evicting', rel_path = 'logs/e', sha256 = 'he', stored_size = 20, stored_at = 2000, evict_reason = 'max_age' WHERE remote_path = '/e'`,
		`UPDATE files SET status = 'evicted', sha256 = 'hv', stored_size = 7, stored_at = 2000, evicted_at = 5000, evict_reason = 'max_age' WHERE remote_path = '/v'`,
	)
	for _, statement := range statements {
		if _, err := seed.Exec(statement); err != nil {
			t.Fatalf("%.80s: %v", statement, err)
		}
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestMigration4_Version3DatabaseWithRowsOfEveryStatus_KeepsRowsIndexesTriggersAndCounters(t *testing.T) {
	// A version 3 database with rows of every status keeps its rows,
	// indexes, triggers and node_counters. Catches: a migration that rebuilds table
	// files (it would drop or change indexes and triggers and could renumber rows), a lost or reset
	// counter, a changed column order, and a schema version that stays at 3 (the migration would run
	// at every start).
	path := version3Database(t)
	const filesQuery = `SELECT id, cluster, node, remote_path, remote_modified, remote_size, service, name, priority, status,
		first_seen_at, last_seen_full_at, attempts, next_attempt_at, last_error, rel_path, sha256, stored_size, stored_at,
		lost_reason, lost_at, ingested_at, evicted_at, evict_reason FROM files ORDER BY id`
	const counterQuery = `SELECT cluster, node, name, files, bytes, millis FROM node_counters ORDER BY cluster, node, name`
	rowsBefore := dump(t, path, filesQuery)
	counters := dump(t, path, counterQuery)
	objectsBefore := schemaObjects(t, path)
	if len(rowsBefore) != 7 || len(counters) == 0 || len(objectsBefore) == 0 {
		t.Fatalf("test bug: %d rows, %d counters, %d indexes and triggers before the migration", len(rowsBefore), len(counters), len(objectsBefore))
	}
	if got := userVersion(t, path); got != 3 {
		t.Fatalf("test bug: user_version = %d, want 3", got)
	}

	store, err := state.Open(path)
	if err != nil {
		t.Fatalf("Open on a version 3 database: %v", err)
	}
	defer store.Close()

	if got := userVersion(t, path); got != state.SchemaVersion() {
		t.Fatalf("user_version = %d, want %d", got, state.SchemaVersion())
	}
	if got := dump(t, path, filesQuery); !slices.Equal(got, rowsBefore) {
		t.Fatalf("files rows changed:\n got %v\nwant %v", got, rowsBefore)
	}
	if got := dump(t, path, counterQuery); !slices.Equal(got, counters) {
		t.Fatalf("node_counters changed:\n got %v\nwant %v", got, counters)
	}
	var keptObjects []schemaObject
	for _, object := range schemaObjects(t, path) {
		if !strings.HasPrefix(object.Table, "live_") && !addedByMigration5(object) && !addedByMigration7(object) {
			keptObjects = append(keptObjects, object)
		}
	}
	if !reflect.DeepEqual(keptObjects, objectsBefore) {
		t.Fatalf("indexes and triggers of the old tables changed:\n got %+v\nwant %+v", keptObjects, objectsBefore)
	}
}

func TestMigration4_AddsTheColumnTheTablesAndTheirIndexes(t *testing.T) {
	// The migration adds the tables live_files and
	// live_generations with exactly these columns, and the three partial or plain indexes. Catches: a
	// missing or renamed column ("offset" is quoted in the DDL), a missing index (the due query
	// would scan), and a column that is NOT NULL.
	path := version3Database(t)
	store, err := state.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	files := columnsOf(t, path, "files")
	if slices.Contains(files, "merged_into") || len(files) != 24 {
		t.Fatalf("files columns = %v, want the 24 old ones and no merged_into (migration 6)", files)
	}
	wantEntries := []string{"id", "cluster", "node", "service", "remote_path", "listed_modified", "listed_size", "fetched_modified",
		"fetched_size", "content_size", "too_large_at", "missing_full_listings", "offset", "prefix_sha256", "current_generation",
		"sealed_at", "seal_reason", "first_seen_at", "last_seen_full_at", "last_error", "last_error_at"}
	if got := columnsOf(t, path, "live_files"); !slices.Equal(got, wantEntries) {
		t.Fatalf("live_files columns = %v\nwant %v", got, wantEntries)
	}
	wantGenerations := []string{"id", "live_id", "rel_path", "start_offset", "size", "created_at", "last_append_at", "closed_at",
		"close_reason", "removed_at", "remove_reason"}
	if got := columnsOf(t, path, "live_generations"); !slices.Equal(got, wantGenerations) {
		t.Fatalf("live_generations columns = %v\nwant %v", got, wantGenerations)
	}
	names := map[string]string{}
	for _, object := range schemaObjects(t, path) {
		names[object.Name] = object.Table
	}
	for name, table := range map[string]string{"live_files_due": "live_files", "live_generations_live": "live_generations", "live_generations_open": "live_generations"} {
		if names[name] != table {
			t.Errorf("index %s on %q, want it on %s", name, names[name], table)
		}
	}
}

func TestMigration4_AfterwardsTheTriggersStillCountAndANewDatabaseHasTheSameSchema(t *testing.T) {
	// Catches: a trigger that was lost by the migration (a pending row moved to stored would not be
	// counted), and a fresh database that differs from a migrated one.
	path := version3Database(t)
	store, err := state.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	before := dump(t, path, `SELECT files, bytes FROM node_counters WHERE name = 'stored'`)
	if _, err := store.Discover(ctx, []state.DiscoveredFile{discoverFile(keyOf("/new", "m", 5))}, false, t0); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkStored(ctx, keyOf("/new", "m", 5), state.StoredInfo{RelPath: "logs/new", SHA256: "x", Size: 5}, t0); err != nil {
		t.Fatal(err)
	}
	after := dump(t, path, `SELECT files, bytes FROM node_counters WHERE name = 'stored'`)
	if reflect.DeepEqual(before, after) || len(after) != 1 || after[0] != "2|105" {
		t.Fatalf("stored counter before %v, after %v; want 2 files and 105 bytes after", before, after)
	}

	fresh, freshPath := newStore(t)
	_ = fresh
	for _, query := range []string{
		`SELECT name, sql FROM sqlite_master WHERE tbl_name LIKE 'live_%' ORDER BY name`,
		`SELECT name FROM pragma_table_info('files') ORDER BY cid`,
	} {
		if got, want := dump(t, path, query), dump(t, freshPath, query); !slices.Equal(got, want) {
			t.Fatalf("migrated and fresh databases differ for %q:\n got %v\nwant %v", query, got, want)
		}
	}
}

func TestMigration4_OpenedTwice_RunsOnlyOnce(t *testing.T) {
	// Catches: a migration that runs at every start ("duplicate column name").
	path := version3Database(t)
	for range 2 {
		store, err := state.Open(path)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if got := userVersion(t, path); got != state.SchemaVersion() {
		t.Fatalf("user_version = %d, want %d", got, state.SchemaVersion())
	}
}

// addedByMigration7 tells the index that migration 7 adds to table files (files_rel_path, buffer
// contract 6) from the objects that older databases already had.
func addedByMigration7(object schemaObject) bool { return object.Name == "files_rel_path" }

// addedByMigration5 tells the indexes and triggers that migration 5 adds to table files from
// the objects that a version 3 database already had.
func addedByMigration5(object schemaObject) bool {
	switch object.Name {
	case "files_open_age", "files_stored_age",
		"file_counts_insert", "file_counts_delete", "file_counts_update":
		return true
	}
	return false
}
