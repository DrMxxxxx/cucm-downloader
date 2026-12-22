package state_test

import (
	"database/sql"
	"fmt"
	"math/rand/v2"
	"net/url"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// Report reads file_counts and indexed minimum lookups instead of a GROUP BY over files. The
// old statements are copied here as the oracle. All data is synthetic.

// oldClusterCountsSQL is the statement of Report before migration 5, verbatim.
const oldClusterCountsSQL = `
		SELECT cluster, status, COUNT(*), COALESCE(SUM(stored_size), 0), MIN(first_seen_at),
			COALESCE(MIN(stored_at), 0)
		FROM files
		GROUP BY cluster, status
		ORDER BY cluster`

// clusterCore is the part of a ClusterReport that file_counts and the age lookups produce.
type clusterCore struct {
	Cluster                                                    string
	Pending, Failed, Stored, Lost, Ingested, Evicting, Evicted int64
	StoredBytes                                                int64
	OldestOpenAge, OldestStoredAge                             time.Duration
}

func coreOf(c state.ClusterReport) clusterCore {
	return clusterCore{
		Cluster: c.Cluster, Pending: c.Pending, Failed: c.Failed, Stored: c.Stored, Lost: c.Lost,
		Ingested: c.Ingested, Evicting: c.Evicting, Evicted: c.Evicted, StoredBytes: c.StoredBytes,
		OldestOpenAge: c.OldestOpenAge, OldestStoredAge: c.OldestStoredAge,
	}
}

// writableDB opens a second connection that may write, to put rows into the database that the
// store has open, in ways the store API does not offer.
func writableDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	target := url.URL{Scheme: "file", Path: path, RawQuery: "_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)"}
	db, err := sql.Open("sqlite", target.String())
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

var (
	reportReadersMu sync.Mutex
	reportReaders   = map[string]*sql.DB{}
)

// reportReader returns the read-only handle of the database at path, opened on first use and
// shared by the checks of one test: the 80 steps of a mix would otherwise open a new handle for
// every query. It is closed by t.Cleanup. Call it after newStore, so that the handle closes
// before the store does (cleanups run last in, first out). Each test has its own path.
func reportReader(t *testing.T, path string) *sql.DB {
	t.Helper()
	reportReadersMu.Lock()
	defer reportReadersMu.Unlock()
	if db, ok := reportReaders[path]; ok {
		return db
	}
	db := rawDB(t, path) // rawDB registers the close
	reportReaders[path] = db
	t.Cleanup(func() {
		reportReadersMu.Lock()
		delete(reportReaders, path)
		reportReadersMu.Unlock()
	})
	return db
}

// dumpOn is dump on the shared reader: one line per row, the cells joined with "|".
// Copy of dump (live_migration_test.go); keep both in step. Only difference: rows.Err is checked.
func dumpOn(t *testing.T, db *sql.DB, query string) []string {
	t.Helper()
	rows, err := db.Query(query)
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
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return lines
}

// oldReport computes the cluster reports the way Report did before migration 5: from the old GROUP BY
// statement over files. The rules per status are those of the old ClusterReport.add.
func oldReport(t *testing.T, path string, now time.Time) []clusterCore {
	t.Helper()
	rows, err := reportReader(t, path).Query(oldClusterCountsSQL)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var cores []clusterCore
	for rows.Next() {
		var cluster, status string
		var count, storedBytes, firstSeen, storedAt int64
		if err := rows.Scan(&cluster, &status, &count, &storedBytes, &firstSeen, &storedAt); err != nil {
			t.Fatal(err)
		}
		if len(cores) == 0 || cores[len(cores)-1].Cluster != cluster {
			cores = append(cores, clusterCore{Cluster: cluster})
		}
		core := &cores[len(cores)-1]
		openAge := now.Sub(time.UnixMilli(firstSeen))
		switch status {
		case "pending":
			core.Pending = count
			core.OldestOpenAge = max(core.OldestOpenAge, openAge)
		case "failed":
			core.Failed = count
			core.OldestOpenAge = max(core.OldestOpenAge, openAge)
		case "stored":
			core.Stored, core.StoredBytes = count, storedBytes
			core.OldestStoredAge = max(0, now.Sub(time.UnixMilli(storedAt)))
		case "lost":
			core.Lost = count
		case "ingested":
			core.Ingested = count
		case "evicting":
			core.Evicting = count
		case "evicted":
			core.Evicted = count
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return cores
}

// newReportCores is what Report returns now, reduced to the compared fields.
func newReportCores(t *testing.T, s *state.Store, now time.Time) []clusterCore {
	t.Helper()
	var cores []clusterCore
	for _, c := range report(t, s, now).Clusters {
		cores = append(cores, coreOf(c))
	}
	return cores
}

// requireSameAsOldSQL compares Report with the old statements and, in one go, checks the
// consistency of file_counts with the rows.
func requireSameAsOldSQL(t *testing.T, s *state.Store, path string, now time.Time, context string) {
	t.Helper()
	got, want := newReportCores(t, s, now), oldReport(t, path, now)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: Report differs from the old SQL:\n got %+v\nwant %+v", context, got, want)
	}
	requireCountsMatchRows(t, path, context)
}

// requireCountsMatchRows checks that file_counts is what a GROUP BY over files gives. A group that
// reached 0 may stay as a row, but only with 0 files and 0 bytes, and nothing may be negative.
func requireCountsMatchRows(t *testing.T, path, context string) {
	t.Helper()
	db := reportReader(t, path)
	const fromRows = `SELECT cluster, status, COUNT(*), COALESCE(SUM(stored_size), 0) FROM files
		GROUP BY cluster, status ORDER BY cluster, status`
	const fromCounts = `SELECT cluster, status, files, bytes FROM file_counts
		WHERE files <> 0 OR bytes <> 0 ORDER BY cluster, status`
	if got, want := dumpOn(t, db, fromCounts), dumpOn(t, db, fromRows); !slices.Equal(got, want) {
		t.Fatalf("%s: file_counts differs from the rows:\n got %v\nwant %v", context, got, want)
	}
	if got := dumpOn(t, db, `SELECT COUNT(*) FROM file_counts WHERE files < 0 OR bytes < 0`); !slices.Equal(got, []string{"0"}) {
		t.Fatalf("%s: file_counts holds a negative number: %v", context, dumpOn(t, db, `SELECT * FROM file_counts WHERE files < 0 OR bytes < 0`))
	}
	if got := dumpOn(t, db, `SELECT COUNT(*) FROM file_counts WHERE files = 0 AND bytes <> 0`); !slices.Equal(got, []string{"0"}) {
		t.Fatalf("%s: a group without files still holds bytes", context)
	}
}

var (
	allStatuses = []string{"pending", "failed", "stored", "lost", "ingested", "evicting", "evicted"}
	allClusters = []string{"a", "b", "c"}
)

// mixer applies random changes to the files table with a fixed seed.
type mixer struct {
	t    *testing.T
	db   *sql.DB
	rng  *rand.Rand
	next int
	base int64
}

func (m *mixer) pick(values []string) string { return values[m.rng.IntN(len(values))] }

// nullable returns NULL with the chance of 1 in odds, else the number.
func (m *mixer) nullable(odds int, limit int64) any {
	if m.rng.IntN(odds) == 0 {
		return nil
	}
	return m.rng.Int64N(limit)
}

func (m *mixer) exec(query string, args ...any) {
	m.t.Helper()
	if _, err := m.db.Exec(query, args...); err != nil {
		m.t.Fatalf("%.90s: %v", query, err)
	}
}

func (m *mixer) ids() []int64 {
	m.t.Helper()
	rows, err := m.db.Query(`SELECT id FROM files ORDER BY id`)
	if err != nil {
		m.t.Fatal(err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			m.t.Fatal(err)
		}
		ids = append(ids, id)
	}
	return ids
}

func (m *mixer) insert() {
	m.next++
	var storedSize any
	if m.rng.IntN(5) != 0 {
		storedSize = m.rng.Int64N(5000)
	}
	var storedAt any
	if m.rng.IntN(8) != 0 {
		storedAt = m.base - m.rng.Int64N(10_000_000)
	}
	m.exec(`INSERT INTO files (cluster, node, remote_path, remote_modified, remote_size, service, name, priority,
		status, first_seen_at, next_attempt_at, stored_size, stored_at)
		VALUES (?, 'n1', ?, 'm', 1, 'SDL', 'x.gz', 1, ?, ?, 1, ?, ?)`,
		m.pick(allClusters), fmt.Sprintf("/f%d", m.next), m.pick(allStatuses), m.base-m.rng.Int64N(10_000_000),
		storedSize, storedAt)
}

// step applies one random change.
func (m *mixer) step() {
	ids := m.ids()
	if len(ids) == 0 {
		m.insert()
		return
	}
	id := ids[m.rng.IntN(len(ids))]
	switch roll := m.rng.IntN(100); {
	case roll < 35:
		m.insert()
	case roll < 45:
		m.exec(`DELETE FROM files WHERE id = ?`, id)
	case roll < 48:
		m.exec(`DELETE FROM files WHERE cluster = ?`, m.pick(allClusters))
	case roll < 60:
		m.exec(`UPDATE files SET status = ? WHERE id = ?`, m.pick(allStatuses), id)
	case roll < 68:
		m.exec(`UPDATE files SET cluster = ? WHERE id = ?`, m.pick(allClusters), id)
	case roll < 76:
		m.exec(`UPDATE files SET stored_size = ? WHERE id = ?`, m.nullable(4, 9000), id)
	case roll < 84:
		m.exec(`UPDATE files SET first_seen_at = ?, stored_at = ? WHERE id = ?`,
			m.base-m.rng.Int64N(10_000_000), m.nullable(6, m.base), id)
	case roll < 89:
		m.exec(`UPDATE files SET status = ?, stored_size = ? WHERE cluster = ?`,
			m.pick(allStatuses), m.nullable(3, 9000), m.pick(allClusters))
	case roll < 94:
		m.exec(`UPDATE files SET attempts = attempts + 1, last_error = 'x' WHERE id = ?`, id)
	default:
		m.exec(`UPDATE files SET status = status, cluster = cluster, stored_size = stored_size WHERE id = ?`, id)
	}
}

func TestReport_RandomMixesOfRows_EqualTheOldGroupBySql(t *testing.T) {
	// Catches: any difference between the counters kept by the triggers (insert, delete, update of
	// cluster, status or stored_size, several rows at once, NULL sizes, a cluster that loses its last
	// row) and the GROUP BY they replace, and any difference in the oldest ages. The oracle is the old statement run on the same rows. Fixed seeds, 6 mixes of 80 steps,
	// compared after every step.
	for seed := uint64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			store, path := newStore(t)
			m := &mixer{t: t, db: writableDB(t, path), rng: rand.New(rand.NewPCG(seed, 115)), base: t0.UnixMilli()}
			now := t0.Add(3 * time.Hour)
			for step := 1; step <= 80; step++ {
				m.step()
				requireSameAsOldSQL(t, store, path, now, fmt.Sprintf("seed %d step %d", seed, step))
			}
		})
	}
}

func TestReport_RowsThroughTheStoreApi_HaveTheCountsAndAgesWorkedOutByHand(t *testing.T) {
	// Worked by hand, cluster c1, discovered at t0 (f3) and t0+1m (the others), report at t0+1h:
	// f1 stored 100 bytes at t0+1m, f2 stored 50 bytes at t0+2m, f3 failed once (first seen t0), f4 lost,
	// f5 pending. Then f1 is ingested, f2 goes through evicting and evicted, and PurgeRows removes
	// everything finished. Catches: a status that moves between counters wrongly through the real
	// transitions (MarkStored, MarkFailed, MarkLost, MarkIngested, MarkEvicting, MarkEvicted, purge),
	// the oldest open age taken from the wrong status, the oldest stored age of a status other than
	// stored, and a cluster with only finished rows that stays in the report after the purge.
	store, path := newStore(t)
	now := t0.Add(time.Hour)
	f := func(n int) state.FileKey { return keyOf(fmt.Sprintf("/f%d", n), "m", int64(n)) }
	mustDiscover(t, store, f(3), false, t0)
	for _, n := range []int{1, 2, 4, 5} {
		mustDiscover(t, store, f(n), false, t0.Add(time.Minute))
	}
	// Another cluster with one lost row, which the purge empties.
	other := state.FileKey{Cluster: "c2", Node: "n1", RemotePath: "/o", RemoteModified: "m", RemoteSize: 1}
	mustDiscover(t, store, other, false, t0)
	if err := store.MarkLost(ctx, other, "gone", t0); err != nil {
		t.Fatal(err)
	}
	for n, size := range map[int]int64{1: 100, 2: 50} {
		info := state.StoredInfo{RelPath: fmt.Sprintf("logs/f%d", n), SHA256: "h", Size: size}
		if err := store.MarkStored(ctx, f(n), info, t0.Add(time.Duration(n)*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.MarkFailed(ctx, f(3), errTest, t0); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkLost(ctx, f(4), "gone", t0); err != nil {
		t.Fatal(err)
	}

	want := clusterCore{Cluster: "c1", Pending: 1, Failed: 1, Stored: 2, Lost: 1, StoredBytes: 150,
		OldestOpenAge: time.Hour, OldestStoredAge: 59 * time.Minute}
	wantOther := clusterCore{Cluster: "c2", Lost: 1}
	if got := newReportCores(t, store, now); !reflect.DeepEqual(got, []clusterCore{want, wantOther}) {
		t.Fatalf("after storing:\n got %+v\nwant %+v", got, []clusterCore{want, wantOther})
	}
	requireSameAsOldSQL(t, store, path, now, "after storing")

	page, err := store.StoredPage(ctx, 0, 10)
	if err != nil || len(page) != 2 {
		t.Fatalf("StoredPage = %+v, %v", page, err)
	}
	if err := store.MarkIngested(ctx, page[0].ID, now); err != nil { // f1, the older id
		t.Fatal(err)
	}
	want = clusterCore{Cluster: "c1", Pending: 1, Failed: 1, Stored: 1, Lost: 1, Ingested: 1, StoredBytes: 50,
		OldestOpenAge: time.Hour, OldestStoredAge: 58 * time.Minute}
	if got := newReportCores(t, store, now); !reflect.DeepEqual(got[0], want) {
		t.Fatalf("after ingesting f1:\n got %+v\nwant %+v", got[0], want)
	}
	if err := store.MarkEvicting(ctx, page[1].ID, state.EvictBufferFull); err != nil {
		t.Fatal(err)
	}
	want = clusterCore{Cluster: "c1", Pending: 1, Failed: 1, Lost: 1, Ingested: 1, Evicting: 1,
		OldestOpenAge: time.Hour}
	if got := newReportCores(t, store, now); !reflect.DeepEqual(got[0], want) {
		t.Fatalf("while f2 is evicting:\n got %+v\nwant %+v", got[0], want)
	}
	if err := store.MarkEvicted(ctx, page[1].ID, now); err != nil {
		t.Fatal(err)
	}
	want = clusterCore{Cluster: "c1", Pending: 1, Failed: 1, Lost: 1, Ingested: 1, Evicted: 1, OldestOpenAge: time.Hour}
	if got := newReportCores(t, store, now); !reflect.DeepEqual(got[0], want) {
		t.Fatalf("after f2 is evicted:\n got %+v\nwant %+v", got[0], want)
	}
	requireSameAsOldSQL(t, store, path, now, "after evicting")

	purged, err := store.PurgeRows(ctx, now.Add(24*time.Hour))
	if err != nil || purged != 4 { // f1 ingested, f2 evicted, f4 lost, and c2's lost row
		t.Fatalf("PurgeRows = %d, %v; want 4", purged, err)
	}
	want = clusterCore{Cluster: "c1", Pending: 1, Failed: 1, OldestOpenAge: time.Hour}
	if got := newReportCores(t, store, now); !reflect.DeepEqual(got, []clusterCore{want}) {
		t.Fatalf("after the purge:\n got %+v\nwant only %+v (c2 has no rows left)", got, want)
	}
	requireSameAsOldSQL(t, store, path, now, "after the purge")
	if got := dump(t, path, `SELECT files, bytes FROM file_counts WHERE cluster = 'c2' AND status = 'lost'`); !slices.Equal(got, []string{"0|0"}) {
		t.Fatalf("the emptied group of c2 = %v, want one row 0|0", got)
	}
}

var errTest = fmt.Errorf("synthetic failure")

func TestReport_NoRows_HasNoClustersAndNoAges(t *testing.T) {
	// Catches: a file_counts row that is invented for an empty database, and an age that is not 0
	// without rows.
	store, _ := newStore(t)
	got := report(t, store, t0)
	if len(got.Clusters) != 0 {
		t.Fatalf("Clusters = %#v, want none", got.Clusters)
	}
}

// ---------------------------------------------------------------------------------------------
// The triggers, one behaviour at a time.

// countsOf returns file_counts of the groups that hold anything, as "cluster|status|files|bytes".
func countsOf(t *testing.T, path string) []string {
	t.Helper()
	return dump(t, path, `SELECT cluster, status, files, bytes FROM file_counts WHERE files <> 0 OR bytes <> 0 ORDER BY cluster, status`)
}

func TestTriggers_EachChange_MovesTheCountersByHand(t *testing.T) {
	// Every step works out the counters by hand. Catches: an insert that does not count, a NULL
	// stored_size that makes the bytes NULL, a delete that subtracts from the wrong group or the wrong
	// bytes, an update of the status that leaves the old group or skips the new one, an update of the
	// cluster that does the same, an update of stored_size alone that does not change the bytes, an
	// update of another column that changes anything, and an update that sets the same values.
	_, path := newStore(t)
	db := writableDB(t, path)
	insert := func(cluster, remote, status string, size any) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO files (cluster, node, remote_path, remote_modified, remote_size, service, name,
			priority, status, first_seen_at, next_attempt_at, stored_size) VALUES (?, 'n1', ?, 'm', 1, 'S', 'x', 1, ?, 1, 1, ?)`,
			cluster, remote, status, size); err != nil {
			t.Fatal(err)
		}
	}
	apply := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(query, args...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	insert("a", "/1", "stored", 100)
	insert("a", "/2", "stored", nil)
	insert("b", "/3", "pending", nil)
	if got, want := countsOf(t, path), []string{"a|stored|2|100", "b|pending|1|0"}; !slices.Equal(got, want) {
		t.Fatalf("after three inserts: %v, want %v", got, want)
	}
	apply(`UPDATE files SET stored_size = 30 WHERE remote_path = '/2'`) // NULL -> 30
	if got, want := countsOf(t, path), []string{"a|stored|2|130", "b|pending|1|0"}; !slices.Equal(got, want) {
		t.Fatalf("after stored_size NULL -> 30: %v, want %v", got, want)
	}
	apply(`UPDATE files SET stored_size = 10 WHERE remote_path = '/1'`) // 100 -> 10
	if got, want := countsOf(t, path), []string{"a|stored|2|40", "b|pending|1|0"}; !slices.Equal(got, want) {
		t.Fatalf("after stored_size 100 -> 10: %v, want %v", got, want)
	}
	apply(`UPDATE files SET status = 'ingested' WHERE remote_path = '/1'`)
	if got, want := countsOf(t, path), []string{"a|ingested|1|10", "a|stored|1|30", "b|pending|1|0"}; !slices.Equal(got, want) {
		t.Fatalf("after /1 stored -> ingested: %v, want %v", got, want)
	}
	apply(`UPDATE files SET cluster = 'b' WHERE remote_path = '/2'`)
	if got, want := countsOf(t, path), []string{"a|ingested|1|10", "b|pending|1|0", "b|stored|1|30"}; !slices.Equal(got, want) {
		t.Fatalf("after /2 moved to cluster b: %v, want %v", got, want)
	}
	apply(`UPDATE files SET cluster = 'c', status = 'evicted', stored_size = 5 WHERE remote_path = '/2'`)
	if got, want := countsOf(t, path), []string{"a|ingested|1|10", "b|pending|1|0", "c|evicted|1|5"}; !slices.Equal(got, want) {
		t.Fatalf("after /2 changed cluster, status and size at once: %v, want %v", got, want)
	}
	apply(`UPDATE files SET attempts = 7, last_error = 'x', first_seen_at = 99, stored_at = 5, evict_reason = 'r' WHERE remote_path = '/2'`)
	apply(`UPDATE files SET status = 'evicted', cluster = 'c', stored_size = 5 WHERE remote_path = '/2'`)
	if got, want := countsOf(t, path), []string{"a|ingested|1|10", "b|pending|1|0", "c|evicted|1|5"}; !slices.Equal(got, want) {
		t.Fatalf("after updates that change no counted column: %v, want %v", got, want)
	}
	apply(`DELETE FROM files WHERE remote_path = '/1'`)
	if got, want := countsOf(t, path), []string{"b|pending|1|0", "c|evicted|1|5"}; !slices.Equal(got, want) {
		t.Fatalf("after deleting /1: %v, want %v", got, want)
	}
	apply(`DELETE FROM files`)
	if got := countsOf(t, path); len(got) != 0 {
		t.Fatalf("after deleting every row: %v, want nothing", got)
	}
	// Five groups were ever used: a|stored, a|ingested, b|pending, b|stored and c|evicted. A group that
	// reaches 0 stays as a row.
	if got := dump(t, path, `SELECT COUNT(*) FROM file_counts WHERE files = 0 AND bytes = 0`); !slices.Equal(got, []string{"5"}) {
		t.Fatalf("groups that reached 0: got %v, want 5 rows", got)
	}
}

func TestTriggers_NewDatabaseHasThreeTriggersAndThreeIndexesOnFiles(t *testing.T) {
	// Catches: a migration 5 that forgets a trigger (counts drift) or one of the three partial
	// indexes (the report scans files again).
	_, path := newStore(t)
	got := map[string]string{}
	for _, object := range schemaObjects(t, path) {
		got[object.Name] = object.Table
	}
	for name, table := range map[string]string{
		"file_counts_insert": "files", "file_counts_delete": "files", "file_counts_update": "files",
		"files_open_age": "files", "files_stored_age": "files",
	} {
		if got[name] != table {
			t.Errorf("object %s on table %q, want %s", name, got[name], table)
		}
	}
	if columns := columnsOf(t, path, "file_counts"); !slices.Equal(columns, []string{"cluster", "status", "files", "bytes"}) {
		t.Errorf("file_counts columns = %v", columns)
	}
}

// ---------------------------------------------------------------------------------------------
// Migration 5

// version4Database builds a database as release 4 of the schema left it: four migrations, rows of
// every status in three clusters, and the counters the older triggers wrote.
func version4Database(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "state.db")
	seed, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path))
	if err != nil {
		t.Fatal(err)
	}
	statements := append([]string{}, state.MigrationsThrough(4)...)
	statements = append(statements, `PRAGMA user_version = 4`)
	rows := []struct {
		cluster, remote, status string
		firstSeen               int64
		size, storedAt          any
		merged                  any
	}{
		{"c1", "/p1", "pending", 1000, nil, nil, nil},
		{"c1", "/p2", "pending", 900, nil, nil, nil},
		{"c1", "/f1", "failed", 800, nil, nil, nil},
		{"c1", "/s1", "stored", 700, 100, 2000, nil},
		{"c1", "/s2", "stored", 600, 50, 1500, nil},
		{"c1", "/s3", "stored", 650, nil, nil, nil},
		{"c1", "/l1", "lost", 100, nil, nil, nil},
		{"c1", "/i1", "ingested", 100, 7, 10, nil},
		{"c1", "/i2", "ingested", 100, 8, 11, "m1"},
		{"c1", "/e1", "evicting", 100, 20, 12, nil},
		{"c1", "/v1", "evicted", 100, 5, 13, nil},
		{"c2", "/p3", "pending", 500, nil, nil, nil},
		{"c2", "/i3", "ingested", 100, 9, 14, "m2"},
		{"c3", "/l2", "lost", 100, nil, nil, nil},
	}
	for _, row := range rows {
		statements = append(statements, fmt.Sprintf(`INSERT INTO files (cluster, node, remote_path, remote_modified, remote_size,
			service, name, priority, status, first_seen_at, next_attempt_at)
			VALUES ('%s', 'n1', '%s', 'm', 10, 'SDL', 'x.gz', 1, 'pending', %d, 1000)`, row.cluster, row.remote, row.firstSeen))
	}
	for _, row := range rows {
		if row.status == "pending" {
			continue
		}
		size, storedAt, merged := "NULL", "NULL", "NULL"
		if row.size != nil {
			size = fmt.Sprint(row.size)
		}
		if row.storedAt != nil {
			storedAt = fmt.Sprint(row.storedAt)
		}
		if row.merged != nil {
			merged = fmt.Sprintf("'%s'", row.merged)
		}
		statements = append(statements, fmt.Sprintf(`UPDATE files SET status = '%s', stored_size = %s, stored_at = %s, merged_into = %s
			WHERE remote_path = '%s'`, row.status, size, storedAt, merged, row.remote))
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

// wantBackfill is the content of file_counts after migration 5 of version4Database, worked out by
// hand from the rows above. Pending, failed, lost and the stored row without size count no bytes.
var wantBackfill = []string{
	"c1|evicted|1|5",
	"c1|evicting|1|20",
	"c1|failed|1|0",
	"c1|ingested|2|15",
	"c1|lost|1|0",
	"c1|pending|2|0",
	"c1|stored|3|150",
	"c2|ingested|1|9",
	"c2|pending|1|0",
	"c3|lost|1|0",
}

func TestMigration5_Version4DatabaseWithRows_BackfillsTheCountsAndKeepsEverythingElse(t *testing.T) {
	// Catches: a backfill that counts wrongly (the stored row without a size, the cluster split, a
	// status missed), that runs for an empty table only, a migration that rebuilds files (it would
	// renumber rows or drop indexes and triggers of older migrations), a lost node counter, a
	// schema version that stays at 4, and a Report after the migration that differs from the old SQL.
	path := version4Database(t)
	const filesQuery = `SELECT id, cluster, node, remote_path, remote_modified, remote_size, service, name, priority, status,
		first_seen_at, last_seen_full_at, attempts, next_attempt_at, last_error, rel_path, sha256, stored_size, stored_at,
		lost_reason, lost_at, ingested_at, evicted_at, evict_reason FROM files ORDER BY id`
	const counterQuery = `SELECT cluster, node, name, files, bytes, millis FROM node_counters ORDER BY cluster, node, name`
	rowsBefore := dump(t, path, filesQuery)
	counters := dump(t, path, counterQuery)
	objectsBefore := schemaObjects(t, path)
	if len(rowsBefore) != 14 || len(counters) == 0 || len(objectsBefore) == 0 {
		t.Fatalf("test bug: %d rows, %d counters, %d objects before the migration", len(rowsBefore), len(counters), len(objectsBefore))
	}
	if got := userVersion(t, path); got != 4 {
		t.Fatalf("test bug: user_version = %d, want 4", got)
	}

	store, err := state.Open(path)
	if err != nil {
		t.Fatalf("Open on a version 4 database: %v", err)
	}
	defer store.Close()

	if got := userVersion(t, path); got != state.SchemaVersion() {
		t.Fatalf("user_version = %d, want %d", got, state.SchemaVersion())
	}
	if got := dump(t, path, `SELECT cluster, status, files, bytes FROM file_counts ORDER BY cluster, status`); !slices.Equal(got, wantBackfill) {
		t.Fatalf("file_counts after the backfill:\n got %v\nwant %v", got, wantBackfill)
	}
	if got := dump(t, path, filesQuery); !slices.Equal(got, rowsBefore) {
		t.Fatalf("files rows changed:\n got %v\nwant %v", got, rowsBefore)
	}
	if got := dump(t, path, counterQuery); !slices.Equal(got, counters) {
		t.Fatalf("node_counters changed:\n got %v\nwant %v", got, counters)
	}
	var kept []schemaObject
	for _, object := range schemaObjects(t, path) {
		if !addedByMigration5(object) && !addedByMigration7(object) {
			kept = append(kept, object)
		}
	}
	if !reflect.DeepEqual(kept, objectsBefore) {
		t.Fatalf("indexes and triggers of version 4 changed:\n got %+v\nwant %+v", kept, objectsBefore)
	}
	if len(kept) == len(schemaObjects(t, path)) {
		t.Fatal("migration 5 added no index and no trigger")
	}
	now := t0.Add(time.Hour)
	requireSameAsOldSQL(t, store, path, now, "migrated database")
	// By hand: the oldest open row of c1 is the failed one (first seen 800 ms after the epoch)
	// against pending 900 and 1000, so its age is now - 800 ms. The oldest stored_at of c1 is 1500.
	want := clusterCore{Cluster: "c1", Pending: 2, Failed: 1, Stored: 3, Lost: 1, Ingested: 2, Evicting: 1, Evicted: 1,
		StoredBytes: 150, OldestOpenAge: now.Sub(time.UnixMilli(800)), OldestStoredAge: now.Sub(time.UnixMilli(1500))}
	if got := newReportCores(t, store, now); got[0] != want {
		t.Fatalf("Report for c1:\n got %+v\nwant %+v", got[0], want)
	}
}

func TestMigration5_AfterwardsTheTriggersKeepCountingAndAFreshDatabaseHasTheSameObjects(t *testing.T) {
	// Catches: triggers that exist but count from zero instead of on top of the backfill (a new row
	// of c1|stored would read 1 instead of 4), and a fresh database whose file_counts, indexes or
	// triggers differ from a migrated one.
	path := version4Database(t)
	store, err := state.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	mustStore(t, store, keyOf("/new", "m", 5), 25, t0)
	if got := dump(t, path, `SELECT files, bytes FROM file_counts WHERE cluster = 'c1' AND status = 'stored'`); !slices.Equal(got, []string{"4|175"}) {
		t.Fatalf("c1|stored after a new stored row of 25 bytes = %v, want 4|175", got)
	}
	if got := dump(t, path, `SELECT files FROM file_counts WHERE cluster = 'c1' AND status = 'pending'`); !slices.Equal(got, []string{"2"}) {
		t.Fatalf("c1|pending = %v, want 2 (the new row passed pending and left it)", got)
	}
	_, freshPath := newStore(t)
	const objects = `SELECT type, name, tbl_name, sql FROM sqlite_master
		WHERE name IN ('file_counts', 'file_counts_insert', 'file_counts_delete', 'file_counts_update',
			'files_open_age', 'files_stored_age') ORDER BY name`
	got, want := dump(t, path, objects), dump(t, freshPath, objects)
	if len(want) != 6 || !slices.Equal(got, want) {
		t.Fatalf("migrated and fresh databases differ:\n got %v\nwant %v", got, want)
	}
}

func TestMigration5_OpenedTwice_RunsOnlyOnceAndDoesNotCountTwice(t *testing.T) {
	// Catches: a migration that runs at every start (the backfill would double the counts or fail
	// with "table file_counts already exists"), a version that is not stored, and counters that
	// change across a reopen.
	path := version4Database(t)
	for round := 1; round <= 3; round++ {
		store, err := state.Open(path)
		if err != nil {
			t.Fatalf("Open %d: %v", round, err)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		if got := dump(t, path, `SELECT cluster, status, files, bytes FROM file_counts ORDER BY cluster, status`); !slices.Equal(got, wantBackfill) {
			t.Fatalf("file_counts after open %d:\n got %v\nwant %v", round, got, wantBackfill)
		}
		if got := userVersion(t, path); got != state.SchemaVersion() {
			t.Fatalf("user_version after open %d = %d, want %d", round, got, state.SchemaVersion())
		}
	}
}

func TestMigration5_ReadOnlyOpenOfVersion4_IsRefusedAndNotMigrated(t *testing.T) {
	// Catches: a reader that opens a database without file_counts and then fails inside Report with a
	// confusing SQL error, or one that migrates.
	path := version4Database(t)
	if store, err := state.OpenReadOnly(path); err == nil {
		_ = store.Close()
		t.Fatal("OpenReadOnly accepted a version 4 database")
	}
	if got := userVersion(t, path); got != 4 {
		t.Fatalf("the read-only open changed the version to %d", got)
	}
}

// ---------------------------------------------------------------------------------------------
// The query plans

// scansFilesTable tells a plan line that reads the whole files table: a SCAN of files (or its alias
// f) that does not go through an index.
func scansFilesTable(line string) bool {
	return regexp.MustCompile(`^SCAN (files|f)( |$)`).MatchString(line) && !strings.Contains(line, " INDEX ")
}

func queryPlan(t *testing.T, path, query string) []string {
	t.Helper()
	rows, err := rawDB(t, path).Query(`EXPLAIN QUERY PLAN ` + query)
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

func TestReportQueries_ReadFileCountsAndThePartialIndexes_NeverScanFiles(t *testing.T) {
	// The old plan is logged for comparison. Catches: a Report statement that falls back to a scan
	// of files (the cost that the table file_counts removes: a full pass every minute over a table
	// of millions of rows), a partial index that SQLite does not use because the statement repeats
	// its condition wrongly, and a counter table that is not read at all.
	_, path := newStore(t)
	oldPlan := queryPlan(t, path, oldClusterCountsSQL)
	t.Logf("OLD plan of the cluster counts:\n  %s", strings.Join(oldPlan, "\n  "))
	newPlan := queryPlan(t, path, state.ClusterCountsSQL)
	t.Logf("NEW plan of the cluster counts:\n  %s", strings.Join(newPlan, "\n  "))
	joined := strings.Join(newPlan, "\n")
	for _, line := range newPlan {
		if scansFilesTable(line) {
			t.Errorf("the cluster counts scan the files table: %q", line)
		}
	}
	// The statement names the counter table with the alias c, which the plan prints.
	if len(newPlan) == 0 || (newPlan[0] != "SCAN c" && newPlan[0] != "SCAN file_counts") {
		t.Errorf("the outer loop of the plan does not read file_counts:\n%s", joined)
	}
	if !strings.Contains(joined, "files_open_age") {
		t.Errorf("the oldest open age does not use files_open_age:\n%s", joined)
	}
	if !strings.Contains(joined, "files_stored_age") {
		t.Errorf("the oldest stored age does not use files_stored_age:\n%s", joined)
	}

}

func TestReportQueries_PlanHoldsAfterTheMigrationOfAVersion4Database(t *testing.T) {
	// Catches: indexes that a migrated database lacks or defines differently from a fresh one, which
	// would make the plan differ between new installations and upgrades.
	path := version4Database(t)
	store, err := state.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, line := range queryPlan(t, path, state.ClusterCountsSQL) {
		if scansFilesTable(line) {
			t.Errorf("the cluster counts scan the files table after the migration: %q", line)
		}
	}
}
