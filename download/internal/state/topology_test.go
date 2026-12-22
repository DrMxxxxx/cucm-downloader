package state_test

import (
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

func nodeReport(t *testing.T, s *state.Store, clusterName, node string, now time.Time) state.NodeReport {
	t.Helper()
	for _, n := range report(t, s, now).Nodes {
		if n.Cluster == clusterName && n.Node == node {
			return n
		}
	}
	t.Fatalf("node %s/%s is not in the report", clusterName, node)
	return state.NodeReport{}
}

func withNode(t *testing.T, s *state.Store) {
	t.Helper()
	nodes := []state.NodeInfo{{Name: "n1", Usage: "Publisher"}}
	if err := s.ReplaceNodes(ctx, "c1", nodes, t0); err != nil {
		t.Fatal(err)
	}
}

func counters(n state.NodeReport) [5]state.Counter {
	return [5]state.Counter{n.Stored, n.Failed, n.Lost, n.Ingested, n.Evicted}
}

func userVersion(t *testing.T, path string) int {
	t.Helper()
	var version int
	if err := rawDB(t, path).QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	return version
}

func TestMigration_SchemaV1Database_KeepsEveryRowAndGainsTheLogPathSchema(t *testing.T) {
	// Catches: a migration that drops or rewrites schema version 1 rows, loses the volume identity, leaves
	// the schema version at 1 (so it would run again), or does not create the new tables.
	path := filepath.Join(t.TempDir(), "state.db")
	seed, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seed.Exec(state.SchemaV1()); err != nil {
		t.Fatal(err)
	}
	statements := []string{
		`PRAGMA user_version = 1`,
		`UPDATE service_status SET volume_id = 'vol-v1', heartbeat_at = 1000`,
		`INSERT INTO files (cluster, node, remote_path, remote_modified, remote_size, service, name, priority,
			status, first_seen_at, next_attempt_at, rel_path, sha256, stored_size, stored_at)
		 VALUES ('c1', 'n1', '/a', 'm', 100, 'SDL', 'a.gz', 1, 'stored', 1, 1, 'logs/a', 'h', 100, 2)`,
		`INSERT INTO files (cluster, node, remote_path, remote_modified, remote_size, service, name, priority,
			status, first_seen_at, next_attempt_at)
		 VALUES ('c1', 'n1', '/b', 'm', 5, 'SDL', 'b.gz', 1, 'pending', 1, 1)`,
		`INSERT INTO files (cluster, node, remote_path, remote_modified, remote_size, service, name, priority,
			status, first_seen_at, next_attempt_at, lost_reason, lost_at)
		 VALUES ('c1', 'n1', '/c', 'm', 5, 'SDL', 'c.gz', 1, 'lost', 1, 1, 'file_gone', 3)`,
	}
	for _, statement := range statements {
		if _, err := seed.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}

	store, err := state.Open(path)
	if err != nil {
		t.Fatalf("Open on a schema version 1 database: %v", err)
	}
	defer store.Close()
	if got := userVersion(t, path); got != state.SchemaVersion() {
		t.Fatalf("user_version = %d, want %d", got, state.SchemaVersion())
	}
	c := cluster(t, store, "c1")
	if c.Stored != 1 || c.Pending != 1 || c.Lost != 1 || c.StoredBytes != 100 {
		t.Fatalf("cluster report after the migration = %+v", c)
	}
	if id, err := store.VolumeID(ctx); err != nil || id != "vol-v1" {
		t.Fatalf("VolumeID = %q, %v; want vol-v1", id, err)
	}
	if beat, err := store.LastHeartbeat(ctx); err != nil || !beat.Equal(time.UnixMilli(1000)) {
		t.Fatalf("LastHeartbeat = %v, %v", beat, err)
	}
	if reason := lostReason(t, path, "/c", "m"); reason != "file_gone" {
		t.Fatalf("lost_reason = %q", reason)
	}
	if err := store.ReplaceNodes(ctx, "c1", []state.NodeInfo{{Name: "n1", Usage: "Publisher"}}, t0); err != nil {
		t.Fatalf("the new tables are not usable: %v", err)
	}
}

func TestMigration_SchemaV1Rows_AreNotBackfilledButLaterChangesAreCounted(t *testing.T) {
	// Pins the behaviour that the design does not specify: counters start at the upgrade. A row
	// that was stored in schema version 1 is not in the stored counter, but its later move to ingested is
	// counted with its bytes. Catches: triggers that are missing after the migration.
	path := filepath.Join(t.TempDir(), "state.db")
	seed, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path))
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		state.SchemaV1(), `PRAGMA user_version = 1`,
		`INSERT INTO files (cluster, node, remote_path, remote_modified, remote_size, service, name, priority,
			status, first_seen_at, next_attempt_at, rel_path, sha256, stored_size, stored_at)
		 VALUES ('c1', 'n1', '/a', 'm', 100, 'SDL', 'a.gz', 1, 'stored', 1, 1, 'logs/a', 'h', 100, 2)`,
	} {
		if _, err := seed.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	_ = seed.Close()
	store, err := state.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	withNode(t, store)
	if got := nodeReport(t, store, "c1", "n1", t0); counters(got) != [5]state.Counter{} {
		t.Fatalf("counters right after the migration = %+v, want all zero", counters(got))
	}
	files, err := store.StoredPage(ctx, 0, 10)
	if err != nil || len(files) != 1 {
		t.Fatalf("StoredPage = %v, %v", files, err)
	}
	if err := store.MarkIngested(ctx, files[0].ID, t0); err != nil {
		t.Fatal(err)
	}
	got := nodeReport(t, store, "c1", "n1", t0)
	if got.Ingested != (state.Counter{Files: 1, Bytes: 100}) {
		t.Fatalf("Ingested = %+v, want 1 file and 100 bytes", got.Ingested)
	}
}

func TestMigration_RunsOnceAndReopenKeepsEverything(t *testing.T) {
	// Catches: a migration that runs again on every start (fails with "table exists") or resets
	// data when it does.
	store, path := newStore(t)
	withNode(t, store)
	if err := store.RecordDownload(ctx, "c1", "n1", 10, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := state.Open(path)
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	defer reopened.Close()
	got := nodeReport(t, reopened, "c1", "n1", t0)
	if got.Downloads != (state.Counter{Files: 1, Bytes: 10, Millis: 1000}) || got.Usage != "Publisher" {
		t.Fatalf("after reopen: %+v", got)
	}
	if v := userVersion(t, path); v != state.SchemaVersion() {
		t.Fatalf("user_version = %d, want %d", v, state.SchemaVersion())
	}
}

func TestOpenReadOnly_SchemaV1Database_IsRefusedAndNotMigrated(t *testing.T) {
	// Catches: a reader (status, health) that migrates, or that opens an old schema and fails
	// later with a confusing SQL error.
	path := filepath.Join(t.TempDir(), "state.db")
	seed, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seed.Exec(state.SchemaV1() + `; PRAGMA user_version = 1`); err != nil {
		t.Fatal(err)
	}
	_ = seed.Close()
	if store, err := state.OpenReadOnly(path); err == nil {
		_ = store.Close()
		t.Fatal("OpenReadOnly accepted a schema version 1 database")
	}
	if v := userVersion(t, path); v != 1 {
		t.Fatalf("the read-only open changed the schema version to %d", v)
	}
}

func TestCounters_EachStatusIsCountedOnceWithItsBytes(t *testing.T) {
	// Catches: a status that is not counted, counted twice, or counted with the wrong bytes, and
	// evicting that is counted as evicted too early. Worked by hand: A stored 100 and ingested; B
	// stored 50 and evicted; C lost; D failed twice and stored 10. Stored 3 files / 160 bytes,
	// ingested 1 / 100, evicted 1 / 50, lost 1 / 0 bytes, failed attempts 2.
	store, _ := newStore(t)
	withNode(t, store)
	a, b, c, d := keyOf("/a", "m", 1), keyOf("/b", "m", 1), keyOf("/c", "m", 1), keyOf("/d", "m", 1)
	mustStore(t, store, a, 100, t0)
	mustStore(t, store, b, 50, t0)
	mustDiscover(t, store, c, false, t0)
	mustDiscover(t, store, d, false, t0)
	for range 2 {
		if _, err := store.MarkFailed(ctx, d, errors.New("x"), t0); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.MarkStored(ctx, d, state.StoredInfo{RelPath: "logs/d", SHA256: "x", Size: 10}, t0); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkLost(ctx, c, "file_gone", t0); err != nil {
		t.Fatal(err)
	}
	stored, err := store.StoredPage(ctx, 0, 10)
	if err != nil || len(stored) != 3 {
		t.Fatalf("StoredPage = %v, %v", stored, err)
	}
	ids := map[string]int64{}
	for _, file := range stored {
		ids[file.Key.RemotePath] = file.ID
	}
	if err := store.MarkIngested(ctx, ids["/a"], t0); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkEvicting(ctx, ids["/b"], state.EvictMaxAge); err != nil {
		t.Fatal(err)
	}
	if mid := nodeReport(t, store, "c1", "n1", t0); mid.Evicted.Files != 0 {
		t.Fatalf("evicting counted as evicted: %+v", mid.Evicted)
	}
	if err := store.MarkEvicted(ctx, ids["/b"], t0); err != nil {
		t.Fatal(err)
	}
	// Refused transitions must not count.
	if err := store.MarkIngested(ctx, ids["/a"], t0); !errors.Is(err, state.ErrInvalidTransition) {
		t.Fatalf("second MarkIngested = %v", err)
	}
	got := nodeReport(t, store, "c1", "n1", t0)
	want := [5]state.Counter{
		{Files: 3, Bytes: 160}, {Files: 2}, {Files: 1}, {Files: 1, Bytes: 100}, {Files: 1, Bytes: 50},
	}
	if counters(got) != want {
		t.Fatalf("counters (stored, failed, lost, ingested, evicted) =\n%+v\nwant\n%+v", counters(got), want)
	}
}

func TestCounters_SupersededVersion_IsNotALossButItsLateStoreIsCounted(t *testing.T) {
	// Catches: a version that a newer listing replaced being counted as lost (it is not a loss),
	// and a late MarkStored of such a version that is not counted as stored.
	store, _ := newStore(t)
	withNode(t, store)
	old, newer := keyOf("/reused", "m1", 10), keyOf("/reused", "m2", 20)
	mustDiscover(t, store, old, false, t0)
	if result := mustDiscover(t, store, newer, false, t0); result.Superseded != 1 {
		t.Fatalf("Superseded = %d", result.Superseded)
	}
	if got := nodeReport(t, store, "c1", "n1", t0); got.Lost != (state.Counter{}) {
		t.Fatalf("a superseded version counts as lost: %+v", got.Lost)
	}
	if err := store.MarkStored(ctx, old, state.StoredInfo{RelPath: "logs/old", SHA256: "x", Size: 10}, t0); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkLost(ctx, newer, "file_gone", t0); err != nil {
		t.Fatal(err)
	}
	got := nodeReport(t, store, "c1", "n1", t0)
	if got.Stored != (state.Counter{Files: 1, Bytes: 10}) || got.Lost != (state.Counter{Files: 1}) {
		t.Fatalf("stored %+v lost %+v; want 1/10 and 1/0", got.Stored, got.Lost)
	}
}

func TestCounters_AttemptsExhausted_CountsTenFailedAttemptsAndOneLoss(t *testing.T) {
	// Catches: the last attempt that is not counted because it also changes the status, and a loss
	// that is not counted when the reason is attempts_exhausted.
	store, _ := newStore(t)
	withNode(t, store)
	key := keyOf("/poison", "m", 1)
	mustDiscover(t, store, key, false, t0)
	for range state.MaxAttempts {
		if _, err := store.MarkFailed(ctx, key, errors.New("x"), t0); err != nil {
			t.Fatal(err)
		}
	}
	got := nodeReport(t, store, "c1", "n1", t0)
	if got.Failed.Files != 10 || got.Lost.Files != 1 || got.Stored.Files != 0 {
		t.Fatalf("failed %d lost %d stored %d; want 10, 1, 0", got.Failed.Files, got.Lost.Files, got.Stored.Files)
	}
}

func TestCounters_SurvivePurgeOfRowsAndRestart(t *testing.T) {
	// Catches: counters derived from the files table, which a purge of old rows or a restart would
	// reset (counters are cumulative).
	store, path := newStore(t)
	withNode(t, store)
	key := keyOf("/a", "m", 1)
	mustStore(t, store, key, 100, t0)
	files, err := store.StoredPage(ctx, 0, 10)
	if err != nil || len(files) != 1 {
		t.Fatalf("StoredPage = %v, %v", files, err)
	}
	if err := store.MarkIngested(ctx, files[0].ID, t0); err != nil {
		t.Fatal(err)
	}
	purged, err := store.PurgeRows(ctx, t0.Add(time.Hour))
	if err != nil || purged != 1 {
		t.Fatalf("PurgeRows = %d, %v; want 1", purged, err)
	}
	if c := cluster(t, store, "c1"); c.Ingested != 0 || c.Stored != 0 {
		t.Fatalf("the rows are still there: %+v", c)
	}
	check := func(s *state.Store, when string) {
		t.Helper()
		got := nodeReport(t, s, "c1", "n1", t0)
		if got.Stored != (state.Counter{Files: 1, Bytes: 100}) || got.Ingested != (state.Counter{Files: 1, Bytes: 100}) {
			t.Fatalf("%s: stored %+v ingested %+v", when, got.Stored, got.Ingested)
		}
	}
	check(store, "after the purge")
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := state.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	check(reopened, "after the restart")
}

func TestCounters_AreKeptPerClusterAndNode(t *testing.T) {
	// Catches: counters that are shared between nodes with the same name in two clusters, or
	// between two nodes of one cluster.
	store, _ := newStore(t)
	for _, name := range []string{"c1", "c2"} {
		nodes := []state.NodeInfo{{Name: "n1", Usage: "Publisher"}, {Name: "n2", Usage: "Subscriber"}}
		if err := store.ReplaceNodes(ctx, name, nodes, t0); err != nil {
			t.Fatal(err)
		}
	}
	key := state.FileKey{Cluster: "c2", Node: "n2", RemotePath: "/a", RemoteModified: "m", RemoteSize: 1}
	if _, err := store.Discover(ctx, []state.DiscoveredFile{{Key: key, Service: "S", Name: "a.gz", Priority: 1}}, false, t0); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkStored(ctx, key, state.StoredInfo{RelPath: "logs/a", SHA256: "x", Size: 7}, t0); err != nil {
		t.Fatal(err)
	}
	for _, id := range [][2]string{{"c1", "n1"}, {"c1", "n2"}, {"c2", "n1"}} {
		if got := nodeReport(t, store, id[0], id[1], t0); counters(got) != [5]state.Counter{} {
			t.Fatalf("%s/%s has counters: %+v", id[0], id[1], counters(got))
		}
	}
	if got := nodeReport(t, store, "c2", "n2", t0); got.Stored != (state.Counter{Files: 1, Bytes: 7}) {
		t.Fatalf("c2/n2 Stored = %+v", got.Stored)
	}
}

func TestRecordDownload_AccumulatesFilesBytesAndMilliseconds(t *testing.T) {
	// Catches: a download counter that is overwritten instead of added, and a wrong unit.
	store, _ := newStore(t)
	withNode(t, store)
	for _, d := range []struct {
		size    int64
		elapsed time.Duration
	}{{100, 1500 * time.Millisecond}, {200, 500 * time.Millisecond}} {
		if err := store.RecordDownload(ctx, "c1", "n1", d.size, d.elapsed); err != nil {
			t.Fatal(err)
		}
	}
	if got := nodeReport(t, store, "c1", "n1", t0).Downloads; got != (state.Counter{Files: 2, Bytes: 300, Millis: 2000}) {
		t.Fatalf("Downloads = %+v, want 2 files, 300 bytes, 2000 ms", got)
	}
}

func TestReplaceNodes_ReplacesTheWholeListAndClearsATopologyFailure(t *testing.T) {
	// Catches: a node that stays after it left the cluster (its worker would run for ever), a list
	// that is not sorted for the readers, a failure text that survives a good refresh, a refresh
	// that touches another cluster, and a refresh time that is not stored.
	store, _ := newStore(t)
	first := []state.NodeInfo{{Name: "cucm2", Usage: "Subscriber"}, {Name: "cucm1", Usage: "Publisher"}, {Name: "cucm3", Usage: "Subscriber"}}
	if err := store.ReplaceNodes(ctx, "c1", first, t0); err != nil {
		t.Fatal(err)
	}
	if err := store.ReplaceNodes(ctx, "c2", []state.NodeInfo{{Name: "other", Usage: "Publisher"}}, t0); err != nil {
		t.Fatal(err)
	}
	got, err := store.Nodes(ctx, "c1")
	want := []state.NodeInfo{{Name: "cucm1", Usage: "Publisher"}, {Name: "cucm2", Usage: "Subscriber"}, {Name: "cucm3", Usage: "Subscriber"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("Nodes = %+v, %v; want %+v", got, err, want)
	}
	if err := store.RecordTopologyFailure(ctx, "c1", errors.New("publisher down")); err != nil {
		t.Fatal(err)
	}
	later := t0.Add(time.Hour)
	if err := store.ReplaceNodes(ctx, "c1", want[:2], later); err != nil {
		t.Fatal(err)
	}
	got, err = store.Nodes(ctx, "c1")
	if err != nil || !reflect.DeepEqual(got, want[:2]) {
		t.Fatalf("Nodes after the second refresh = %+v, %v", got, err)
	}
	other, err := store.Nodes(ctx, "c2")
	if err != nil || len(other) != 1 || other[0].Name != "other" {
		t.Fatalf("another cluster changed: %+v, %v", other, err)
	}
	for _, c := range report(t, store, later).Clusters {
		if c.Cluster == "c1" && (c.TopologyError != "" || !c.TopologyAt.Equal(later)) {
			t.Fatalf("topology after a good refresh: at %v error %q", c.TopologyAt, c.TopologyError)
		}
	}
	if err := store.ReplaceNodes(ctx, "c1", nil, later); err != nil {
		t.Fatal(err)
	}
	if got, _ := store.Nodes(ctx, "c1"); len(got) != 0 {
		t.Fatalf("an empty list must empty the cluster: %+v", got)
	}
}

func TestRecordTopologyFailure_KeepsNodesAndTheLastGoodTimeAndCutsTheText(t *testing.T) {
	// Catches: a failed refresh that wipes the stored nodes (work goes on with the stored list), a
	// lost last-good time, and an error text that is stored without limit. The cluster has no file
	// rows, so the report must still contain it.
	store, _ := newStore(t)
	if err := store.ReplaceNodes(ctx, "c1", []state.NodeInfo{{Name: "cucm1", Usage: "Publisher"}}, t0); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordTopologyFailure(ctx, "c1", errors.New(strings.Repeat("x", 600))); err != nil {
		t.Fatal(err)
	}
	if got, err := store.Nodes(ctx, "c1"); err != nil || len(got) != 1 {
		t.Fatalf("Nodes = %+v, %v", got, err)
	}
	c := cluster(t, store, "c1")
	if c.TopologyError != strings.Repeat("x", 500) || !c.TopologyAt.Equal(t0) {
		t.Fatalf("TopologyError has %d bytes, at %v", len(c.TopologyError), c.TopologyAt)
	}
}

func TestRecordTopologyFailure_ClusterWithoutAnyRefresh_HasNoTime(t *testing.T) {
	// Catches: a zero time that is stored as 1970 and shown as the last refresh.
	store, _ := newStore(t)
	if err := store.RecordTopologyFailure(ctx, "c9", errors.New("down")); err != nil {
		t.Fatal(err)
	}
	if c := cluster(t, store, "c9"); !c.TopologyAt.IsZero() || c.TopologyError != "down" {
		t.Fatalf("cluster = %+v", c)
	}
}

func TestClusterPause_SetReadAndClear(t *testing.T) {
	// Catches: a pause that is not persisted (a restart would repeat a rejected login), one that
	// cannot be cleared, and a reason that stays after the clear.
	store, _ := newStore(t)
	if until, err := store.ClusterPause(ctx, "c1"); err != nil || !until.IsZero() {
		t.Fatalf("ClusterPause on an unknown cluster = %v, %v", until, err)
	}
	until := t0.Add(15 * time.Minute)
	if err := store.SetClusterPause(ctx, "c1", until, "access rejected"); err != nil {
		t.Fatal(err)
	}
	got, err := store.ClusterPause(ctx, "c1")
	if err != nil || !got.Equal(until) {
		t.Fatalf("ClusterPause = %v, %v; want %v", got, err, until)
	}
	if c := cluster(t, store, "c1"); !c.PausedUntil.Equal(until) || c.PauseReason != "access rejected" {
		t.Fatalf("report: until %v reason %q", c.PausedUntil, c.PauseReason)
	}
	if err := store.SetClusterPause(ctx, "c1", time.Time{}, ""); err != nil {
		t.Fatal(err)
	}
	if got, _ := store.ClusterPause(ctx, "c1"); !got.IsZero() {
		t.Fatalf("pause not cleared: %v", got)
	}
	if c := cluster(t, store, "c1"); !c.PausedUntil.IsZero() || c.PauseReason != "" {
		t.Fatalf("report after the clear: %+v", c)
	}
}

func TestListing_RoundTripKeepsTheFullListingTimeWhenNoneIsGiven(t *testing.T) {
	// Catches: a regular listing that erases the time of the last full one (the reconcile would
	// run every minute), a full one that is not stored, and listings of two services that share
	// one row.
	store, _ := newStore(t)
	if got, err := store.ListingState(ctx, "c1", "n1", "S"); err != nil || got != (state.Listing{}) {
		t.Fatalf("ListingState before any listing = %+v, %v", got, err)
	}
	full := state.Listing{WindowEnd: t0, ListedAt: t0, FullAt: t0}
	if err := store.RecordListing(ctx, "c1", "n1", "S", full); err != nil {
		t.Fatal(err)
	}
	partial := state.Listing{WindowEnd: t0.Add(time.Minute), ListedAt: t0.Add(time.Minute)}
	if err := store.RecordListing(ctx, "c1", "n1", "S", partial); err != nil {
		t.Fatal(err)
	}
	got, err := store.ListingState(ctx, "c1", "n1", "S")
	want := state.Listing{WindowEnd: t0.Add(time.Minute), ListedAt: t0.Add(time.Minute), FullAt: t0}
	if err != nil || got != want {
		t.Fatalf("ListingState = %+v, %v; want %+v", got, err, want)
	}
	newFull := state.Listing{WindowEnd: t0.Add(time.Hour), ListedAt: t0.Add(time.Hour), FullAt: t0.Add(time.Hour)}
	if err := store.RecordListing(ctx, "c1", "n1", "S", newFull); err != nil {
		t.Fatal(err)
	}
	if got, _ := store.ListingState(ctx, "c1", "n1", "S"); got != newFull {
		t.Fatalf("ListingState after a new full listing = %+v", got)
	}
	if got, _ := store.ListingState(ctx, "c1", "n1", "T"); got != (state.Listing{}) {
		t.Fatalf("another service shares the row: %+v", got)
	}
}

func TestSDLState_RoundTripAndOverwrite(t *testing.T) {
	// Catches: opaque gap bytes that are altered (zero bytes, non-UTF-8), a horizon with the wrong
	// unit, counts that are not stored, and an overwrite that adds a second row.
	store, _ := newStore(t)
	if got, err := store.LoadSDL(ctx, "c1", "n1"); err != nil || !reflect.DeepEqual(got, state.SDLState{}) {
		t.Fatalf("LoadSDL before any save = %+v, %v", got, err)
	}
	first := state.SDLState{Gaps: []byte{0, 1, 0xff, '{', '}'}, Suspected: 3, Confirmed: 2, Horizon: 41*time.Minute + 40*time.Second}
	if err := store.SaveSDL(ctx, "c1", "n1", first); err != nil {
		t.Fatal(err)
	}
	if got, err := store.LoadSDL(ctx, "c1", "n1"); err != nil || !reflect.DeepEqual(got, first) {
		t.Fatalf("LoadSDL = %+v, %v; want %+v", got, err, first)
	}
	second := state.SDLState{Gaps: []byte("{}"), Horizon: 0}
	if err := store.SaveSDL(ctx, "c1", "n1", second); err != nil {
		t.Fatal(err)
	}
	if got, _ := store.LoadSDL(ctx, "c1", "n1"); !reflect.DeepEqual(got, second) {
		t.Fatalf("LoadSDL after overwrite = %+v", got)
	}
	if got, _ := store.LoadSDL(ctx, "c1", "n2"); !reflect.DeepEqual(got, state.SDLState{}) {
		t.Fatalf("another node shares the row: %+v", got)
	}
}

func TestNodeReport_QueueSDLAgeGapsAndStatus_FromTheirSources(t *testing.T) {
	// Catches: a queue that counts stored or lost rows, an SDL age taken from a non-SDL or a stored
	// file or from the newest instead of the oldest queued one, a case-sensitive SDL match, a
	// negative age, a lost listing time (the latest of several services must win), and gap counts,
	// horizon, reachability or error text that are not passed on.
	store, _ := newStore(t)
	withNode(t, store)
	add := func(path, name string, at time.Time) state.FileKey {
		key := keyOf(path, "m", 1)
		file := state.DiscoveredFile{Key: key, Service: "S", Name: name, Priority: 1}
		if _, err := store.Discover(ctx, []state.DiscoveredFile{file}, false, at); err != nil {
			t.Fatal(err)
		}
		return key
	}
	add("/old-plain", "trace_1.gz", t0.Add(-time.Hour))                           // oldest, but not SDL
	storedSDL := add("/stored-sdl", "SDL001_1_1.txt.gz", t0.Add(-50*time.Minute)) // stored, not queued
	add("/sdl-new", "SDL001_1_3.txt.gz", t0.Add(-2*time.Minute))
	add("/sdl-lower", "sdl001_1_2.txt.gz", t0.Add(-7*time.Minute)) // oldest queued SDL, lower case
	add("/future", "SDL001_1_9.txt.gz", t0.Add(time.Hour))
	failedKey := add("/failed", "SDL001_1_4.txt.gz", t0.Add(-3*time.Minute))
	lostKey := add("/lost-sdl", "SDL001_1_5.txt.gz", t0.Add(-40*time.Minute))
	if err := store.MarkStored(ctx, storedSDL, state.StoredInfo{RelPath: "logs/x", SHA256: "x", Size: 1}, t0); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkLost(ctx, lostKey, "file_gone", t0); err != nil {
		t.Fatal(err)
	}
	if _, err := store.MarkFailed(ctx, failedKey, errors.New("x"), t0); err != nil {
		t.Fatal(err)
	}
	for service, at := range map[string]time.Time{"A": t0.Add(-10 * time.Minute), "B": t0.Add(-2 * time.Minute), "C": t0.Add(-30 * time.Minute)} {
		if err := store.RecordListing(ctx, "c1", "n1", service, state.Listing{WindowEnd: at, ListedAt: at}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.SaveSDL(ctx, "c1", "n1", state.SDLState{Gaps: []byte("{}"), Suspected: 4, Confirmed: 1, Horizon: 9 * time.Minute}); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordNodeStatus(ctx, "c1", "n1", false, errors.New("connection refused"), t0); err != nil {
		t.Fatal(err)
	}
	got := nodeReport(t, store, "c1", "n1", t0)
	// Queue: old-plain, sdl-new, sdl-lower, future, failed (pending or failed) = 5.
	want := state.NodeReport{
		Cluster: "c1", Node: "n1", Usage: "Publisher", Reachable: false, Error: "connection refused",
		LastListingAt: t0.Add(-2 * time.Minute), Queue: 5, OldestSDLQueueAge: 7 * time.Minute,
		GapsSuspected: 4, GapsConfirmed: 1, SDLHorizon: 9 * time.Minute,
		Stored: state.Counter{Files: 1, Bytes: 1}, Failed: state.Counter{Files: 1}, Lost: state.Counter{Files: 1},
	}
	if !got.LastListingAt.Equal(want.LastListingAt) {
		t.Fatalf("LastListingAt = %v, want %v", got.LastListingAt, want.LastListingAt)
	}
	got.LastListingAt, want.LastListingAt = time.Time{}, time.Time{}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("NodeReport =\n%+v\nwant\n%+v", got, want)
	}
	if err := store.RecordNodeStatus(ctx, "c1", "n1", true, nil, t0); err != nil {
		t.Fatal(err)
	}
	if again := nodeReport(t, store, "c1", "n1", t0); !again.Reachable || again.Error != "" {
		t.Fatalf("after recovery: reachable %v error %q", again.Reachable, again.Error)
	}
}

func TestNodeReport_NoSDLWaiting_HasZeroAge(t *testing.T) {
	// Catches: an age computed from a null (the epoch), which would raise the SDL alarm for a node
	// that has nothing queued.
	store, _ := newStore(t)
	withNode(t, store)
	got := nodeReport(t, store, "c1", "n1", t0)
	if got.OldestSDLQueueAge != 0 || got.Queue != 0 || !got.LastListingAt.IsZero() || got.Reachable {
		t.Fatalf("empty node = %+v", got)
	}
}

func TestReport_NodesWithoutRowsInNodesTable_AreNotListed(t *testing.T) {
	// Catches: counters of a node that left the cluster being shown as a live node.
	store, _ := newStore(t)
	if err := store.RecordDownload(ctx, "c1", "gone", 1, time.Second); err != nil {
		t.Fatal(err)
	}
	if nodes := report(t, store, t0).Nodes; len(nodes) != 0 {
		t.Fatalf("Nodes = %+v, want none", nodes)
	}
}
