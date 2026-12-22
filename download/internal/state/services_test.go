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

// The service states are tested through RecordNodeServices and Report, the public interface of the
// service tables.

func withNodes(t *testing.T, s *state.Store, cluster string, names ...string) {
	t.Helper()
	nodes := make([]state.NodeInfo, len(names))
	for index, name := range names {
		nodes[index] = state.NodeInfo{Name: name, Usage: "Subscriber"}
	}
	if err := s.ReplaceNodes(ctx, cluster, nodes, t0); err != nil {
		t.Fatal(err)
	}
}

func record(t *testing.T, s *state.Store, cluster, node string, services []state.ServiceState, cause error, at time.Time) {
	t.Helper()
	if err := s.RecordNodeServices(ctx, cluster, node, services, cause, at); err != nil {
		t.Fatalf("RecordNodeServices: %v", err)
	}
}

func columnsOf(t *testing.T, path, table string) []string {
	t.Helper()
	rows, err := rawDB(t, path).Query(`SELECT name FROM pragma_table_info('` + table + `') ORDER BY cid`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	return names
}

func TestMigration3_NewDatabaseAndSchemaV1Database_HaveTheServiceTables(t *testing.T) {
	// Catches: a migration 3 that is missing, that creates different tables, or that does not run for
	// an older database (schema version 1 is the oldest one). Both tables must have the columns of
	// migration 3, because RecordNodeServices and Report depend on them.
	fresh, freshPath := newStore(t)
	_ = fresh
	v1Path := filepath.Join(t.TempDir(), "state.db")
	seed, err := sql.Open("sqlite", "file:"+filepath.ToSlash(v1Path))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seed.Exec(state.SchemaV1()); err != nil {
		t.Fatal(err)
	}
	if _, err := seed.Exec(`PRAGMA user_version = 1`); err != nil {
		t.Fatal(err)
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}
	old, err := state.Open(v1Path)
	if err != nil {
		t.Fatalf("Open on a schema version 1 database: %v", err)
	}
	t.Cleanup(func() { _ = old.Close() })
	for name, path := range map[string]string{"new": freshPath, "v1": v1Path} {
		if got := userVersion(t, path); got != state.SchemaVersion() {
			t.Errorf("%s: user_version = %d, want %d", name, got, state.SchemaVersion())
		}
		if got := columnsOf(t, path, "node_services"); !reflect.DeepEqual(got, []string{"cluster", "node", "service", "status"}) {
			t.Errorf("%s: node_services columns = %v", name, got)
		}
		if got := columnsOf(t, path, "node_service_checks"); !reflect.DeepEqual(got, []string{"cluster", "node", "error", "checked_at"}) {
			t.Errorf("%s: node_service_checks columns = %v", name, got)
		}
	}
}

func TestRecordNodeServices_NoCause_ReplacesTheRowsAndStoresTheTimeAndAnEmptyError(t *testing.T) {
	// Catches: new states that are added to the old ones (a service that is gone stays), states that
	// are not stored, a check time that is not the given time, and an error text that survives a
	// good check.
	store, _ := newStore(t)
	withNodes(t, store, "c1", "n1")
	record(t, store, "c1", "n1", []state.ServiceState{{Name: "Cisco CallManager", Status: 1}, {Name: "Cisco Tomcat", Status: 2}}, nil, t0)
	later := t0.Add(15 * time.Minute)
	record(t, store, "c1", "n1", []state.ServiceState{{Name: "Cisco CallManager", Status: 4}}, nil, later)
	got := nodeReport(t, store, "c1", "n1", later)
	want := []state.ServiceState{{Name: "Cisco CallManager", Status: 4}}
	if !reflect.DeepEqual(got.Services, want) || !got.ServicesCheckedAt.Equal(later) || got.ServicesError != "" {
		t.Fatalf("services %+v checked %v error %q; want %+v at %v and no error", got.Services, got.ServicesCheckedAt, got.ServicesError, want, later)
	}
}

func TestRecordNodeServices_WithCause_KeepsTheRowsAndStoresTheErrorAndTheTime(t *testing.T) {
	// Catches: a failed check that deletes the last known states (a non-zero Host code keeps the
	// old states), one that does not store the cause or the time, and a later good check that leaves
	// the error behind.
	store, _ := newStore(t)
	withNodes(t, store, "c1", "n1")
	states := []state.ServiceState{{Name: "Cisco CallManager", Status: 1}, {Name: "Cisco Tomcat", Status: 2}}
	record(t, store, "c1", "n1", states, nil, t0)
	failed := t0.Add(time.Minute)
	record(t, store, "c1", "n1", nil, errors.New("AST host return code 16"), failed)
	got := nodeReport(t, store, "c1", "n1", failed)
	if !reflect.DeepEqual(got.Services, states) || !got.ServicesCheckedAt.Equal(failed) || got.ServicesError != "AST host return code 16" {
		t.Fatalf("services %+v checked %v error %q; want the old states, %v and the cause", got.Services, got.ServicesCheckedAt, got.ServicesError, failed)
	}
	// A cause that comes with states must not replace the rows either.
	record(t, store, "c1", "n1", []state.ServiceState{{Name: "Cisco Tomcat", Status: 0}}, errors.New("again"), failed.Add(time.Minute))
	if got := nodeReport(t, store, "c1", "n1", failed); !reflect.DeepEqual(got.Services, states) || got.ServicesError != "again" {
		t.Fatalf("services %+v error %q after a second failure", got.Services, got.ServicesError)
	}
	recovered := failed.Add(time.Hour)
	record(t, store, "c1", "n1", []state.ServiceState{{Name: "Cisco Tomcat", Status: 1}}, nil, recovered)
	got = nodeReport(t, store, "c1", "n1", recovered)
	if !reflect.DeepEqual(got.Services, []state.ServiceState{{Name: "Cisco Tomcat", Status: 1}}) || got.ServicesError != "" || !got.ServicesCheckedAt.Equal(recovered) {
		t.Fatalf("after the recovery: services %+v error %q checked %v", got.Services, got.ServicesError, got.ServicesCheckedAt)
	}
}

func TestRecordNodeServices_FailureWithoutEarlierSuccess_StoresOnlyTheCheck(t *testing.T) {
	// Catches: a first check that fails and then leaves no trace, so that the status command cannot
	// show why a node has no states, and one that invents states.
	store, _ := newStore(t)
	withNodes(t, store, "c1", "n1")
	record(t, store, "c1", "n1", nil, errors.New("AST gave no entry for the node"), t0)
	got := nodeReport(t, store, "c1", "n1", t0)
	if len(got.Services) != 0 || got.ServicesError != "AST gave no entry for the node" || !got.ServicesCheckedAt.Equal(t0) {
		t.Fatalf("services %+v error %q checked %v", got.Services, got.ServicesError, got.ServicesCheckedAt)
	}
}

func TestRecordNodeServices_GoodCheckWithoutServices_EmptiesTheRowsButKeepsTheCheck(t *testing.T) {
	// Catches: a good check with no configured service that keeps the rows of an earlier check, or
	// that leaves no check time.
	store, _ := newStore(t)
	withNodes(t, store, "c1", "n1")
	record(t, store, "c1", "n1", []state.ServiceState{{Name: "Cisco Tomcat", Status: 1}}, nil, t0)
	later := t0.Add(time.Minute)
	record(t, store, "c1", "n1", nil, nil, later)
	got := nodeReport(t, store, "c1", "n1", later)
	if len(got.Services) != 0 || !got.ServicesCheckedAt.Equal(later) || got.ServicesError != "" {
		t.Fatalf("services %+v checked %v error %q", got.Services, got.ServicesCheckedAt, got.ServicesError)
	}
}

func TestReport_NodeNeverChecked_HasNoServicesNoTimeAndNoError(t *testing.T) {
	// Catches: a zero time that is shown as a real check, and an invented error.
	store, _ := newStore(t)
	withNodes(t, store, "c1", "n1")
	got := nodeReport(t, store, "c1", "n1", t0)
	if len(got.Services) != 0 || !got.ServicesCheckedAt.IsZero() || got.ServicesError != "" {
		t.Fatalf("services %+v checked %v error %q", got.Services, got.ServicesCheckedAt, got.ServicesError)
	}
}

func TestReport_Services_AreSortedByNameWithAllSixStatusValues(t *testing.T) {
	// Catches: services in insertion order, and a status that is changed on the way through the
	// database (0 to 5 are the raw AST values, and 0 is not NULL).
	store, _ := newStore(t)
	withNodes(t, store, "c1", "n1")
	record(t, store, "c1", "n1", []state.ServiceState{
		{Name: "Cisco Tomcat", Status: 5}, {Name: "Cisco CTIManager", Status: 0}, {Name: "Cisco Audit Logs", Status: 3},
		{Name: "Cisco CallManager", Status: 2}, {Name: "Svc four", Status: 4}, {Name: "Svc one", Status: 1},
	}, nil, t0)
	want := []state.ServiceState{
		{Name: "Cisco Audit Logs", Status: 3}, {Name: "Cisco CTIManager", Status: 0}, {Name: "Cisco CallManager", Status: 2},
		{Name: "Cisco Tomcat", Status: 5}, {Name: "Svc four", Status: 4}, {Name: "Svc one", Status: 1},
	}
	if got := nodeReport(t, store, "c1", "n1", t0).Services; !reflect.DeepEqual(got, want) {
		t.Fatalf("Services = %+v, want %+v", got, want)
	}
}

func TestRecordNodeServices_NodesAndClusters_AreKeptApart(t *testing.T) {
	// Catches: a delete that is not limited to one node or one cluster, and a check time or error
	// that is shared between nodes with the same name in two clusters.
	store, _ := newStore(t)
	withNodes(t, store, "c1", "n1", "n2")
	withNodes(t, store, "c2", "n1")
	record(t, store, "c1", "n1", []state.ServiceState{{Name: "Cisco Tomcat", Status: 1}}, nil, t0)
	record(t, store, "c1", "n2", []state.ServiceState{{Name: "Cisco Tomcat", Status: 2}}, errors.New("e2"), t0.Add(time.Minute))
	record(t, store, "c2", "n1", []state.ServiceState{{Name: "Cisco Tomcat", Status: 0}}, nil, t0.Add(2*time.Minute))
	// A second check of c1/n1 must not touch the other rows.
	record(t, store, "c1", "n1", []state.ServiceState{{Name: "Cisco Tomcat", Status: 4}}, nil, t0.Add(3*time.Minute))
	cases := []struct {
		cluster, node string
		want          state.ServiceState
		checked       time.Time
		message       string
	}{
		{"c1", "n1", state.ServiceState{Name: "Cisco Tomcat", Status: 4}, t0.Add(3 * time.Minute), ""},
		// The cause keeps the rows, and n2 had none, so it has no states and the error of its own.
		{"c1", "n2", state.ServiceState{}, t0.Add(time.Minute), "e2"},
		{"c2", "n1", state.ServiceState{Name: "Cisco Tomcat", Status: 0}, t0.Add(2 * time.Minute), ""},
	}
	for _, c := range cases {
		got := nodeReport(t, store, c.cluster, c.node, t0)
		var want []state.ServiceState
		if c.want.Name != "" {
			want = []state.ServiceState{c.want}
		}
		if !reflect.DeepEqual(got.Services, want) || !got.ServicesCheckedAt.Equal(c.checked) || got.ServicesError != c.message {
			t.Errorf("%s/%s: services %+v checked %v error %q; want %+v at %v error %q",
				c.cluster, c.node, got.Services, got.ServicesCheckedAt, got.ServicesError, want, c.checked, c.message)
		}
	}
}

func TestRecordNodeServices_LongCause_IsCutAtFiveHundredBytes(t *testing.T) {
	// Catches: an error text that is stored without limit (it is shown by the status command).
	store, _ := newStore(t)
	withNodes(t, store, "c1", "n1")
	record(t, store, "c1", "n1", nil, errors.New(strings.Repeat("x", 600)), t0)
	if got := nodeReport(t, store, "c1", "n1", t0).ServicesError; got != strings.Repeat("x", 500) {
		t.Fatalf("ServicesError has %d bytes, want 500", len(got))
	}
}

func TestRecordNodeServices_DatabaseError_ChangesNothing(t *testing.T) {
	// Catches: a replacement that is not one transaction. The second list holds the same service
	// twice, which the primary key refuses after the old rows are deleted and the first new row is
	// inserted. Nothing may change, not the states, not the check time and not the error.
	store, _ := newStore(t)
	withNodes(t, store, "c1", "n1")
	good := []state.ServiceState{{Name: "Cisco CallManager", Status: 1}, {Name: "Cisco Tomcat", Status: 1}}
	record(t, store, "c1", "n1", good, nil, t0)
	bad := []state.ServiceState{{Name: "Cisco Tomcat", Status: 2}, {Name: "Cisco Tomcat", Status: 3}}
	if err := store.RecordNodeServices(ctx, "c1", "n1", bad, nil, t0.Add(time.Hour)); err == nil {
		t.Fatal("RecordNodeServices accepted a service twice")
	}
	got := nodeReport(t, store, "c1", "n1", t0)
	if !reflect.DeepEqual(got.Services, good) || !got.ServicesCheckedAt.Equal(t0) || got.ServicesError != "" {
		t.Fatalf("after the failed call: services %+v checked %v error %q; want the old values", got.Services, got.ServicesCheckedAt, got.ServicesError)
	}
}

func TestReport_ServicesOfANodeThatIsNotInTheNodeList_AreNotShownOnAnotherNode(t *testing.T) {
	// Catches: a join that attaches the states of a node to the wrong report row.
	store, _ := newStore(t)
	withNodes(t, store, "c1", "n1")
	record(t, store, "c1", "ghost", []state.ServiceState{{Name: "Cisco Tomcat", Status: 1}}, nil, t0)
	got := nodeReport(t, store, "c1", "n1", t0)
	if len(got.Services) != 0 || !got.ServicesCheckedAt.IsZero() {
		t.Fatalf("n1 shows %+v checked %v, which belong to another node", got.Services, got.ServicesCheckedAt)
	}
}

// serviceRowKeys returns "cluster/node" for every row of a table, sorted, one entry per row.
func serviceRowKeys(t *testing.T, path, table string) []string {
	t.Helper()
	rows, err := rawDB(t, path).Query(`SELECT cluster || '/' || node FROM ` + table + ` ORDER BY 1, rowid`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	return keys
}

// recordBoth gives a node a state row and a check row, in both tables.
func recordBoth(t *testing.T, s *state.Store, cluster, node string) {
	t.Helper()
	record(t, s, cluster, node, []state.ServiceState{{Name: "Cisco Tomcat", Status: 2}}, nil, t0)
}

func TestReplaceNodes_NodeLeavesTheCluster_DeletesItsRowsInBothServiceTables(t *testing.T) {
	// Catches: rows of a node that left the cluster that stay for ever, one of the two tables
	// forgotten, and a delete that takes the remaining node with it.
	store, path := newStore(t)
	withNodes(t, store, "c1", "n1", "n2")
	recordBoth(t, store, "c1", "n1")
	recordBoth(t, store, "c1", "n2")
	withNodes(t, store, "c1", "n1")
	for _, table := range []string{"node_services", "node_service_checks"} {
		if got, want := serviceRowKeys(t, path, table), []string{"c1/n1"}; !reflect.DeepEqual(got, want) {
			t.Errorf("%s holds %v after n2 left, want %v", table, got, want)
		}
	}
}

func TestReplaceNodes_NodeStays_KeepsItsServiceStatesAndChecks(t *testing.T) {
	// Catches: a refresh that wipes the last known states of nodes that stay in the list (they
	// stay visible while AST has no data), with the error and the check time of the node.
	store, _ := newStore(t)
	withNodes(t, store, "c1", "n1", "n2")
	states := []state.ServiceState{{Name: "Cisco Tomcat", Status: 2}}
	record(t, store, "c1", "n1", states, nil, t0)
	record(t, store, "c1", "n1", nil, errors.New("old problem"), t0)
	withNodes(t, store, "c1", "n2", "n1", "n3")
	got := nodeReport(t, store, "c1", "n1", t0)
	if got.ServicesError != "old problem" || !got.ServicesCheckedAt.Equal(t0) || !reflect.DeepEqual(got.Services, states) {
		t.Fatalf("n1: services %+v error %q checked %v; want %+v, the old problem, %v", got.Services, got.ServicesError, got.ServicesCheckedAt, states, t0)
	}
}

func TestReplaceNodes_NodeLeavesAndComesBack_StartsWithoutOldServiceStates(t *testing.T) {
	// Catches: states of a node that were not deleted when it left, so that a returning node shows
	// states from before its absence.
	store, _ := newStore(t)
	withNodes(t, store, "c1", "n1", "n2")
	recordBoth(t, store, "c1", "n2")
	withNodes(t, store, "c1", "n1")
	withNodes(t, store, "c1", "n1", "n2")
	got := nodeReport(t, store, "c1", "n2", t0)
	if len(got.Services) != 0 || !got.ServicesCheckedAt.IsZero() || got.ServicesError != "" {
		t.Fatalf("n2 came back with services %+v checked %v error %q, want nothing", got.Services, got.ServicesCheckedAt, got.ServicesError)
	}
}

func TestReplaceNodes_OtherClusters_KeepTheirRowsEvenForTheSameNodeName(t *testing.T) {
	// Catches: a delete without the cluster filter, which removes n2 of every cluster, and one
	// whose filter on the cluster is only in the outer statement (n2 exists in c2 but not in
	// the new list of c1).
	store, path := newStore(t)
	withNodes(t, store, "c1", "n1", "n2")
	withNodes(t, store, "c2", "n2", "n3")
	recordBoth(t, store, "c1", "n2")
	recordBoth(t, store, "c2", "n2")
	recordBoth(t, store, "c2", "n3")
	withNodes(t, store, "c1", "n1")
	for _, table := range []string{"node_services", "node_service_checks"} {
		if got, want := serviceRowKeys(t, path, table), []string{"c2/n2", "c2/n3"}; !reflect.DeepEqual(got, want) {
			t.Errorf("%s holds %v, want only the rows of c2 %v", table, got, want)
		}
	}
}

func TestReplaceNodes_ClusterWithServiceRowsOfAnotherClusterNode_KeepsTheRowOfItsOwnNodeOnly(t *testing.T) {
	// Catches: a NOT IN against the node names of all clusters. n2 is a node of c2 only, so a row
	// of c1/n2 must go although the name n2 appears in the nodes table.
	store, path := newStore(t)
	withNodes(t, store, "c1", "n1")
	withNodes(t, store, "c2", "n2")
	recordBoth(t, store, "c1", "n2") // a ghost row of c1, as left behind by an earlier list
	withNodes(t, store, "c1", "n1")
	for _, table := range []string{"node_services", "node_service_checks"} {
		if got := serviceRowKeys(t, path, table); len(got) != 0 {
			t.Errorf("%s still holds %v", table, got)
		}
	}
}

func TestReplaceNodes_EmptyList_DeletesAllServiceRowsOfTheClusterOnly(t *testing.T) {
	// Catches: a NOT IN over an empty list that deletes nothing (SQL NULL logic gone wrong) and one
	// that deletes the other cluster as well.
	store, path := newStore(t)
	withNodes(t, store, "c1", "n1", "n2")
	withNodes(t, store, "c2", "n1")
	recordBoth(t, store, "c1", "n1")
	recordBoth(t, store, "c1", "n2")
	recordBoth(t, store, "c2", "n1")
	withNodes(t, store, "c1")
	for _, table := range []string{"node_services", "node_service_checks"} {
		if got, want := serviceRowKeys(t, path, table), []string{"c2/n1"}; !reflect.DeepEqual(got, want) {
			t.Errorf("%s holds %v, want %v", table, got, want)
		}
	}
}

func TestReplaceNodes_DeleteFails_ChangesNothingAtAll(t *testing.T) {
	// Catches: a delete that runs outside the transaction of the replacement: the new node
	// list would stay although the cleanup failed. A trigger makes the delete on the check table fail,
	// after the new list was inserted and the states of n2 were deleted.
	store, path := newStore(t)
	withNodes(t, store, "c1", "n1", "n2")
	recordBoth(t, store, "c1", "n1")
	recordBoth(t, store, "c1", "n2")
	writer, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path))
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err := writer.Exec(`CREATE TRIGGER refuse_delete BEFORE DELETE ON node_service_checks
		BEGIN SELECT RAISE(ABORT, 'refused by the test'); END`); err != nil {
		t.Fatal(err)
	}
	err = store.ReplaceNodes(ctx, "c1", []state.NodeInfo{{Name: "n1", Usage: "Subscriber"}, {Name: "n9", Usage: "Subscriber"}}, t0.Add(time.Hour))
	if err == nil {
		t.Fatal("ReplaceNodes ignored the failing delete")
	}
	var nodes []string
	rows, err := rawDB(t, path).Query(`SELECT node FROM nodes WHERE cluster = 'c1' ORDER BY node`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, name)
	}
	if want := []string{"n1", "n2"}; !reflect.DeepEqual(nodes, want) {
		t.Errorf("nodes = %v after the failed replacement, want the old list %v", nodes, want)
	}
	for _, table := range []string{"node_services", "node_service_checks"} {
		if got, want := serviceRowKeys(t, path, table), []string{"c1/n1", "c1/n2"}; !reflect.DeepEqual(got, want) {
			t.Errorf("%s holds %v after the failed replacement, want %v", table, got, want)
		}
	}
}
