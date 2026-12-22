package state_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	callManager = "Cisco CallManager"
	ctiManager  = "Cisco CTIManager"
	tomcat      = "Cisco Tomcat"
)

// seenRow records one file version as first seen at the given time and returns its key.
func seenRow(t *testing.T, s *state.Store, cluster, node, service, name string, at time.Time) state.FileKey {
	t.Helper()
	key := state.FileKey{Cluster: cluster, Node: node, RemotePath: "/trace/" + name, RemoteModified: "m-" + name, RemoteSize: 10}
	file := state.DiscoveredFile{Key: key, Service: service, Name: name, Priority: 1}
	if _, err := s.Discover(ctx, []state.DiscoveredFile{file}, false, at); err != nil {
		t.Fatalf("Discover %s: %v", name, err)
	}
	return key
}

func namesOf(rows []state.FileRecord) []string {
	names := make([]string, 0, len(rows))
	for _, row := range rows {
		names = append(names, row.Name)
	}
	return names
}

func firstSeen(t *testing.T, s *state.Store, cluster, node string, services []string, from, to time.Time) []state.FileRecord {
	t.Helper()
	rows, err := s.FilesFirstSeen(ctx, cluster, node, services, from, to)
	if err != nil {
		t.Fatalf("FilesFirstSeen: %v", err)
	}
	return rows
}

func TestFilesFirstSeen_Range_IsInclusiveOnBothEndsToTheMillisecond(t *testing.T) {
	// Catches: an exclusive bound on either end (">" or "<"), an off-by-one millisecond, and a
	// comparison with the wrong column. The range is t0 to t0+1 minute. The rows are first seen at
	// t0-1ms, t0, t0+1min and t0+1min+1ms; the two in the middle are in.
	s, _ := newStore(t)
	seenRow(t, s, "c1", "n1", callManager, "before", t0.Add(-time.Millisecond))
	seenRow(t, s, "c1", "n1", callManager, "start", t0)
	seenRow(t, s, "c1", "n1", callManager, "end", t0.Add(time.Minute))
	seenRow(t, s, "c1", "n1", callManager, "after", t0.Add(time.Minute+time.Millisecond))
	got := firstSeen(t, s, "c1", "", []string{callManager}, t0, t0.Add(time.Minute))
	if want := []string{"start", "end"}; !reflect.DeepEqual(namesOf(got), want) {
		t.Fatalf("names = %v, want %v", namesOf(got), want)
	}
}

func TestFilesFirstSeen_ClusterNodeAndServices_AreFilters(t *testing.T) {
	// Catches: a missing cluster filter (another cluster's files in a capture), a node filter that
	// is ignored or that drops everything when empty, a service list that is ignored or matched with
	// LIKE, and a service not in the list that is returned.
	s, _ := newStore(t)
	seenRow(t, s, "c1", "n1", callManager, "c1-n1-cm", t0)
	seenRow(t, s, "c1", "n2", callManager, "c1-n2-cm", t0.Add(time.Second))
	seenRow(t, s, "c1", "n1", ctiManager, "c1-n1-cti", t0.Add(2*time.Second))
	seenRow(t, s, "c1", "n1", tomcat, "c1-n1-tomcat", t0.Add(3*time.Second))
	seenRow(t, s, "c2", "n1", callManager, "c2-n1-cm", t0.Add(4*time.Second))
	to := t0.Add(time.Hour)
	// The order is node, then time: n1 rows by time, then n2.
	cases := []struct {
		name     string
		cluster  string
		node     string
		services []string
		want     []string
	}{
		{"all-nodes", "c1", "", []string{callManager, ctiManager}, []string{"c1-n1-cm", "c1-n1-cti", "c1-n2-cm"}},
		{"one-node", "c1", "n1", []string{callManager, ctiManager}, []string{"c1-n1-cm", "c1-n1-cti"}},
		{"other-node", "c1", "n2", []string{callManager, ctiManager}, []string{"c1-n2-cm"}},
		{"one-service", "c1", "", []string{ctiManager}, []string{"c1-n1-cti"}},
		{"other-cluster", "c2", "", []string{callManager, ctiManager}, []string{"c2-n1-cm"}},
		{"unknown-node", "c1", "n9", []string{callManager}, []string{}},
		{"unknown-cluster", "c9", "", []string{callManager}, []string{}},
		{"prefix-of-a-service-is-no-match", "c1", "", []string{"Cisco Call"}, []string{}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := namesOf(firstSeen(t, s, c.cluster, c.node, c.services, t0, to))
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("names = %v, want %v", got, c.want)
			}
		})
	}
}

func TestFilesFirstSeen_NoServices_ReturnsNothing(t *testing.T) {
	// Catches: an empty service list that builds invalid SQL ("IN ()") or returns every service.
	s, _ := newStore(t)
	seenRow(t, s, "c1", "n1", callManager, "a", t0)
	for _, services := range [][]string{nil, {}} {
		rows, err := s.FilesFirstSeen(ctx, "c1", "", services, t0, t0.Add(time.Hour))
		if err != nil || len(rows) != 0 {
			t.Fatalf("services %v: rows = %v, err = %v, want nothing and no error", services, rows, err)
		}
	}
}

func TestFilesFirstSeen_Order_IsNodeThenFirstSeenThenID(t *testing.T) {
	// Catches: an order by insertion or by name. Inserted in this order (IDs 1 to 4): n2 at t0,
	// n1 at t0+1s, n1 at t0, n1 at t0+1s again. Expected by hand: node n1 first; within n1 by time,
	// and the two rows of t0+1s by ID, so "c" (3) at t0, then "b" (2), "d" (4); then n2 "a" (1).
	s, _ := newStore(t)
	seenRow(t, s, "c1", "n2", callManager, "a", t0)
	seenRow(t, s, "c1", "n1", callManager, "b", t0.Add(time.Second))
	seenRow(t, s, "c1", "n1", callManager, "c", t0)
	seenRow(t, s, "c1", "n1", callManager, "d", t0.Add(time.Second))
	rows := firstSeen(t, s, "c1", "", []string{callManager}, t0, t0.Add(time.Hour))
	if want := []string{"c", "b", "d", "a"}; !reflect.DeepEqual(namesOf(rows), want) {
		t.Fatalf("names = %v, want %v", namesOf(rows), want)
	}
	if ids := []int64{rows[0].ID, rows[1].ID, rows[2].ID, rows[3].ID}; !reflect.DeepEqual(ids, []int64{3, 2, 4, 1}) {
		t.Fatalf("IDs = %v, want [3 2 4 1]", ids)
	}
}

func TestFilesFirstSeen_Rows_CarryEveryFieldAndAnyStatus(t *testing.T) {
	// Catches: a column that is not read or mixed up (key parts, service, name, status, stored path
	// and size), a NULL path that fails the scan or is not "" for a pending row, rows of some
	// status that are dropped (the capture needs lost rows to report them), and a first-seen time
	// that is not UTC milliseconds.
	s, _ := newStore(t)
	stored := state.FileKey{Cluster: "c1", Node: "n1", RemotePath: "/trace/stored.gz", RemoteModified: "m-stored", RemoteSize: 123}
	file := state.DiscoveredFile{Key: stored, Service: callManager, Name: "stored.gz", Priority: 1}
	if _, err := s.Discover(ctx, []state.DiscoveredFile{file}, false, t0); err != nil {
		t.Fatal(err)
	}
	info := state.StoredInfo{RelPath: "logs/c1/n1/CiscoCallManager/2026-11-06/stored~h.txt", SHA256: "abc", Size: 456}
	if err := s.MarkStored(ctx, stored, info, t0.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	pending := seenRow(t, s, "c1", "n1", callManager, "pending.gz", t0.Add(time.Second))
	lost := seenRow(t, s, "c1", "n1", callManager, "lost.gz", t0.Add(2*time.Second))
	if err := s.MarkLost(ctx, lost, "gone", t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}

	got := firstSeen(t, s, "c1", "", []string{callManager}, t0, t0.Add(24*time.Hour))

	want := []state.FileRecord{
		{ID: 1, Key: stored, Service: callManager, Name: "stored.gz", Status: state.StatusStored,
			RelPath: info.RelPath, StoredSize: 456, FirstSeenAt: t0},
		{ID: 2, Key: pending, Service: callManager, Name: "pending.gz", Status: state.StatusPending,
			RelPath: "", StoredSize: 0, FirstSeenAt: t0.Add(time.Second)},
		{ID: 3, Key: lost, Service: callManager, Name: "lost.gz", Status: state.StatusLost,
			RelPath: "", StoredSize: 0, FirstSeenAt: t0.Add(2 * time.Second)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("rows = %+v\nwant   %+v", got, want)
	}
	if got[0].FirstSeenAt.Location() != time.UTC {
		t.Fatalf("first seen is in %v, want UTC", got[0].FirstSeenAt.Location())
	}
}

func TestFilesFirstSeen_NoRowInRange_ReturnsNoRowsAndNoError(t *testing.T) {
	// Catches: an error for an empty result.
	s, _ := newStore(t)
	seenRow(t, s, "c1", "n1", callManager, "a", t0)
	rows, err := s.FilesFirstSeen(ctx, "c1", "", []string{callManager}, t0.Add(time.Hour), t0.Add(2*time.Hour))
	if err != nil || len(rows) != 0 {
		t.Fatalf("rows = %v, err = %v", rows, err)
	}
}

func TestFilesFirstSeen_ClosedStore_ReturnsTheError(t *testing.T) {
	// Catches: a database error that is swallowed.
	s, _ := newStore(t)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.FilesFirstSeen(ctx, "c1", "", []string{callManager}, t0, t0.Add(time.Hour)); err == nil {
		t.Fatal("no error from a closed store")
	}
}

func TestFilesFirstSeen_ReadOnlyStore_ReadsWhatTheServiceWrote(t *testing.T) {
	// Catches: the capture command reading through a path that needs write access. It opens the
	// database read-only while the service has it open for writing.
	s, path := newStore(t)
	seenRow(t, s, "c1", "n1", callManager, "a", t0)
	readOnly, err := state.OpenReadOnly(path)
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	t.Cleanup(func() { _ = readOnly.Close() })
	rows, err := readOnly.FilesFirstSeen(ctx, "c1", "", []string{callManager}, t0, t0.Add(time.Hour))
	if err != nil || !reflect.DeepEqual(namesOf(rows), []string{"a"}) {
		t.Fatalf("rows = %v, err = %v", namesOf(rows), err)
	}
}
