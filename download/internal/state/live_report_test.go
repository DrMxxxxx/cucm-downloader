package state_test

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

func TestReport_NodeWithoutLiveData_HasAZeroLiveReport(t *testing.T) {
	// A node without live_include stays zero, so that status prints no live line. Catches: a live
	// report that is not zero by default.
	s, _ := newStore(t)
	withNode(t, s)
	live := nodeReport(t, s, "c1", "n1", l0).Live
	if !live.IsZero() || !reflect.DeepEqual(live, state.LiveReport{}) {
		t.Fatalf("Live = %+v, want zero", live)
	}
}

func TestLiveReport_IsZero_IsFalseForAnySingleField(t *testing.T) {
	// One field at a time. Catches: a field that IsZero forgets, so that a node with only that datum
	// would print no live line.
	fields := map[string]state.LiveReport{
		"Files":              {Files: 1},
		"Generations":        {Generations: 1},
		"Bytes":              {Bytes: 1},
		"Fetches":            {Fetches: 1},
		"FetchedBytes":       {FetchedBytes: 1},
		"AppendedBytes":      {AppendedBytes: 1},
		"GenerationsStarted": {GenerationsStarted: 1},
		"Mismatches":         {Mismatches: 1},
		"Removed":            {Removed: 1},
		"Vanished":           {Vanished: 1},
		"Orphans":            {Orphans: 1},
		"Errors":             {Errors: []state.LiveError{{RemotePath: "/x", Error: "e"}}},
	}
	for name, report := range fields {
		if report.IsZero() {
			t.Errorf("IsZero() is true with only %s set", name)
		}
	}
}

func TestReport_Live_SumsEntriesGenerationsCountersAndErrorsOfANode(t *testing.T) {
	// Worked by hand. Node n1 has two entries: A (open, generation of 6 bytes on disk, another of 3
	// bytes superseded and still on disk) and B (sealed, generation of 6 bytes on disk). C is an open
	// entry without a generation and with an error. A third generation of A was removed and must not
	// count. Files = open entries = 2 (A and C). Generations on disk = 3 with 6 + 3 + 6 = 15 bytes.
	// Fetches 2 (A: 100 and 30 bytes, B: 50 bytes, so 3 fetches), see below. Catches: sealed entries
	// in Files, removed generations in Generations and Bytes, errors of other nodes, counters of
	// another node, and a report that is not per node.
	s, _ := newStore(t)
	withNodes(t, s, "c1", "n1", "n2")
	a := firstSight(t, s, "/a/A.gzo", "m1", 100, "live/c1/n1/CiscoCallManager/A~g1.txt", l0)
	commitLive(t, s, state.LiveCommit{
		EntryID: a.ID, Now: l0.Add(time.Hour), Version: &state.LiveVersion{Modified: "m2", Size: 30, ContentSize: 30}, Offset: 3,
		PrefixSHA256: "h3", Fetched: true, FetchBytes: 30, Mismatch: true, CloseCurrent: state.CloseRewritten,
		NewGeneration: &state.LiveNewGeneration{RelPath: "live/c1/n1/CiscoCallManager/A~g2.txt"}, Appended: 3,
	})
	commitLive(t, s, state.LiveCommit{
		EntryID: a.ID, Now: l0.Add(2 * time.Hour), Offset: 3, PrefixSHA256: "h3", CloseCurrent: state.CloseExpired,
		NewGeneration: &state.LiveNewGeneration{RelPath: "live/c1/n1/CiscoCallManager/A~g3.txt", StartOffset: 3}, Appended: 2,
	})
	infos, _ := s.LiveGenerations(ctx)
	if err := s.MarkLiveRemoved(ctx, infos[2].ID, "idle", l0.Add(3*time.Hour)); err != nil {
		t.Fatal(err)
	}
	b := firstSight(t, s, "/a/B.gzo", "m1", 50, "live/c1/n1/CiscoCallManager/B~g1.txt", l0)
	commitLive(t, s, state.LiveCommit{
		EntryID: b.ID, Now: l0, Offset: 6, PrefixSHA256: hashOfTaken, Seal: state.SealSuccessor,
		Version: &state.LiveVersion{Modified: "m1", Size: 50, ContentSize: 50},
	})
	discoverLive(t, s, false, l0, listed("/a/C.gzo", "m1", 5))
	c := liveEntry(t, s, "/a/C.gzo")
	if err := s.RecordLiveError(ctx, c.ID, errors.New("size mismatch"), l0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DiscoverLive(ctx, "c1", "n2", liveService, []state.LiveListed{listed("/a/Z.gzo", "m", 1)}, false, l0, nil); err != nil {
		t.Fatal(err)
	}
	z, _, _ := s.LiveEntryFor(ctx, "c1", "n2", "/a/Z.gzo")
	if err := s.RecordLiveError(ctx, z.ID, errors.New("other node"), l0); err != nil {
		t.Fatal(err)
	}

	got := nodeReport(t, s, "c1", "n1", l0).Live
	// Generations of A: g1 (6 bytes), g2 (3), g3 (2, removed). On disk: A g1 + g2 = 9, B g1 = 6.
	want := state.LiveReport{
		Files: 2, Generations: 3, Bytes: 6 + 3 + 6,
		Fetches: 3, FetchedBytes: 100 + 30 + 50, AppendedBytes: 6 + 3 + 2 + 6, GenerationsStarted: 4, Mismatches: 1, Removed: 1,
		Errors: []state.LiveError{{RemotePath: "/a/C.gzo", Error: "size mismatch"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Live = %+v\nwant   %+v", got, want)
	}
	if other := nodeReport(t, s, "c1", "n2", l0).Live; !reflect.DeepEqual(other.Errors, []state.LiveError{{RemotePath: "/a/Z.gzo", Error: "other node"}}) || other.Fetches != 0 {
		t.Fatalf("n2 Live = %+v, want only its own error", other)
	}
}

func TestReport_Live_ErrorsAreSortedByPathAndEntriesWithoutErrorAreLeftOut(t *testing.T) {
	// Catches: errors in insertion order, and an entry without an error in the list.
	s, _ := newStore(t)
	withNode(t, s)
	for _, path := range []string{"/b", "/a", "/c"} {
		discoverLive(t, s, false, l0, listed(path, "m", 1))
	}
	for path, text := range map[string]string{"/b": "second", "/a": "first"} {
		entry := liveEntry(t, s, path)
		if err := s.RecordLiveError(ctx, entry.ID, errors.New(text), l0); err != nil {
			t.Fatal(err)
		}
	}
	got := nodeReport(t, s, "c1", "n1", l0).Live.Errors
	want := []state.LiveError{{RemotePath: "/a", Error: "first"}, {RemotePath: "/b", Error: "second"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Errors = %+v, want %+v", got, want)
	}
}

func TestReport_Live_OrphanCounterAloneMakesTheReportNonZero(t *testing.T) {
	// Catches: an orphan removal that is not visible in the report.
	s, _ := newStore(t)
	withNode(t, s)
	if err := s.RecordLiveCounter(ctx, "c1", "n1", state.CounterLiveOrphan, 2, 0); err != nil {
		t.Fatal(err)
	}
	live := nodeReport(t, s, "c1", "n1", l0).Live
	if live.Orphans != 2 || live.IsZero() {
		t.Fatalf("Live = %+v, want 2 orphans and not zero", live)
	}
}
