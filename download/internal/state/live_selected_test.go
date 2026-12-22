package state_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

func TestDiscoverLive_DeselectedPath_IsNeverCountedMissingWhileASelectedOneStillIs(t *testing.T) {
	// The selected parameter. A (deselected) and B (selected) are both absent from two full listings.
	// Expected by hand: B reaches missing_full_listings 2 and is reported once, A stays at 0 and is
	// never reported, and live_vanished counts 1. Catches: a filter that is ignored (A reported), one
	// that hides everything (B not reported), and a counter that includes A (2).
	s, _ := newStore(t)
	withNode(t, s)
	pathA := "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000001.txt.gzo"
	pathB := "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000002.txt.gzo"
	third := "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000003.txt.gzo"
	discoverLive(t, s, true, l0, listed(pathA, "a", 1), listed(pathB, "b", 1))
	selected := func(remotePath string) bool { return remotePath != pathA }
	var last state.LiveDiscovery
	for index := 1; index <= 2; index++ {
		var err error
		last, err = s.DiscoverLive(ctx, "c1", "n1", liveService, []state.LiveListed{listed(third, "c", 1)}, true,
			l0.Add(time.Duration(index)*time.Minute), selected)
		if err != nil {
			t.Fatal(err)
		}
	}
	if want := []string{pathB}; !reflect.DeepEqual(last.Vanished, want) {
		t.Fatalf("Vanished = %v, want %v", last.Vanished, want)
	}
	if got := liveEntry(t, s, pathA).MissingFullListings; got != 0 {
		t.Fatalf("deselected entry MissingFullListings = %d, want 0", got)
	}
	if got := liveEntry(t, s, pathB).MissingFullListings; got != 2 {
		t.Fatalf("selected entry MissingFullListings = %d, want 2", got)
	}
	if got := nodeReport(t, s, "c1", "n1", l0).Live.Vanished; got != 1 {
		t.Fatalf("live_vanished counter = %d, want 1", got)
	}
}

func TestDiscoverLive_NilSelected_SelectsEveryEntry(t *testing.T) {
	// Documented: a nil selected selects every entry. Catches: a nil that hides all missing paths.
	s, _ := newStore(t)
	withNode(t, s)
	other := "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000002.txt.gzo"
	discoverLive(t, s, true, l0, listed(callLogPath, "m1", 100))
	discoverLive(t, s, true, l0.Add(time.Minute), listed(other, "m", 1))
	got := discoverLive(t, s, true, l0.Add(2*time.Minute), listed(other, "m", 1))
	if want := []string{callLogPath}; !reflect.DeepEqual(got.Vanished, want) {
		t.Fatalf("Vanished = %v, want %v", got.Vanished, want)
	}
}
