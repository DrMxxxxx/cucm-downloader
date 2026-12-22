package logsync_test

import (
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	livemirror "github.com/drmxxxxx/cucm-downloader/download/internal/live"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	secondActive = callLogDir + "calllogs_00000002.txt.gzo"
	purgeWindow  = 15 * 24 * time.Hour
)

// noLiveInclude is a cluster without live_include in any service: the services keep
// their other fields, so live mode is off.
func noLiveInclude(c *config.Cluster) {
	for index := range c.Services {
		c.Services[index].LiveInclude = nil
	}
}

// newMirror returns a real mirror on the state and the spool of the rig.
func (r *rig) newMirror() *livemirror.Mirror {
	return livemirror.NewMirror(livemirror.MirrorDeps{
		Store: r.store, Files: r.spool, MaxContentBytes: maxContent,
		MaxAges: config.MaxAges{Default: 24 * time.Hour}, Log: r.logs.Logger(),
	})
}

func TestLive_LiveIncludeCleared_ClosedCallLogGoesToLogsInFullAndNothingIsWrittenToLive(t *testing.T) {
	// A cluster without live_include, with a mirror wired in. Catches: a closed
	// call log that is absorbed or cut to its new lines, an active file that is mirrored or
	// fetched, and anything below live/.
	inBubble(t, noLiveInclude, func(t *testing.T, r *rig) {
		r.addActive("L1\nL2\nL3\n")
		r.closeCallLog()
		w := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Second)
		row := r.only(closedLog)
		if row.Status != "stored" {
			t.Fatalf("closed row = %+v, want stored", row)
		}
		if got := r.readData(row.RelPath); got != "L1\nL2\nL3\n" {
			t.Fatalf("stored call log = %q, want the full content", got)
		}
		if got := r.liveOnDisk(); len(got) != 0 {
			t.Fatalf("live/ holds %v, want nothing", got)
		}
		if got := len(r.remote.getCalls(activeLog)); got != 0 {
			t.Fatalf("%d fetches of the active file, want 0", got)
		}
		if counters := r.nodeLive(); counters.Files != 0 || counters.Generations != 0 {
			t.Fatalf("live report = %+v, want nothing live", counters)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

// dueThenLostSelection mirrors the active file once with live_include on, stops, and makes the
// entry due by listing a bigger size. It returns the number of fetches so far. The caller then
// starts a syncer whose configuration no longer selects the file.
func dueThenLostSelection(t *testing.T, r *rig) int {
	t.Helper()
	r.addActive("L1\nL2\n")
	first := start(r.syncer(r.withLive()), "n1")
	settle(5 * time.Second)
	if err := first.stop(t); err != nil {
		t.Fatal(err)
	}
	if got := r.readData(firstGen); got != "L1\nL2\n" {
		t.Fatalf("first generation = %q", got)
	}
	listed := []state.LiveListed{{RemotePath: activeLog, Modified: "m1", Size: 9}}
	if _, err := r.store.DiscoverLive(ctx, cluster1, "n1", svcCM, listed, false, time.Now(), nil); err != nil {
		t.Fatal(err)
	}
	due, err := r.store.DueLive(ctx, cluster1, "n1")
	if err != nil || len(due) != 1 || due[0].RemotePath != activeLog {
		t.Fatalf("precondition: DueLive = %+v, %v; want the active file", due, err)
	}
	return len(r.remote.getCalls(activeLog))
}

func TestLive_DueRowOfAServiceThatLostItsSelection_IsNotRefreshed(t *testing.T) {
	// refillLive and liveSelected: the row is due, but the configuration no longer selects the file.
	// Catches: a refill that queues every due row, so that a service switched off, a pattern
	// removed or a cluster without live_include still fetches and appends to live/.
	cases := map[string]func(*config.Cluster){
		"live_include cleared":   noLiveInclude,
		"pattern no longer fits": func(c *config.Cluster) { c.Services[0].LiveInclude = []string{"other_*"} },
		"service gone from conf": func(c *config.Cluster) {
			c.Services = []config.Service{{Name: svcTC, ListInterval: 60 * time.Second, Priority: 3}}
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			inBubble(t, nil, func(t *testing.T, r *rig) {
				before := dueThenLostSelection(t, r)
				change(&r.conf)
				second := start(r.syncer(r.withLive()), "n1")
				settle(5 * time.Minute)
				if got := len(r.remote.getCalls(activeLog)); got != before {
					t.Fatalf("%d fetches after the selection was lost, want still %d", got, before)
				}
				if got := r.readData(firstGen); got != "L1\nL2\n" {
					t.Fatalf("live file = %q, want it untouched", got)
				}
				if err := second.stop(t); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestLive_DueRowStillSelected_IsRefreshed(t *testing.T) {
	// The counterpart that gives the test above its meaning. Catches: a refill that never queues.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		before := dueThenLostSelection(t, r)
		r.grow(activeLog, "L3\n")
		second := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Second)
		if got := len(r.remote.getCalls(activeLog)); got != before+1 {
			t.Fatalf("%d fetches, want %d", got, before+1)
		}
		if got := r.readData(firstGen); got != "L1\nL2\nL3\n" {
			t.Fatalf("live file = %q", got)
		}
		if err := second.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_PartialPatternRemoval_FullListingsReportNoVanishedForTheDeselectedFile(t *testing.T) {
	// A and B are mirrored. The restart selects only B, so A is no longer in the live listings, but
	// it did not vanish. Catches: DiscoverLive counting a deselected entry as missing (a WARN and
	// live_vanished after the second full listing). B then really vanishes, which proves that the
	// counting still works for a selected file: exactly one WARN, for B, and live_vanished = 1.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addActive("L1\nL2\n")
		r.remote.addBytes(svcCM, "calllogs_00000002.txt.gzo", secondActive, "m1", []byte("M1\n"))
		first := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Second)
		if err := first.stop(t); err != nil {
			t.Fatal(err)
		}
		if got := r.nodeLive(); got.Files != 2 {
			t.Fatalf("precondition: live report = %+v, want two entries", got)
		}
		r.conf.Services[0].LiveInclude = []string{"calllogs_00000002*"}
		second := start(r.syncer(r.withLive()), "n1")
		settle(40 * time.Minute)
		if got := r.logs.Find("live file vanished without successor"); len(got) != 0 {
			t.Fatalf("%d vanished warnings, want 0 (A is deselected, B is still listed): %+v", len(got), got)
		}
		if got := r.nodeLive().Vanished; got != 0 {
			t.Fatalf("live_vanished = %d, want 0", got)
		}
		r.remote.remove(secondActive)
		settle(31 * time.Minute)
		got := r.logs.Find("live file vanished without successor")
		if len(got) != 1 || got[0].Attrs["remote_path"] != secondActive {
			t.Fatalf("warnings = %+v, want one for %s", got, secondActive)
		}
		if got := r.nodeLive().Vanished; got != 1 {
			t.Fatalf("live_vanished = %d, want 1", got)
		}
		if err := second.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_LeftoverRowsOfADeselectedService_AreRemovedAndPurgedByTheSweep(t *testing.T) {
	// The entry and its generation stay after the selection is lost. Catches: leftover rows that no
	// sweep ever deletes. Worked out by hand: live_max_age is 24h, so the generation file goes at
	// 25h after the last append and its row is purged after 14 days. The entry (no full listing
	// shows it) goes with it: 2 rows.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		dueThenLostSelection(t, r)
		noLiveInclude(&r.conf)
		second := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Minute)
		if err := second.stop(t); err != nil {
			t.Fatal(err)
		}
		mirror := r.newMirror()
		base := time.Now()
		removed, err := mirror.Sweep(ctx, base.Add(25*time.Hour))
		if err != nil || removed.Removed != 1 || removed.Purged != 0 {
			t.Fatalf("Sweep at 25h = %+v, %v; want the file removed and nothing purged", removed, err)
		}
		if got := r.liveOnDisk(); len(got) != 0 {
			t.Fatalf("live/ holds %v after the sweep", got)
		}
		purged, err := mirror.Sweep(ctx, base.Add(purgeWindow))
		if err != nil || purged.Purged != 2 {
			t.Fatalf("Sweep after 15 days = %+v, %v; want entry and generation purged (2 rows)", purged, err)
		}
		if _, found := r.liveEntry(activeLog); found {
			t.Fatal("the entry row is still there after the purge")
		}
	})
}
