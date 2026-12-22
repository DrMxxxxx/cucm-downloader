package supervisor_test

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
	"github.com/drmxxxxx/cucm-downloader/download/internal/retention"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
	"github.com/drmxxxxx/cucm-downloader/download/internal/supervisor"
)

// fakeLive is the LiveSweeper of a test. It records the time of each sweep.
type fakeLive struct {
	mu     sync.Mutex
	nows   []time.Time
	result live.SweepResult
	err    error
}

func (f *fakeLive) Sweep(_ context.Context, now time.Time) (live.SweepResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nows = append(f.nows, now)
	return f.result, f.err
}

func (f *fakeLive) times() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Time(nil), f.nows...)
}

func TestStep_LiveSweep_RunsOncePerSweepWithTheTimeOfTheRound(t *testing.T) {
	// The live sweep runs in Step every minute, as the retention sweep does. Steps at 0, 30 s,
	// 60 s - 1 ns and 60 s give sweeps at 0 and 60 s only. Catches: a live sweep at every step (cost),
	// none at all, and a wrong time passed on.
	r := newRig(false, 100)
	sweeper := &fakeLive{}
	r.deps.Live = sweeper
	service := supervisor.New(r.deps)
	for _, at := range []time.Duration{0, 30 * time.Second, time.Minute - time.Nanosecond, time.Minute} {
		if err := service.Step(ctx, t0.Add(at)); err != nil {
			t.Fatal(err)
		}
	}
	want := []time.Time{t0, t0.Add(time.Minute)}
	if got := sweeper.times(); !reflect.DeepEqual(got, want) {
		t.Fatalf("live sweeps at %v, want %v", got, want)
	}
}

func TestStep_LiveSweepFails_IsReturnedWrappedAndTheRestOfTheRoundRuns(t *testing.T) {
	// "A failure does not skip the remaining work". Catches: a failed live sweep that is swallowed
	// (nobody would see that live files stay), one that aborts the round, and a lost cause.
	r := newRig(false, 100)
	cause := errors.New("state locked")
	r.deps.Live = &fakeLive{err: cause}
	err := supervisor.New(r.deps).Step(ctx, t0)
	if !errors.Is(err, cause) || !strings.Contains(err.Error(), "supervisor: live sweep:") {
		t.Fatalf("Step = %v, want the cause wrapped by 'supervisor: live sweep:'", err)
	}
	if r.guard.checks != 2 || len(r.store.records) != 1 {
		t.Fatalf("checks = %d, records = %d; want the disk check after the sweeps and the record of the round", r.guard.checks, len(r.store.records))
	}
}

func TestStep_LiveSweep_WaitsForAVerifiedVolume(t *testing.T) {
	// A data volume that is not mounted must not make the live sweep record its files as removed. The
	// retention sweep reports ErrVolumeUnverified, so the live sweep is skipped in that round and runs
	// in the next one that is verified. Catches: a live sweep on an unverified volume.
	r := newRig(false, 100)
	sweeper := &fakeLive{}
	r.deps.Live = sweeper
	r.sweeper.sweepErr = retention.ErrVolumeUnverified
	service := supervisor.New(r.deps)
	if err := service.Step(ctx, t0); err == nil {
		t.Fatal("Step = nil, want the volume error")
	}
	if got := sweeper.times(); len(got) != 0 {
		t.Fatalf("live sweeps at %v while the volume is unverified, want none", got)
	}
	r.sweeper.sweepErr = nil
	if err := service.Step(ctx, t0.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if got := sweeper.times(); !reflect.DeepEqual(got, []time.Time{t0.Add(time.Minute)}) {
		t.Fatalf("live sweeps at %v, want one at t0 + 1 min", got)
	}
}

func TestMetrics_Live_ShowsEntriesGenerationsBytesCountersAndTheUnterminatedCallLogs(t *testing.T) {
	// Worked by hand. Node n1 has entry A (open, a generation of 6 bytes, fetched 100 bytes)
	// and entry B (sealed by its closed file, a generation of 4 bytes, fetched 20 bytes). Files = 1
	// (A), generations = 2, bytes = 10, fetches = 2 with 120 bytes, appended 10 bytes, 2 generations
	// started, 1 removal, 1 vanished and 2 orphans (counters set directly). B's seal counts one
	// closed call log without a final line feed, so unterminated = 1, and 3 abandoned live files that
	// ended with an incomplete line (counter set directly), so incomplete = 3. The instance carries
	// live_bytes = 10. Catches: a field that
	// is not wired from the report to the event, sealed entries counted as files, and bytes of
	// removed files.
	inBubble(t, func(t *testing.T, r *svRig) {
		r.jsonOut = &bytes.Buffer{}
		remote := r.addCluster(clusterA, nil, "n1")
		remote.listNodesHold = make(chan struct{})
		now := time.Now()
		check := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		check(r.store.ReplaceNodes(ctx, clusterA, []state.NodeInfo{{Name: "n1", Usage: "Publisher"}}, now))
		discover := func(path string) state.LiveEntry {
			_, err := r.store.DiscoverLive(ctx, clusterA, "n1", "Cisco CallManager", []state.LiveListed{{RemotePath: path, Modified: "m", Size: 1}}, false, now, nil)
			check(err)
			entry, _, err := r.store.LiveEntryFor(ctx, clusterA, "n1", path)
			check(err)
			return entry
		}
		first := func(entry state.LiveEntry, rel string, appended, fetched int64) {
			check(r.store.CommitLive(ctx, state.LiveCommit{
				EntryID: entry.ID, Now: now, Version: &state.LiveVersion{Modified: "m", Size: 1, ContentSize: fetched},
				Offset: appended, PrefixSHA256: "h", Fetched: true, FetchBytes: fetched,
				NewGeneration: &state.LiveNewGeneration{RelPath: rel}, Appended: appended,
			}))
		}
		a := discover("/a/calllogs_1.txt.gzo")
		first(a, "live/c1/n1/CiscoCallManager/calllogs_1~g1.txt", 6, 100)
		b := discover("/a/calllogs_2.txt.gzo")
		first(b, "live/c1/n1/CiscoCallManager/calllogs_2~g1.txt", 4, 20)
		check(r.store.CommitLive(ctx, state.LiveCommit{
			EntryID: b.ID, Now: now, Offset: 4, PrefixSHA256: "h", Seal: state.SealSuccessor,
			Unterminated: true,
			Closed: &state.DiscoveredFile{
				Key:     state.FileKey{Cluster: clusterA, Node: "n1", RemotePath: "/a/calllogs_2.txt.gz", RemoteModified: "m", RemoteSize: 9},
				Service: "Cisco CallManager", Name: "calllogs_2.txt.gz", Priority: 1,
			},
		}))
		check(r.store.RecordLiveCounter(ctx, clusterA, "n1", state.CounterLiveRemoved, 1, 0))
		check(r.store.RecordLiveCounter(ctx, clusterA, "n1", state.CounterLiveVanished, 1, 0))
		check(r.store.RecordLiveCounter(ctx, clusterA, "n1", state.CounterLiveOrphan, 2, 0))
		check(r.store.RecordLiveCounter(ctx, clusterA, "n1", state.CounterLiveIncomplete, 3, 0))

		run := r.run(nil)
		settle(65 * time.Second)
		lines := metricsLines(t, r)
		if len(lines) < 2 {
			t.Fatalf("%d metrics lines", len(lines))
		}
		line := lines[1]
		instance := asMap(t, line["instance"])
		if instance["live_bytes"] != 10.0 {
			t.Fatalf("instance live_bytes = %v, want 10", instance["live_bytes"])
		}
		cluster := asMap(t, line["clusters"].([]any)[0])
		node := asMap(t, cluster["nodes"].([]any)[0])
		want := map[string]any{
			"files": 1.0, "generations": 2.0, "bytes": 10.0, "fetches": 2.0, "fetched_bytes": 120.0, "appended_bytes": 10.0,
			"generations_started": 2.0, "mismatches": 0.0, "removed": 1.0, "vanished": 1.0, "orphans": 2.0,
			"unterminated": 1.0, "incomplete": 3.0,
		}
		if got := asMap(t, node["live"]); !reflect.DeepEqual(got, want) {
			t.Fatalf("node live = %v\nwant      %v", got, want)
		}
		run.stop(t)
	})
}
