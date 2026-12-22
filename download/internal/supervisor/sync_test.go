package supervisor_test

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/retention"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
	"github.com/drmxxxxx/cucm-downloader/download/internal/supervisor"
)

var errLogin = fmt.Errorf("%w: status 401", cucm.ErrAuth)

func durations(values ...int) []time.Duration {
	out := make([]time.Duration, len(values))
	for index, seconds := range values {
		out[index] = time.Duration(seconds) * time.Second
	}
	return out
}

func requireTimes(t *testing.T, what string, got []time.Duration, want ...int) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(durations(want...)) {
		t.Fatalf("%s at %v, want %v", what, got, durations(want...))
	}
}

func TestDownloadsAllowed_FollowsTheFirstVolumeCheckTheDiskPauseAndTheVolumeHold(t *testing.T) {
	// Catches: downloads that start before the data volume was verified (an empty volume would make
	// every stored row look read), downloads during a disk pause, a hold that is never lifted,
	// and a verified state that stays after the volume became unverified.
	guard := &fakeGuard{}
	sweeper := &fakeSweeper{}
	service := supervisor.New(supervisor.Deps{
		Store: &fakeStore{}, Guard: guard, Sweeper: sweeper, Now: func() time.Time { return t0 }, Log: log,
		Sync: &supervisor.SyncDeps{},
	})
	if service.DownloadsAllowed() {
		t.Fatal("downloads are allowed before any volume check")
	}
	if err := service.Step(ctx, t0); err != nil {
		t.Fatal(err)
	}
	if !service.DownloadsAllowed() {
		t.Fatal("downloads are not allowed after a good volume check")
	}
	guard.setPaused(true)
	if service.DownloadsAllowed() {
		t.Fatal("downloads are allowed while the disk guard pauses")
	}
	guard.setPaused(false)
	sweeper.mu.Lock()
	sweeper.sweepErr = fmt.Errorf("sweep: %w", retention.ErrVolumeUnverified)
	sweeper.mu.Unlock()
	if err := service.Step(ctx, t0.Add(time.Minute)); !errors.Is(err, retention.ErrVolumeUnverified) {
		t.Fatalf("Step = %v, want the volume error", err)
	}
	if service.DownloadsAllowed() {
		t.Fatal("downloads are allowed while the volume is unverified")
	}
	sweeper.mu.Lock()
	sweeper.sweepErr = nil
	sweeper.mu.Unlock()
	if err := service.Step(ctx, t0.Add(90*time.Second)); err != nil {
		t.Fatal(err)
	}
	if !service.DownloadsAllowed() {
		t.Fatal("downloads stay held after the volume was verified again")
	}
}

func TestRun_NoDownloadBeforeTheFirstVolumeCheck_ListingsAlreadyRun(t *testing.T) {
	// Catches: a node worker that downloads while the first sweep is still checking the volume. The
	// sweep is held for two minutes. Listings must go on in that time (so that the workers were
	// really running), and no file may be fetched before the check is done.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1")
		remote.addFile("a.gz", "content\n")
		sweeper := &blockingSweeper{release: make(chan struct{})}
		r.sweeper = sweeper
		run := r.run(nil)
		settle(2 * time.Minute)
		if got := remote.getCount(); got != 0 {
			t.Fatalf("%d downloads before the volume check finished", got)
		}
		if got := remote.selectCount("n1"); got < 2 {
			t.Fatalf("%d listings in 2 minutes, want the workers to be running", got)
		}
		close(sweeper.release)
		settle(5 * time.Second)
		if got := r.clusterReport(clusterA).Stored; got != 1 {
			t.Fatalf("%d files stored after the check, want 1", got)
		}
		run.stop(t)
	})
}

func TestRun_DiskPause_StopsNewDownloadsAndTheyResumeByThemselves(t *testing.T) {
	// Catches: downloads that ignore the guard's pause, and a pause that needs a restart.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1")
		remote.addFile("a.gz", "content\n")
		r.guard.setPaused(true)
		run := r.run(nil)
		settle(3 * time.Minute)
		if got := remote.getCount(); got != 0 {
			t.Fatalf("%d downloads during the pause", got)
		}
		r.guard.setPaused(false)
		settle(3 * time.Second)
		if got := r.clusterReport(clusterA).Stored; got != 1 {
			t.Fatalf("%d files stored after the pause, want 1", got)
		}
		remote.addFile("b.gz", "more\n")
		r.guard.setPaused(true)
		settle(2 * time.Minute)
		if got := remote.getCount(); got != 1 {
			t.Fatalf("%d downloads in total, want 1: nothing may start during the second pause", got)
		}
		run.stop(t)
	})
}

func TestRun_FaultInOneCluster_DoesNotTouchAnotherAndRestartsAfterAMinute(t *testing.T) {
	// Catches: a panic in one cluster that ends the process or the other cluster, a restart
	// without backoff (a hot loop), a restart that never happens, and a failure that is not logged
	// against the right cluster. ListNodes of c1 panics, so c1 is tried at 0, 60 and 120 s.
	inBubble(t, func(t *testing.T, r *svRig) {
		a := r.addCluster(clusterA, nil, "a1")
		a.nodesPanic = true
		b := r.addCluster(clusterB, nil, "b1")
		b.addFile("f.gz", "content\n")
		run := r.run(nil)
		settle(150 * time.Second)
		requireTimes(t, "ListNodes of the failing cluster", a.listNodeTimes(), 0, 60, 120)
		if got := r.clusterReport(clusterB).Stored; got != 1 {
			t.Fatalf("the healthy cluster stored %d files, want 1", got)
		}
		failures := r.logs.Find("cluster worker failed, restarting")
		if len(failures) != 3 {
			t.Fatalf("%d failure logs, want 3", len(failures))
		}
		for _, failure := range failures {
			if failure.Level.String() != "ERROR" || failure.Attrs["cluster"] != clusterA || fmt.Sprint(failure.Attrs["error"]) != "panic: ListNodes exploded" {
				t.Fatalf("failure log = %+v", failure)
			}
		}
		if beat, err := r.store.LastHeartbeat(ctx); err != nil || beat.IsZero() {
			t.Fatalf("no heartbeat: %v, %v", beat, err)
		}
		if got := b.listNodeTimes(); len(got) != 1 {
			t.Fatalf("the healthy cluster refreshed its nodes %d times in 150 s, want 1", len(got))
		}
		run.stop(t)
	})
}

func TestRun_PanicInOneNodeWorker_RestartsOnlyThatNodeAfterAMinute(t *testing.T) {
	// Catches: a node fault that stops the cluster or its other nodes, and a node that is not
	// restarted. n1 panics at every start, n2 works.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1", "n2")
		remote.selectPanic = func(node string) bool { return node == "n1" }
		remote.addFile("f.gz", "content\n")
		run := r.run(nil)
		settle(130 * time.Second)
		requireTimes(t, "starts of the failing node", remote.selectAt("n1"), 0, 60, 120)
		if got := remote.selectAt("n2"); len(got) < 2 || got[0] != 0 {
			t.Fatalf("the healthy node listed at %v, want it to start at 0 and go on", got)
		}
		failures := r.logs.Find("node worker failed, restarting")
		if len(failures) != 3 || failures[0].Attrs["node"] != "n1" || failures[0].Attrs["cluster"] != clusterA {
			t.Fatalf("failure logs = %+v", failures)
		}
		stored := map[string]int64{}
		report, err := r.store.Report(ctx, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		for _, node := range report.Nodes {
			stored[node.Node] = node.Stored.Files
		}
		if stored["n2"] != 1 || stored["n1"] != 0 {
			t.Fatalf("stored per node = %v, want n2 1 and n1 0", stored)
		}
		if remote.selectCount("n2") < 2 {
			t.Fatal("the healthy node stopped listing")
		}
		run.stop(t)
	})
}

func TestRun_PersistedPause_IsHonouredAfterARestart(t *testing.T) {
	// Catches: a restart loop that repeats a rejected login before the pause of 15 minutes is over,
	// a pause that is not cleared afterwards, and a pause of one cluster that holds
	// another. The pause lasts 10 more minutes.
	inBubble(t, func(t *testing.T, r *svRig) {
		paused := r.addCluster(clusterA, nil, "n1")
		other := r.addCluster(clusterB, nil, "m1")
		until := time.Now().Add(10 * time.Minute)
		if err := r.store.SetClusterPause(ctx, clusterA, until, "access rejected"); err != nil {
			t.Fatal(err)
		}
		run := r.run(nil)
		settle(599 * time.Second)
		if got := paused.listNodeTimes(); len(got) != 0 {
			t.Fatalf("the paused cluster contacted the Publisher at %v", got)
		}
		if got := other.listNodeTimes(); len(got) != 1 {
			t.Fatalf("the other cluster contacted the Publisher %d times, want 1", len(got))
		}
		if got := r.clusterReport(clusterA); !got.PausedUntil.Equal(until) || got.PauseReason != "access rejected" {
			t.Fatalf("report = %+v", got)
		}
		if len(r.logs.Find("cluster still paused after an access rejection")) != 1 {
			t.Fatal("the persisted pause was not logged")
		}
		settle(2 * time.Second)
		requireTimes(t, "ListNodes after the pause", paused.listNodeTimes(), 600)
		if got, err := r.store.ClusterPause(ctx, clusterA); err != nil || !got.IsZero() {
			t.Fatalf("the pause was not cleared: %v, %v", got, err)
		}
		run.stop(t)
	})
}

func TestRun_PersistedPauseThatIsOverOrDueNow_DoesNotWait(t *testing.T) {
	// Catches: an off-by-one at the end of the pause (n-1, n, n+1): a pause that ended one second
	// ago and one that ends exactly now start at once, one that ends in one second waits.
	for _, c := range []struct {
		name  string
		until time.Duration
		start int
	}{{"ended-a-second-ago", -time.Second, 0}, {"ends-now", 0, 0}, {"ends-in-a-second", time.Second, 1}} {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *svRig) {
				remote := r.addCluster(clusterA, nil, "n1")
				if err := r.store.SetClusterPause(ctx, clusterA, time.Now().Add(c.until), "access rejected"); err != nil {
					t.Fatal(err)
				}
				run := r.run(nil)
				settle(5 * time.Second)
				requireTimes(t, "ListNodes", remote.listNodeTimes(), c.start)
				if got, _ := r.store.ClusterPause(ctx, clusterA); !got.IsZero() {
					t.Fatalf("the pause was not cleared: %v", got)
				}
				run.stop(t)
			})
		})
	}
}

func TestRun_LoginRejectedByThePublisher_PausesTheClusterForFifteenMinutes(t *testing.T) {
	// Catches: a rejected login that is retried at once or after a minute (the account would lock),
	// a pause that is shorter or longer than 15 minutes, one that is not recorded for status, and a
	// cluster that does not start again afterwards. The Publisher answers 401 every time, so the
	// number of bad logins is the number of ListNodes calls: at 0, 900 and 1800 s.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1")
		remote.setNodesFault(func(int) error { return errLogin })
		run := r.run(nil)
		settle(899 * time.Second)
		requireTimes(t, "bad logins during the pause", remote.listNodeTimes(), 0)
		got := r.clusterReport(clusterA)
		if !got.PausedUntil.Equal(epoch.Add(15*time.Minute)) || got.PauseReason != "access rejected" {
			t.Fatalf("report = until %v reason %q", got.PausedUntil, got.PauseReason)
		}
		if logs := r.logs.Find("access rejected, cluster paused"); len(logs) != 1 || logs[0].Level.String() != "ERROR" {
			t.Fatalf("pause log = %+v", logs)
		}
		settle(1000 * time.Second)
		requireTimes(t, "bad logins", remote.listNodeTimes(), 0, 900, 1800)
		run.stop(t)
	})
}

func TestRun_LoginRejectedByANode_StopsEveryNodeAfterOneBadLoginAndResumesSerially(t *testing.T) {
	// Catches: several nodes that each send a bad login, node workers that keep running
	// during the pause, and a cluster that does not resume after 15 minutes. Two nodes, the
	// first request fails with 401: one request reaches the client per cycle.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1", "n2")
		remote.selectFault = func(string) error { return errLogin }
		remote.addFile("f.gz", "content\n")
		run := r.run(nil)
		settle(60 * time.Second)
		total := remote.selectCount("n1") + remote.selectCount("n2")
		if total != 1 || remote.getCount() != 0 {
			t.Fatalf("%d bad logins (every listing is one), %d downloads; want 1, 0", total, remote.getCount())
		}
		if got := r.clusterReport(clusterA); got.PauseReason != "access rejected" || !got.PausedUntil.Equal(epoch.Add(15*time.Minute)) {
			t.Fatalf("report = %+v", got)
		}
		settle(15 * time.Minute)
		total = remote.selectCount("n1") + remote.selectCount("n2")
		if total != 2 {
			t.Fatalf("%d bad logins after the pause, want 2 (one per cycle)", total)
		}
		run.stop(t)
	})
}

func TestRun_Topology_IsRefreshedEveryFifteenMinutesAndStored(t *testing.T) {
	// Catches: a node list that is never refreshed or refreshed at the wrong rate, and one that is
	// not stored with its time.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1", "n2")
		run := r.run(nil)
		settle(1900 * time.Second)
		requireTimes(t, "ListNodes", remote.listNodeTimes(), 0, 900, 1800)
		nodes, err := r.store.Nodes(ctx, clusterA)
		if err != nil || len(nodes) != 2 || nodes[0].Name != "n1" || nodes[1].Name != "n2" || nodes[0].Usage != "Subscriber" {
			t.Fatalf("stored nodes = %+v, %v", nodes, err)
		}
		if got := r.clusterReport(clusterA); !got.TopologyAt.Equal(epoch.Add(1800*time.Second)) || got.TopologyError != "" {
			t.Fatalf("topology at %v error %q", got.TopologyAt, got.TopologyError)
		}
		run.stop(t)
	})
}

func TestRun_PublisherDown_WorkContinuesOnTheStoredListTopologyIsStaleAndRetriedEveryMinute(t *testing.T) {
	// Catches: a Publisher outage that stops the nodes (Subscribers keep their logs), a stale
	// topology that is not shown, a retry that is not every minute, and a stale mark that stays after
	// the Publisher is back. Refresh calls 2 and 3 fail: calls at 0, 900, 960, 1020 (good), 1920.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1")
		remote.setNodesFault(func(call int) error {
			if call == 2 || call == 3 {
				return fmt.Errorf("%w: refused", cucm.ErrUnavailable)
			}
			return nil
		})
		run := r.run(nil)
		settle(901 * time.Second)
		stale := r.clusterReport(clusterA)
		if stale.TopologyError == "" || !stale.TopologyAt.Equal(epoch) {
			t.Fatalf("topology at %v error %q, want stale since 0", stale.TopologyAt, stale.TopologyError)
		}
		before := remote.selectCount("n1")
		settle(60 * time.Second) // the listing at 960 s falls into the outage
		if remote.selectCount("n1") <= before {
			t.Fatal("the node stopped listing during the Publisher outage")
		}
		settle(60 * time.Second) // 1021 s: the Publisher answered at 1020 s
		requireTimes(t, "ListNodes", remote.listNodeTimes(), 0, 900, 960, 1020)
		if got := r.clusterReport(clusterA); got.TopologyError != "" || !got.TopologyAt.Equal(epoch.Add(1020*time.Second)) {
			t.Fatalf("topology after the recovery: at %v error %q", got.TopologyAt, got.TopologyError)
		}
		run.stop(t)
	})
}

func TestRun_PublisherDownAtStart_UsesTheStoredNodeList(t *testing.T) {
	// Catches: a restart during a Publisher outage that has no nodes to work on, although the
	// database knows them.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil)
		remote.setNodesFault(func(int) error { return fmt.Errorf("%w: refused", cucm.ErrUnavailable) })
		if err := r.store.ReplaceNodes(ctx, clusterA, []state.NodeInfo{{Name: "n1", Usage: "Subscriber"}}, time.Now().Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
		run := r.run(nil)
		settle(130 * time.Second)
		if got := remote.selectCount("n1"); got < 2 {
			t.Fatalf("%d listings from the stored node list", got)
		}
		requireTimes(t, "ListNodes", remote.listNodeTimes(), 0, 60, 120)
		if got := r.clusterReport(clusterA); got.TopologyError == "" {
			t.Fatal("the stale topology is not reported")
		}
		run.stop(t)
	})
}

func TestRun_NodeThatLeavesTheCluster_IsStoppedAndANewOneStarted(t *testing.T) {
	// Catches: a worker that runs for ever for a node that is gone, and a new node that is not
	// picked up at the next refresh. n2 leaves and n3 joins before the refresh at 900 s.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1", "n2")
		run := r.run(nil)
		settle(450 * time.Second)
		remote.setNodes("n1", "n3")
		settle(455 * time.Second) // 905 s
		n2, n1 := remote.selectCount("n2"), remote.selectCount("n1")
		if remote.selectCount("n3") == 0 {
			t.Fatal("the new node was not started at the refresh")
		}
		settle(300 * time.Second)
		if got := remote.selectCount("n2"); got != n2 {
			t.Fatalf("the removed node was listed %d more times", got-n2)
		}
		if remote.selectCount("n1") <= n1 {
			t.Fatal("the remaining node stopped")
		}
		nodes, _ := r.store.Nodes(ctx, clusterA)
		if len(nodes) != 2 || nodes[0].Name != "n1" || nodes[1].Name != "n3" {
			t.Fatalf("stored nodes = %+v", nodes)
		}
		run.stop(t)
	})
}

func TestRun_Shutdown_StopsBlockedDownloadsAndLeavesNoGoroutineBehind(t *testing.T) {
	// Catches: a Run that returns while workers still run, a shutdown that waits for a blocked
	// transfer, a transfer that is booked as a failed attempt, and any goroutine that outlives Run
	// (the bubble ends with a deadlock error if one does).
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1", "n2")
		slow := remote.addFile("slow.gz", "content\n")
		slow.blocked = make(chan struct{})
		run := r.run(nil)
		settle(10 * time.Second)
		if got := remote.runningNow(); got != 2 {
			t.Fatalf("%d downloads running, want 2 (one per node)", got)
		}
		run.stop(t)
		if got := remote.runningNow(); got != 0 {
			t.Fatalf("%d downloads still running after Run returned", got)
		}
		if got := r.clusterReport(clusterA); got.Pending != 2 || got.Failed != 0 || got.Stored != 0 {
			t.Fatalf("report after the shutdown = %+v, want 2 pending and nothing failed or stored", got)
		}
	})
}

func TestRun_InsecureSkipVerify_IsWarnedOncePerStartNotPerRestart(t *testing.T) {
	// Catches: a cluster without TLS verification that starts silently, a warning that
	// repeats with every restart of a failing worker, and a warning for a cluster that verifies.
	inBubble(t, func(t *testing.T, r *svRig) {
		insecure := r.addCluster(clusterA, func(c *config.Cluster) { c.InsecureSkipVerify = true }, "n1")
		insecure.nodesPanic = true
		r.addCluster(clusterB, nil, "m1")
		run := r.run(nil)
		settle(130 * time.Second)
		warnings := r.logs.Find("TLS verification is switched off for this cluster")
		if len(warnings) != 1 || warnings[0].Level.String() != "WARN" || warnings[0].Attrs["cluster"] != clusterA {
			t.Fatalf("warnings = %+v, want one for %s", warnings, clusterA)
		}
		if got := len(insecure.listNodeTimes()); got != 3 {
			t.Fatalf("the cluster restarted %d times, want 3 (so the test covers restarts)", got)
		}
		run.stop(t)
	})
}

func TestRun_EmptyNodeListFromThePublisher_IsATopologyFailureAndTheStoredListStays(t *testing.T) {
	// Catches: an empty answer that replaces the stored topology (every node worker would stop),
	// one that is not recorded as a failure (status would not show it as stale), and one that is not
	// retried after one minute. The stored list must not be touched at all, so its refresh time
	// stays. When the Publisher names nodes again, the topology is stored and the failure cleared.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil)
		remote.setNodes() // an empty list, without an error
		stored := time.Now().Add(-time.Hour)
		if err := r.store.ReplaceNodes(ctx, clusterA, []state.NodeInfo{{Name: "n1", Usage: "Subscriber"}}, stored); err != nil {
			t.Fatal(err)
		}
		run := r.run(nil)
		settle(130 * time.Second)
		requireTimes(t, "ListNodes", remote.listNodeTimes(), 0, 60, 120)
		if got := remote.selectCount("n1"); got < 2 {
			t.Fatalf("%d listings: the workers must go on with the stored list", got)
		}
		nodes, err := r.store.Nodes(ctx, clusterA)
		if err != nil || len(nodes) != 1 || nodes[0].Name != "n1" {
			t.Fatalf("stored nodes = %+v, %v", nodes, err)
		}
		report := r.clusterReport(clusterA)
		if report.TopologyError == "" || !report.TopologyAt.Equal(stored) {
			t.Fatalf("topology at %v error %q: want the old time and a recorded failure", report.TopologyAt, report.TopologyError)
		}
		remote.setNodes("n1", "n2")
		settle(60 * time.Second) // the retry at 180 s
		nodes, _ = r.store.Nodes(ctx, clusterA)
		report = r.clusterReport(clusterA)
		if len(nodes) != 2 || report.TopologyError != "" || !report.TopologyAt.Equal(epoch.Add(180*time.Second)) {
			t.Fatalf("after the recovery: %d nodes, error %q, at %v", len(nodes), report.TopologyError, report.TopologyAt)
		}
		run.stop(t)
	})
}

func TestRun_ShutdownDuringAFreshPause_KeepsThePauseStoredAndTheNextStartHonoursIt(t *testing.T) {
	// Catches: a pause that is cleared when the process stops, so the restarted process logs in at
	// once and a restart loop can lock the account. The Publisher answers 401 at 0 s, the pause
	// ends at 900 s; the process stops at 300 s and starts again at once. The second start must
	// wait until 900 s (the only ListNodes call in between is the one at 0 s).
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1")
		remote.setNodesFault(func(int) error { return errLogin })
		first := r.run(nil)
		settle(300 * time.Second)
		first.stop(t)
		until := epoch.Add(15 * time.Minute)
		if got, err := r.store.ClusterPause(ctx, clusterA); err != nil || !got.Equal(until) {
			t.Fatalf("stored pause = %v, %v; want %v", got, err, until)
		}
		if got := r.clusterReport(clusterA); !got.PausedUntil.Equal(until) || got.PauseReason != "access rejected" {
			t.Fatalf("report = until %v reason %q", got.PausedUntil, got.PauseReason)
		}
		second := r.run(nil)
		settle(599 * time.Second) // now 899 s
		requireTimes(t, "bad logins before the pause is over", remote.listNodeTimes(), 0)
		if got := r.logs.Find("cluster still paused after an access rejection"); len(got) != 1 {
			t.Fatalf("the stored pause was logged %d times, want 1", len(got))
		}
		settle(2 * time.Second)
		requireTimes(t, "bad logins", remote.listNodeTimes(), 0, 900)
		second.stop(t)
	})
}

func TestRun_ShutdownWhileAStoredPauseIsWaitedOut_KeepsThePauseStored(t *testing.T) {
	// Catches: a stored pause that is cleared by shutdown while it is still waited out, and a first
	// cycle that sends a request after the wait was cut short. The pause ends at 900 s, the
	// process stops at 300 s.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1")
		until := time.Now().Add(15 * time.Minute)
		if err := r.store.SetClusterPause(ctx, clusterA, until, "access rejected"); err != nil {
			t.Fatal(err)
		}
		run := r.run(nil)
		settle(300 * time.Second)
		run.stop(t)
		if got, err := r.store.ClusterPause(ctx, clusterA); err != nil || !got.Equal(until) {
			t.Fatalf("stored pause = %v, %v; want %v", got, err, until)
		}
		if got := remote.listNodeTimes(); len(got) != 0 {
			t.Fatalf("the paused cluster contacted the Publisher at %v", got)
		}
		if got := r.clusterReport(clusterA); !got.PausedUntil.Equal(until) || got.PauseReason != "access rejected" {
			t.Fatalf("report = until %v reason %q", got.PausedUntil, got.PauseReason)
		}
	})
}

func TestRun_ShutdownDuringTheNodeListRefresh_LogsNoFailureAndRecordsNoTopologyFailure(t *testing.T) {
	// Catches: a cancelled ListNodes that is reported as "node list not refreshed", "node list not
	// available from this node" or "stored topology unreadable", or recorded as a topology
	// failure, only because the process is stopping. ListNodes of the Publisher blocks until the
	// context ends; a stored node list exists, so the fallback and the stored list would be used.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1")
		remote.listNodesHold = make(chan struct{})
		stored := []state.NodeInfo{{Name: "n1", Usage: "Publisher"}}
		if err := r.store.ReplaceNodes(ctx, clusterA, stored, time.Now()); err != nil {
			t.Fatal(err)
		}
		r.jsonOut = &bytes.Buffer{}
		run := r.run(nil)
		settle(time.Minute)
		requireTimes(t, "ListNodes", remote.listNodeTimes(), 0)
		run.stop(t)
		settle(time.Second)
		requireTimes(t, "ListNodes after shutdown", remote.listNodeTimes(), 0)
		for _, line := range decodeLines(t, r.jsonOut) {
			switch line["msg"] {
			case "node list not refreshed, using the stored one", "topology failure not recorded",
				"stored topology unreadable", "node list not available from this node":
				t.Fatalf("shutdown logged %v", line)
			}
			if line["level"] == slog.LevelWarn.String() || line["level"] == slog.LevelError.String() {
				t.Fatalf("shutdown logged a warning or error: %v", line)
			}
		}
		if got := r.clusterReport(clusterA); got.TopologyError != "" {
			t.Fatalf("topology error recorded on shutdown: %q", got.TopologyError)
		}
		nodes, err := r.store.Nodes(ctx, clusterA)
		if err != nil || len(nodes) != 1 || nodes[0].Name != "n1" {
			t.Fatalf("stored nodes = %+v, %v; want the stored list unchanged", nodes, err)
		}
	})
}
