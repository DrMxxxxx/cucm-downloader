package supervisor_test

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
)

// On a CUCM test system a user without the role Standard SERVICEABILITY got a SOAP fault for every call of
// the log collection service. The client maps it to ErrAuth, and the cluster pauses once
// instead of logging "listing failed" for every node and service.

var errMissingRight = fmt.Errorf("%w: selectLogFiles: not authorized to access logcollectionservice2, the CUCM user needs the role Standard SERVICEABILITY", cucm.ErrAuth)

func TestRun_EveryLogCollectionCallDenied_PausesOnceWithOneErrorNamingTheService(t *testing.T) {
	// Catches: the real-run defect: one "listing failed" ERROR per node and service in every cycle
	// and nodes shown as unreachable. Two nodes, and every listing
	// gets the fault. Exactly one request reaches the client, one ERROR is
	// logged, and the status shows the pause for 15 minutes with the reason, and no node error.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1", "n2")
		remote.selectFault = func(string) error { return errMissingRight }
		remote.addFile("f.gz", "content\n")
		run := r.run(nil)
		settle(899 * time.Second)

		total := remote.selectCount("n1") + remote.selectCount("n2")
		if total != 1 || remote.getCount() != 0 {
			t.Fatalf("%d listings reached the client, %d downloads; want 1, 0", total, remote.getCount())
		}
		got := r.clusterReport(clusterA)
		if !got.PausedUntil.Equal(epoch.Add(15*time.Minute)) || got.PauseReason != "access rejected" {
			t.Fatalf("report = until %v reason %q", got.PausedUntil, got.PauseReason)
		}
		errorLogs := r.logs.AtLevel(slog.LevelError)
		if len(errorLogs) != 1 || errorLogs[0].Msg != "access rejected, cluster paused" || errorLogs[0].Attrs["cluster"] != clusterA {
			t.Fatalf("ERROR lines = %+v, want exactly one \"access rejected, cluster paused\" of %s", errorLogs, clusterA)
		}
		if text := fmt.Sprint(errorLogs[0].Attrs["error"]); !strings.Contains(text, "logcollectionservice2") || !strings.Contains(text, "Standard SERVICEABILITY") {
			t.Fatalf("the ERROR names %q, want the service and the hint about the roles", text)
		}
		if logs := r.logs.Find("listing failed"); len(logs) != 0 {
			t.Fatalf("%d \"listing failed\" lines: %+v", len(logs), logs)
		}
		report, err := r.store.Report(context.Background(), time.Now())
		if err != nil {
			t.Fatal(err)
		}
		for _, node := range report.Nodes {
			if node.Cluster == clusterA && node.Error != "" {
				t.Fatalf("node %s shows the error %q, want none", node.Node, node.Error)
			}
		}
		run.stop(t)
	})
}

func TestRun_LogCollectionDeniedAgainAfterThePause_PausesAgainWithOneErrorPerCycle(t *testing.T) {
	// Catches: a pause that does not repeat (the cluster would hammer the Publisher or never try
	// again), and more than one ERROR per cycle. The right is still missing after 15 minutes
	// (CUCM caches rights), so a second cycle ends with a second pause.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := r.addCluster(clusterA, nil, "n1", "n2")
		remote.selectFault = func(string) error { return errMissingRight }
		run := r.run(nil)
		settle(15*time.Minute + 30*time.Second)
		total := remote.selectCount("n1") + remote.selectCount("n2")
		if total != 2 {
			t.Fatalf("%d listings reached the client, want 2 (one per cycle)", total)
		}
		if got := len(r.logs.AtLevel(slog.LevelError)); got != 2 {
			t.Fatalf("%d ERROR lines, want 2 (one per pause)", got)
		}
		if logs := r.logs.Find("listing failed"); len(logs) != 0 {
			t.Fatalf("%d \"listing failed\" lines", len(logs))
		}
		run.stop(t)
	})
}

func TestServiceLogs_MissingRight_PausesTheClusterOnceNamingTheService(t *testing.T) {
	// Catches: the same fault from listNodeServiceLogs (the first call of a cycle) that is
	// handled as a node problem: no pause, a fallback to other nodes, and a WARN instead of the one
	// ERROR with the service.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := newLogsRemote(r, nil, topology("n1", "n2", "n3"))
		remote.answer = func(context.Context, string, []cucm.Node) (cucm.ServiceLogs, error) {
			return cucm.ServiceLogs{}, fmt.Errorf("%w: listNodeServiceLogs: not authorized to access logcollectionservice2, the CUCM user needs the role Standard SERVICEABILITY", cucm.ErrAuth)
		}
		run := r.runLogs(remote)
		settle(899 * time.Second)
		got := r.clusterReport(clusterA)
		if got.PauseReason != "access rejected" || !got.PausedUntil.Equal(epoch.Add(15*time.Minute)) {
			t.Fatalf("report = until %v reason %q", got.PausedUntil, got.PauseReason)
		}
		errorLogs := r.logs.AtLevel(slog.LevelError)
		if len(errorLogs) != 1 || errorLogs[0].Msg != "access rejected, cluster paused" ||
			!strings.Contains(fmt.Sprint(errorLogs[0].Attrs["error"]), "logcollectionservice2") {
			t.Fatalf("ERROR lines = %+v, want one pause line naming logcollectionservice2", errorLogs)
		}
		if asked := remote.askedVia(); !slices.Equal(asked, []string{""}) {
			t.Fatalf("asked %q during the pause, want only the Publisher once", asked)
		}
		run.stop(t)
	})
}
