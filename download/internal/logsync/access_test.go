package logsync_test

import (
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// A missing right (the role Standard SERVICEABILITY) comes back as ErrAuth, like a rejected login. It
// says nothing about the node, so the listing returns it at once: no node status, no log line, no
// retry.

var errMissingRight = fmt.Errorf("%w: selectLogFiles: not authorized to access logcollectionservice2, the CUCM user needs the role Standard SERVICEABILITY", cucm.ErrAuth)

// nodeReport returns the report row of a node of cluster c1.
func nodeReport(t *testing.T, r *rig, name string) state.NodeReport {
	t.Helper()
	for _, node := range r.report().Nodes {
		if node.Cluster == cluster1 && node.Node == name {
			return node
		}
	}
	t.Fatalf("no report row for node %s", name)
	return state.NodeReport{}
}

func TestRunNode_AccessRejectedAfterAGoodListing_LeavesTheNodeStateAndLogsNothing(t *testing.T) {
	// Catches: the node recorded as unreachable for a missing right (the real run showed
	// reachable=false for both nodes), a "listing failed" log line per node and service (every
	// cycle), a retry that is scheduled for the rejected listing, and a worker that does not stop.
	for _, c := range []struct {
		name string
		err  error
	}{{"missing-right-fault", errMissingRight}, {"http-401", errLogin}} {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, nil, func(t *testing.T, r *rig) {
				r.remote.listErr = func(call int) error {
					if call >= 2 {
						return c.err
					}
					return nil
				}
				w := start(r.syncer(nil), "n1")
				settle(5 * time.Second) // listing 1 succeeds at 0 s and records the node as reachable
				if node := nodeReport(t, r, "n1"); !node.Reachable || node.Error != "" {
					t.Fatalf("node after the good listing: reachable=%v error=%q", node.Reachable, node.Error)
				}
				settle(60 * time.Second) // listing 2 at 60 s is rejected
				if err := w.wait(); !errors.Is(err, cucm.ErrAuth) {
					t.Fatalf("RunNode = %v, want an error wrapping ErrAuth", err)
				}
				if node := nodeReport(t, r, "n1"); !node.Reachable || node.Error != "" {
					t.Fatalf("node after the rejection: reachable=%v error=%q, want it untouched", node.Reachable, node.Error)
				}
				if logs := r.logs.Find("listing failed"); len(logs) != 0 {
					t.Fatalf("%d \"listing failed\" lines: %+v", len(logs), logs)
				}
				if logs := r.logs.AtLevel(slog.LevelError); len(logs) != 0 {
					t.Fatalf("%d ERROR lines: %+v (the pause of the supervisor is the one signal)", len(logs), logs)
				}
				settle(2 * time.Hour)
				if got := len(r.remote.listCalls()); got != 2 {
					t.Fatalf("%d listings, want 2 (no retry after the rejection)", got)
				}
			})
		})
	}
}

func TestRunNode_AccessRejectedByTheFirstListing_RecordsNoStatusAndReturnsErrAuth(t *testing.T) {
	// Catches: the same defect on the very first call, which goes through the auth guard: a status
	// row with the error text, and a log line, before the cluster is paused.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		before := nodeReport(t, r, "n1")
		r.remote.listErr = func(int) error { return errMissingRight }
		w := start(r.syncer(nil), "n1")
		err := w.wait()
		if !errors.Is(err, cucm.ErrAuth) || err.Error() != errMissingRight.Error() {
			t.Fatalf("RunNode = %v, want the unchanged access error", err)
		}
		if after := nodeReport(t, r, "n1"); after.Reachable != before.Reachable || after.Error != "" {
			t.Fatalf("node before %+v, after reachable=%v error=%q; want no status recorded", before, after.Reachable, after.Error)
		}
		if logs := r.logs.Find("listing failed"); len(logs) != 0 {
			t.Fatalf("%d \"listing failed\" lines: %+v", len(logs), logs)
		}
		if got := len(r.remote.listCalls()); got != 1 {
			t.Fatalf("%d listings, want 1", got)
		}
	})
}

func TestRunNode_OtherListingFailures_StillMarkTheNodeUnreachableLogAndRetry(t *testing.T) {
	// Catches: the ErrAuth shortcut that swallows other errors too (a node problem would then be
	// invisible): each other error must still record reachable=false with its text, log
	// "listing failed" once at the usual level and retry the listing.
	for _, c := range []struct {
		name  string
		err   error
		level slog.Level
	}{
		{"unavailable", fmt.Errorf("%w: refused", cucm.ErrUnavailable), slog.LevelWarn},
		{"throttled", fmt.Errorf("%w: status 503", cucm.ErrThrottled), slog.LevelWarn},
		{"protocol", fmt.Errorf("%w: fault: Internal error 42", cucm.ErrProtocol), slog.LevelError},
	} {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, nil, func(t *testing.T, r *rig) {
				r.remote.listErr = func(call int) error {
					if call == 2 {
						return c.err
					}
					return nil
				}
				w := start(r.syncer(nil), "n1")
				settle(65 * time.Second) // listing 2 at 60 s fails
				node := nodeReport(t, r, "n1")
				if node.Reachable || node.Error != c.err.Error() {
					t.Fatalf("node: reachable=%v error=%q, want unreachable with %q", node.Reachable, node.Error, c.err.Error())
				}
				logs := r.logs.Find("listing failed")
				if len(logs) != 1 || logs[0].Level != c.level {
					t.Fatalf("\"listing failed\" lines = %+v, want one at %s", logs, c.level)
				}
				settle(30 * time.Second) // the retry at 90 s
				if got := len(r.remote.listCalls()); got != 3 {
					t.Fatalf("%d listings, want 3 (the failed listing is retried)", got)
				}
				if err := w.stop(t); err != nil {
					t.Fatalf("RunNode = %v, want nil on cancellation", err)
				}
			})
		})
	}
}
