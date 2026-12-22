package supervisor_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logcapture"
	"github.com/drmxxxxx/cucm-downloader/download/internal/supervisor"
)

// These tests observe the service-list check (one call to the Publisher for all nodes) through the
// calls the fake client sees and the warnings in the log. All names are invented.

const (
	textEmpty       = "service list empty, configured services not checked"
	textNotOffered  = "service not offered by the node"
	textUnavailable = "service list unavailable"
	textNamesNoNode = "service list names no node, ignored"
)

var errBoom = errors.New("boom")

// logCall is one ListServiceLogs call: who was asked and which nodes were handed over.
type logCall struct {
	Via   string
	Nodes []string
}

// logsRemote is an svRemote whose listNodeServiceLogs answers a test scripts.
type logsRemote struct {
	*svRemote
	callsMu sync.Mutex
	calls   []logCall
	answer  func(ctx context.Context, via string, nodes []cucm.Node) (cucm.ServiceLogs, error)
}

func (l *logsRemote) ListServiceLogs(ctx context.Context, via string, nodes []cucm.Node) (cucm.ServiceLogs, error) {
	names := make([]string, len(nodes))
	for index, node := range nodes {
		names[index] = node.Name
	}
	l.callsMu.Lock()
	l.calls = append(l.calls, logCall{Via: via, Nodes: names})
	script := l.answer
	l.callsMu.Unlock()
	return script(ctx, via, nodes)
}

func (l *logsRemote) asked() []logCall {
	l.callsMu.Lock()
	defer l.callsMu.Unlock()
	return slices.Clone(l.calls)
}

// askedVia returns who was asked, in order.
func (l *logsRemote) askedVia() []string {
	var via []string
	for _, call := range l.asked() {
		via = append(via, call.Via)
	}
	return via
}

// everyNodeOffers answers like the Publisher of a healthy cluster: all configured services on all nodes.
func everyNodeOffers(services ...string) func(context.Context, string, []cucm.Node) (cucm.ServiceLogs, error) {
	return func(_ context.Context, _ string, nodes []cucm.Node) (cucm.ServiceLogs, error) {
		logs := cucm.ServiceLogs{Nodes: map[string][]string{}}
		for _, node := range nodes {
			logs.Nodes[node.Name] = services
		}
		return logs, nil
	}
}

// topology is a node list: the first name is the Publisher, the others are Subscribers.
func topology(names ...string) []cucm.Node {
	nodes := make([]cucm.Node, len(names))
	for index, name := range names {
		nodes[index] = cucm.Node{Name: name, Usage: "Subscriber"}
	}
	nodes[0].Usage = cucm.UsagePublisher
	return nodes
}

// newLogsRemote registers cluster c1 with the given node list and returns its scripted client.
func newLogsRemote(r *svRig, mutate func(*config.Cluster), nodes []cucm.Node) *logsRemote {
	base := r.addCluster(clusterA, mutate)
	base.nodes = nodes
	return &logsRemote{svRemote: base, answer: everyNodeOffers(serviceN)}
}

func (r *svRig) runLogs(remote *logsRemote) *running {
	return r.run(func(d *supervisor.Deps) { d.Sync.Clusters[0].Remote = remote })
}

// warned returns the records of one message, and fails if one is not a warning of cluster c1.
func warned(t *testing.T, r *svRig, message string) []logcapture.Record {
	t.Helper()
	records := r.logs.Find(message)
	for _, record := range records {
		if record.Level.String() != "WARN" || record.Attrs["cluster"] != clusterA {
			t.Fatalf("%q was logged as %+v, want a WARN of cluster %s", message, record, clusterA)
		}
	}
	return records
}

// attrsOf returns one attribute of each record, in order of the log.
func attrsOf(records []logcapture.Record, key string) []string {
	var out []string
	for _, record := range records {
		out = append(out, fmt.Sprint(record.Attrs[key]))
	}
	return out
}

func requireNoWarning(t *testing.T, r *svRig, messages ...string) {
	t.Helper()
	for _, message := range messages {
		if found := r.logs.Find(message); len(found) != 0 {
			t.Fatalf("unexpected %q: %+v", message, found)
		}
	}
}

func TestServiceLogs_PublisherAnswers_OneCallForAllNodesAndNoCallToANode(t *testing.T) {
	// Catches: one call per node (the old shape: the Subscriber answers empty), a call that gets
	// only the started nodes instead of the whole list, a call that is sent to a node first, and a
	// fallback that runs although the Publisher answered.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := newLogsRemote(r, nil, topology("n1", "n2", "n3"))
		run := r.runLogs(remote)
		settle(5 * time.Second)
		want := []logCall{{Via: "", Nodes: []string{"n1", "n2", "n3"}}}
		if got := remote.asked(); !slices.EqualFunc(got, want, func(a, b logCall) bool { return a.Via == b.Via && slices.Equal(a.Nodes, b.Nodes) }) {
			t.Fatalf("calls = %+v, want %+v", got, want)
		}
		requireNoWarning(t, r, textEmpty, textNotOffered, textUnavailable, textNamesNoNode)
		run.stop(t)
	})
}

func TestServiceLogs_EmptyOrMissingEntry_GivesExactlyOneEmptyWarningAndNoServiceWarnings(t *testing.T) {
	// Catches: the empty-list warning twice, a warning per configured service for a node whose list is
	// empty (four noise lines for one cause), a missing entry that is treated differently from an
	// empty one, an inverted test, and a warning for the node that has services. n1 has an empty
	// list (the Subscriber shape), n2 has no entry, n3 offers everything.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := newLogsRemote(r, fourServices, topology("n1", "n2", "n3"))
		remote.answer = func(context.Context, string, []cucm.Node) (cucm.ServiceLogs, error) {
			return cucm.ServiceLogs{Nodes: map[string][]string{
				"n1": {}, "n3": {svcCM, svcCTI, svcTomcat, svcAudit},
			}}, nil
		}
		run := r.runLogs(remote)
		settle(5 * time.Second)
		if got, want := attrsOf(warned(t, r, textEmpty), "node"), []string{"n1", "n2"}; !slices.Equal(got, want) {
			t.Fatalf("empty warnings for %v, want %v", got, want)
		}
		requireNoWarning(t, r, textNotOffered, textUnavailable)
		run.stop(t)
	})
}

func TestServiceLogs_ServicesMissing_AreWarnedOncePerServiceInConfigurationOrder(t *testing.T) {
	// Catches: a warning for an offered service, a changed order (the order of the answer instead of
	// the configuration), a comparison that ignores case (the names are compared exactly), a service
	// warned twice, and a warning that names the wrong node. n1 offers Tomcat and CM in the other order.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := newLogsRemote(r, fourServices, topology("n1", "n2"))
		remote.answer = func(context.Context, string, []cucm.Node) (cucm.ServiceLogs, error) {
			return cucm.ServiceLogs{Nodes: map[string][]string{
				"n1": {svcTomcat, svcCM},
				"n2": {"cisco ctimanager", svcCTI, svcTomcat, svcAudit, svcCM},
			}}, nil
		}
		run := r.runLogs(remote)
		settle(5 * time.Second)
		records := warned(t, r, textNotOffered)
		if got, want := attrsOf(records, "service"), []string{svcCTI, svcAudit}; !slices.Equal(got, want) {
			t.Fatalf("services warned = %v, want %v", got, want)
		}
		if got, want := attrsOf(records, "node"), []string{"n1", "n1"}; !slices.Equal(got, want) {
			t.Fatalf("nodes warned = %v, want %v", got, want)
		}
		requireNoWarning(t, r, textEmpty, textUnavailable)
		run.stop(t)
	})
}

func TestServiceLogs_UnmatchedNames_AreWarnedInTheOrderOfTheAnswer(t *testing.T) {
	// Catches: blocks that match no node and are dropped without a word, and a name that is not
	// logged under the attribute name.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := newLogsRemote(r, nil, topology("n1"))
		remote.answer = func(context.Context, string, []cucm.Node) (cucm.ServiceLogs, error) {
			return cucm.ServiceLogs{
				Nodes:     map[string][]string{"n1": {serviceN}},
				Unmatched: []string{"ghost.example.test", "other"},
			}, nil
		}
		run := r.runLogs(remote)
		settle(5 * time.Second)
		if got, want := attrsOf(warned(t, r, textNamesNoNode), "name"), []string{"ghost.example.test", "other"}; !slices.Equal(got, want) {
			t.Fatalf("unmatched names warned = %v, want %v", got, want)
		}
		requireNoWarning(t, r, textEmpty, textNotOffered, textUnavailable)
		run.stop(t)
	})
}

func TestServiceLogs_PublisherCallFails_AsksEachOtherStartedNodeInOrderAndUsesOnlyItsOwnEntry(t *testing.T) {
	// Catches: a fallback that asks the Publisher node as well (it answers the same as the failed
	// call), one that asks in another order, one that takes entries of other nodes from a node's
	// answer (n2 lists empty entries for n1 and n3, which would add warnings), a missing
	// "unavailable" warning for the Publisher node, and one that forgets the error. n3 lacks
	// the configured service, which only its own answer says.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := newLogsRemote(r, nil, topology("n1", "n2", "n3"))
		remote.answer = func(_ context.Context, via string, _ []cucm.Node) (cucm.ServiceLogs, error) {
			switch via {
			case "":
				return cucm.ServiceLogs{}, errBoom
			case "n2":
				return cucm.ServiceLogs{Nodes: map[string][]string{"n2": {serviceN}, "n1": {}, "n3": {}}}, nil
			default:
				return cucm.ServiceLogs{Nodes: map[string][]string{"n3": {svcTomcat}, "n2": {}}}, nil
			}
		}
		run := r.runLogs(remote)
		settle(5 * time.Second)
		if got, want := remote.askedVia(), []string{"", "n2", "n3"}; !slices.Equal(got, want) {
			t.Fatalf("asked %q, want %q", got, want)
		}
		for _, call := range remote.asked() {
			if !slices.Equal(call.Nodes, []string{"n1", "n2", "n3"}) {
				t.Fatalf("call via %q got the nodes %v, want the whole list", call.Via, call.Nodes)
			}
		}
		unavailable := warned(t, r, textUnavailable)
		if got := attrsOf(unavailable, "node"); !slices.Equal(got, []string{"n1"}) || unavailable[0].Attrs["error"] != errBoom {
			t.Fatalf("unavailable warnings = %+v, want one for the Publisher node n1 with the Publisher's error", unavailable)
		}
		not := warned(t, r, textNotOffered)
		if len(not) != 1 || not[0].Attrs["node"] != "n3" || not[0].Attrs["service"] != serviceN {
			t.Fatalf("not-offered warnings = %+v, want only n3 without %s", not, serviceN)
		}
		requireNoWarning(t, r, textEmpty)
		run.stop(t)
	})
}

func TestServiceLogs_NodeCallFailsInTheFallback_WarnsForThatNodeAndAsksTheNext(t *testing.T) {
	// Catches: a failed node call that ends the check (the nodes behind it are never checked), one
	// that is swallowed without a warning, and a warning without the cause.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := newLogsRemote(r, nil, topology("n1", "n2", "n3"))
		errNode := errors.New("node 2 does not answer")
		remote.answer = func(_ context.Context, via string, _ []cucm.Node) (cucm.ServiceLogs, error) {
			switch via {
			case "":
				return cucm.ServiceLogs{}, errBoom
			case "n2":
				return cucm.ServiceLogs{}, errNode
			}
			return cucm.ServiceLogs{Nodes: map[string][]string{"n3": {}}}, nil
		}
		run := r.runLogs(remote)
		settle(5 * time.Second)
		if got, want := remote.askedVia(), []string{"", "n2", "n3"}; !slices.Equal(got, want) {
			t.Fatalf("asked %q, want %q", got, want)
		}
		unavailable := warned(t, r, textUnavailable)
		if len(unavailable) != 2 || unavailable[0].Attrs["node"] != "n1" || unavailable[0].Attrs["error"] != errBoom ||
			unavailable[1].Attrs["node"] != "n2" || unavailable[1].Attrs["error"] != errNode {
			t.Fatalf("unavailable warnings = %+v, want n1 with boom, then n2 with its error", unavailable)
		}
		if got := attrsOf(warned(t, r, textEmpty), "node"); !slices.Equal(got, []string{"n3"}) {
			t.Fatalf("empty warnings for %v, want n3 only", got)
		}
		run.stop(t)
	})
}

func TestServiceLogs_LoginRejected_PausesTheClusterAndNoNodeIsAsked(t *testing.T) {
	// Catches: a rejected login that is only logged (the next calls would lock the account),
	// a fallback after the rejected login, and a pause that is not the usual 15 minutes. The
	// Publisher rejects the login of the check at 0 s and again at 900 s.
	for _, c := range []struct {
		name  string
		where string
		via   []string
	}{
		{"publisher-call", "", []string{"", ""}},
		{"fallback-call", "n2", []string{"", "n2", "", "n2"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *svRig) {
				remote := newLogsRemote(r, nil, topology("n1", "n2", "n3"))
				remote.answer = func(_ context.Context, via string, _ []cucm.Node) (cucm.ServiceLogs, error) {
					switch {
					case via == c.where:
						return cucm.ServiceLogs{}, errLogin
					case via == "":
						return cucm.ServiceLogs{}, errBoom
					}
					return cucm.ServiceLogs{}, nil
				}
				run := r.runLogs(remote)
				settle(899 * time.Second)
				got := r.clusterReport(clusterA)
				if got.PauseReason != "access rejected" || !got.PausedUntil.Equal(epoch.Add(15*time.Minute)) {
					t.Fatalf("report = until %v reason %q, want the login pause until 15 min", got.PausedUntil, got.PauseReason)
				}
				if logs := r.logs.Find("access rejected, cluster paused"); len(logs) != 1 {
					t.Fatalf("%d pause logs, want 1", len(logs))
				}
				first := c.via[:len(c.via)/2]
				if got := remote.askedVia(); !slices.Equal(got, first) {
					t.Fatalf("asked %q during the pause, want %q (no call after the rejection)", got, first)
				}
				settle(2 * time.Second)
				if got := remote.askedVia(); !slices.Equal(got, c.via) {
					t.Fatalf("asked %q after the pause, want %q", got, c.via)
				}
				run.stop(t)
			})
		})
	}
}

func TestServiceLogs_ContextEnds_EndsTheCheckWithoutWarningOrFurtherCalls(t *testing.T) {
	// Catches: a cancelled call that is reported as "unavailable" (a shutdown fills the log with
	// warnings), a fallback that starts although the context is over (the error of the Publisher
	// call is not the context error, but the context ended), a node loop that does not look at the
	// context, and a check that blocks the shutdown. The failing call returns its own error.
	for _, c := range []struct {
		name     string
		blocks   string
		succeeds bool // the blocked call returns a good answer after the cancellation
		via      []string
	}{
		{"publisher-call", "", false, []string{""}},
		{"first-node-call", "n2", false, []string{"", "n2"}},
		{"between-node-calls", "n2", true, []string{"", "n2"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *svRig) {
				remote := newLogsRemote(r, nil, topology("n1", "n2", "n3"))
				remote.answer = func(ctx context.Context, via string, _ []cucm.Node) (cucm.ServiceLogs, error) {
					if via == c.blocks {
						<-ctx.Done()
						if c.succeeds {
							return cucm.ServiceLogs{Nodes: map[string][]string{via: {serviceN}}}, nil
						}
						return cucm.ServiceLogs{}, errBoom
					}
					return cucm.ServiceLogs{}, errBoom
				}
				run := r.runLogs(remote)
				settle(5 * time.Second)
				run.stop(t)
				if got := remote.askedVia(); !slices.Equal(got, c.via) {
					t.Fatalf("asked %q, want %q", got, c.via)
				}
				names := []string{textEmpty, textNotOffered, textNamesNoNode}
				if c.name == "publisher-call" {
					names = append(names, textUnavailable)
				}
				requireNoWarning(t, r, names...)
				if c.name != "publisher-call" {
					// Only the Publisher node got its warning, before the first node was asked.
					if got := attrsOf(r.logs.Find(textUnavailable), "node"); !slices.Equal(got, []string{"n1"}) {
						t.Fatalf("unavailable warnings for %v, want n1 only", got)
					}
				}
			})
		})
	}
}

func TestServiceLogs_NodesStayAndOneJoins_OnlyANewNodeIsCheckedAgain(t *testing.T) {
	// Catches: a check on every refresh (only started workers are checked), a refresh with new
	// nodes that checks nobody, a warning for a node that was already checked, and a call that
	// gets only the new node instead of the full list. Refreshes are at 0, 15 and 30 minutes.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := newLogsRemote(r, nil, topology("n1", "n2"))
		remote.answer = func(_ context.Context, _ string, nodes []cucm.Node) (cucm.ServiceLogs, error) {
			logs := cucm.ServiceLogs{Nodes: map[string][]string{}}
			for _, node := range nodes {
				logs.Nodes[node.Name] = nil // the Subscriber shape: one empty warning per checked node
			}
			return logs, nil
		}
		run := r.runLogs(remote)
		settle(5 * time.Second)
		if got := len(remote.asked()); got != 1 {
			t.Fatalf("%d calls at the start, want 1", got)
		}
		settle(15 * time.Minute) // second refresh, same nodes
		if got := len(r.remotes[clusterA].listNodeTimes()); got != 2 {
			t.Fatalf("%d node list refreshes, want 2 (the premise of the test)", got)
		}
		if got := len(remote.asked()); got != 1 {
			t.Fatalf("%d calls after a refresh with the same nodes, want still 1", got)
		}
		remote.setNodes("n1", "n2", "n3")
		settle(15 * time.Minute) // third refresh, n3 joins
		calls := remote.asked()
		if len(calls) != 2 || calls[1].Via != "" || !slices.Equal(calls[1].Nodes, []string{"n1", "n2", "n3"}) {
			t.Fatalf("calls = %+v, want a second Publisher call with the full list", calls)
		}
		if got, want := attrsOf(warned(t, r, textEmpty), "node"), []string{"n1", "n2", "n3"}; !slices.Equal(got, want) {
			t.Fatalf("empty warnings for %v, want %v (each node once)", got, want)
		}
		run.stop(t)
	})
}

func TestServiceLogs_NodeLeavesAndReturns_IsCheckedAgainWhenItsWorkerStartsAgain(t *testing.T) {
	// Catches: a record of checked nodes that outlives the worker, so that a returning node (a new
	// worker) is never looked at again. Refreshes are at 0, 15 and 30 minutes.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := newLogsRemote(r, nil, topology("n1", "n2"))
		remote.answer = func(_ context.Context, _ string, nodes []cucm.Node) (cucm.ServiceLogs, error) {
			return cucm.ServiceLogs{Nodes: map[string][]string{}}, nil
		}
		run := r.runLogs(remote)
		settle(5 * time.Second)
		remote.setNodes("n1")
		settle(15 * time.Minute)
		if got := len(remote.asked()); got != 1 {
			t.Fatalf("%d calls after n2 left, want 1", got)
		}
		remote.setNodes("n1", "n2")
		settle(15 * time.Minute)
		if len(remote.asked()) != 2 {
			t.Fatalf("%d calls after n2 returned, want 2", len(remote.asked()))
		}
		if got, want := attrsOf(warned(t, r, textEmpty), "node"), []string{"n1", "n2", "n2"}; !slices.Equal(got, want) {
			t.Fatalf("empty warnings for %v, want %v", got, want)
		}
		run.stop(t)
	})
}

func TestServiceLogs_WorkerRestartsAfterAFault_DoesNotCheckAgain(t *testing.T) {
	// Catches: a check inside the worker loop (a restart inside superviseNode makes no new
	// check). n1 panics at every start, so its worker starts at 0, 60 and 120 s.
	inBubble(t, func(t *testing.T, r *svRig) {
		remote := newLogsRemote(r, nil, topology("n1", "n2"))
		remote.selectPanic = func(node string) bool { return node == "n1" }
		run := r.runLogs(remote)
		settle(130 * time.Second)
		requireTimes(t, "starts of the failing node", remote.selectAt("n1"), 0, 60, 120)
		if got := len(remote.asked()); got != 1 {
			t.Fatalf("%d service list calls, want 1 for the whole run", got)
		}
		run.stop(t)
	})
}

func TestServiceLogs_PublisherCallPanics_RestartsTheClusterAfterAMinuteAndNotTheOthers(t *testing.T) {
	// Catches: a crash inside the check that ends the process or the other cluster, and a
	// cluster that is never restarted. The Publisher call of c1 panics at every start: 0, 60, 120 s.
	inBubble(t, func(t *testing.T, r *svRig) {
		failing := r.addCluster(clusterA, nil, "n1")
		failing.servicePanic = func(via string) bool { return via == "" }
		healthy := r.addCluster(clusterB, nil, "m1")
		run := r.run(nil)
		settle(130 * time.Second)
		requireTimes(t, "Publisher calls of the failing cluster", failing.serviceTimes(""), 0, 60, 120)
		requireTimes(t, "Publisher calls of the healthy cluster", healthy.serviceTimes(""), 0)
		failures := r.logs.Find("cluster worker failed, restarting")
		if len(failures) != 3 || failures[0].Attrs["cluster"] != clusterA || fmt.Sprint(failures[0].Attrs["error"]) != "panic: ListServiceLogs exploded" {
			t.Fatalf("failure logs = %+v", failures)
		}
		run.stop(t)
	})
}
