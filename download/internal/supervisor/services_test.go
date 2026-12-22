package supervisor_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
	"github.com/drmxxxxx/cucm-downloader/download/internal/supervisor"
)

// These tests run the supervisor against a fake CUCM client whose AST answers a test scripts. The
// decisions which services are skipped and stored, and who is asked for the node list, are observed
// through the calls the client sees, the listings of the node workers, the database and the log.

const (
	svcCM     = "Cisco CallManager"
	svcCTI    = "Cisco CTIManager"
	svcTomcat = "Cisco Tomcat"
	svcAudit  = "Cisco Audit Logs"
	node1     = "n1"
)

// astRemote is an svRemote whose node list and service states a test scripts. Every call is recorded.
type astRemote struct {
	*svRemote
	mu       sync.Mutex
	nodeVia  []string
	stateVia []string
	stateFor [][]string
	selects  map[string]int
	nodes    func(via string) ([]cucm.Node, error)
	states   func(via string, nodes []cucm.Node) (cucm.ServiceStates, error)
	offered  []string
}

func (a *astRemote) ListNodes(_ context.Context, via string) ([]cucm.Node, error) {
	a.mu.Lock()
	a.nodeVia = append(a.nodeVia, via)
	script := a.nodes
	a.mu.Unlock()
	return script(via)
}

func (a *astRemote) ListServiceStates(_ context.Context, via string, nodes []cucm.Node) (cucm.ServiceStates, error) {
	a.mu.Lock()
	a.stateVia = append(a.stateVia, via)
	names := make([]string, len(nodes))
	for index, node := range nodes {
		names[index] = node.Name
	}
	a.stateFor = append(a.stateFor, names)
	script := a.states
	a.mu.Unlock()
	return script(via, nodes)
}

func (a *astRemote) ListServiceLogs(_ context.Context, _ string, nodes []cucm.Node) (cucm.ServiceLogs, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	offered := []string{svcCM, svcCTI, svcTomcat, svcAudit}
	if a.offered != nil {
		offered = a.offered
	}
	logs := cucm.ServiceLogs{Nodes: make(map[string][]string, len(nodes))}
	for _, node := range nodes {
		logs.Nodes[node.Name] = offered
	}
	return logs, nil
}

func (a *astRemote) SelectLogFiles(ctx context.Context, node, service string, w *cucm.TimeWindow) ([]cucm.RemoteFile, error) {
	a.mu.Lock()
	a.selects[node+"/"+service]++
	a.mu.Unlock()
	return a.svRemote.SelectLogFiles(ctx, node, service, w)
}

func (a *astRemote) listed(node, service string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.selects[node+"/"+service]
}

func (a *astRemote) setStates(script func(string, []cucm.Node) (cucm.ServiceStates, error)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.states = script
}

func (a *astRemote) setNodes(script func(string) ([]cucm.Node, error)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.nodes = script
}

func (a *astRemote) calls() (nodeVia, stateVia []string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.nodeVia), slices.Clone(a.stateVia)
}

// fourServices configures the two services that AST knows, one with a name that AST does not know,
// and Cisco CTIManager.
func fourServices(c *config.Cluster) {
	c.Services = []config.Service{
		{Name: svcCM, ListInterval: time.Minute, Priority: 1},
		{Name: svcCTI, ListInterval: time.Minute, Priority: 2},
		{Name: svcTomcat, ListInterval: time.Minute, Priority: 3},
		{Name: svcAudit, ListInterval: time.Minute, Priority: 4},
	}
}

func clusterNodes(names ...string) []cucm.Node {
	out := make([]cucm.Node, len(names))
	for index, name := range names {
		out[index] = cucm.Node{Name: name, Usage: "Subscriber"}
	}
	return out
}

// newAST registers a cluster c1 with the four services and the given nodes, answers the node list
// from the Publisher, and returns the scripted client. Its AST states are the given hosts.
func newAST(r *svRig, hosts map[string]cucm.HostServices, nodes ...string) *astRemote {
	r.addCluster(clusterA, fourServices, nodes...)
	ast := &astRemote{svRemote: r.remotes[clusterA], selects: map[string]int{}}
	ast.nodes = func(via string) ([]cucm.Node, error) {
		if via != "" {
			return nil, errNoFallback
		}
		return clusterNodes(nodes...), nil
	}
	ast.states = answer(hosts)
	return ast
}

func answer(hosts map[string]cucm.HostServices) func(string, []cucm.Node) (cucm.ServiceStates, error) {
	return func(string, []cucm.Node) (cucm.ServiceStates, error) {
		return cucm.ServiceStates{Hosts: hosts}, nil
	}
}

func current(services map[string]int) cucm.HostServices { return cucm.HostServices{Services: services} }

func (r *svRig) runAST(ast *astRemote) *running {
	return r.run(func(d *supervisor.Deps) { d.Sync.Clusters[0].Remote = ast })
}

func reportNode(t *testing.T, r *svRig, cluster, node string) state.NodeReport {
	t.Helper()
	report, err := r.store.Report(context.Background(), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range report.Nodes {
		if n.Cluster == cluster && n.Node == node {
			return n
		}
	}
	t.Fatalf("node %s/%s is not in the report", cluster, node)
	return state.NodeReport{}
}

func TestRun_ServiceSkip_OnlyServiceStatus2StopsTheListing(t *testing.T) {
	// Catches: a skip for any status other than exactly 2 (a stopped service still holds its last
	// logs: 0 down, 3 stopping, 4 starting and 5 down by admin must be listed), a status 2 that does
	// not skip, and a status that is stored wrongly. The other services of the node are always listed.
	for status := 0; status <= 5; status++ {
		t.Run(fmt.Sprintf("status-%d", status), func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *svRig) {
				ast := newAST(r, map[string]cucm.HostServices{node1: current(map[string]int{svcCM: status})}, node1)
				run := r.runAST(ast)
				settle(5 * time.Second)
				if listed := ast.listed(node1, svcCM) > 0; listed != (status != 2) {
					t.Errorf("status %d: CallManager listed = %v, want %v", status, listed, status != 2)
				}
				for _, other := range []string{svcCTI, svcTomcat, svcAudit} {
					if ast.listed(node1, other) == 0 {
						t.Errorf("status %d: %s was not listed", status, other)
					}
				}
				got := reportNode(t, r, clusterA, node1)
				if want := []state.ServiceState{{Name: svcCM, Status: status}}; !slices.Equal(got.Services, want) {
					t.Errorf("stored services = %+v, want %+v", got.Services, want)
				}
				run.stop(t)
			})
		})
	}
}

func TestRun_ServiceSkip_EveryTableServiceIsSkippedOnItsOwnNameOnly(t *testing.T) {
	// Catches: a table that maps a name to the wrong AST service (CTIManager read from the
	// CallManager entry), and a skip that hits the neighbours. Each of the three AST services in turn
	// is the only one that is not activated.
	for _, service := range []string{svcCM, svcCTI, svcTomcat} {
		t.Run(service, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *svRig) {
				services := map[string]int{svcCM: 1, svcCTI: 1, svcTomcat: 1}
				services[service] = 2
				ast := newAST(r, map[string]cucm.HostServices{node1: current(services)}, node1)
				run := r.runAST(ast)
				settle(5 * time.Second)
				for _, other := range []string{svcCM, svcCTI, svcTomcat, svcAudit} {
					if listed := ast.listed(node1, other) > 0; listed != (other != service) {
						t.Errorf("%s: listed = %v, want %v", other, listed, other != service)
					}
				}
				run.stop(t)
			})
		})
	}
}

func TestRun_ServiceSkip_SimilarAstNamesNeverSkipAConfiguredService(t *testing.T) {
	// Catches: a prefix, substring or case-insensitive match of the AST name: "Cisco AXL
	// Tomcat", "Cisco SSOSP Tomcat", "Cisco UDS Tomcat" and "Cisco Tomcat Stats Servlet" with status
	// 2 must not skip "Cisco Tomcat", "Cisco CallManager Admin" must not skip "Cisco CallManager",
	// and "Cisco Audit Logs" has no AST service and is never skipped, even if AST names it. None of
	// these is an exact entry, so nothing is stored either.
	inBubble(t, func(t *testing.T, r *svRig) {
		similar := map[string]int{
			"Cisco AXL Tomcat": 2, "Cisco SSOSP Tomcat": 2, "Cisco UDS Tomcat": 2, "Cisco Tomcat Stats Servlet": 2,
			"Cisco CallManager Admin": 2, "cisco tomcat": 2, "Cisco Tomcat ": 2, "Cisco CTIManager Extra": 2, svcAudit: 2,
		}
		ast := newAST(r, map[string]cucm.HostServices{node1: current(similar)}, node1)
		run := r.runAST(ast)
		settle(5 * time.Second)
		for _, service := range []string{svcCM, svcCTI, svcTomcat, svcAudit} {
			if ast.listed(node1, service) == 0 {
				t.Errorf("%s was skipped because of a similar AST name", service)
			}
		}
		if got := reportNode(t, r, clusterA, node1); len(got.Services) != 0 || got.ServicesError != "" {
			t.Errorf("stored services %+v error %q, want none (no exact entry)", got.Services, got.ServicesError)
		}
		run.stop(t)
	})
}

func TestRun_ServiceSkip_ExactEntryCountsEvenNextToSimilarOnes(t *testing.T) {
	// Catches: a lookup that takes the wrong one of several similar names: with the exact entries at
	// status 1 and every similar name at status 2, nothing is skipped and the stored states are the
	// exact entries, in the order of the report (by name).
	inBubble(t, func(t *testing.T, r *svRig) {
		services := map[string]int{
			"Cisco AXL Tomcat": 2, "Cisco UDS Tomcat": 2, "Cisco CallManager Admin": 2,
			svcTomcat: 1, svcCM: 4,
		}
		ast := newAST(r, map[string]cucm.HostServices{node1: current(services)}, node1)
		run := r.runAST(ast)
		settle(5 * time.Second)
		for _, service := range []string{svcCM, svcCTI, svcTomcat, svcAudit} {
			if ast.listed(node1, service) == 0 {
				t.Errorf("%s was not listed", service)
			}
		}
		want := []state.ServiceState{{Name: svcCM, Status: 4}, {Name: svcTomcat, Status: 1}}
		if got := reportNode(t, r, clusterA, node1); !slices.Equal(got.Services, want) {
			t.Errorf("stored services = %+v, want %+v", got.Services, want)
		}
		run.stop(t)
	})
}

func TestRun_ServiceSkip_AServiceTheNodeDoesNotReport_IsListedAndNotStored(t *testing.T) {
	// Catches: a configured service without an AST entry that is skipped or stored as status 0.
	inBubble(t, func(t *testing.T, r *svRig) {
		ast := newAST(r, map[string]cucm.HostServices{node1: current(map[string]int{svcTomcat: 2})}, node1)
		run := r.runAST(ast)
		settle(5 * time.Second)
		if ast.listed(node1, svcCM) == 0 || ast.listed(node1, svcCTI) == 0 || ast.listed(node1, svcTomcat) != 0 {
			t.Errorf("listings CM %d CTI %d Tomcat %d, want the first two and not the third",
				ast.listed(node1, svcCM), ast.listed(node1, svcCTI), ast.listed(node1, svcTomcat))
		}
		want := []state.ServiceState{{Name: svcTomcat, Status: 2}}
		if got := reportNode(t, r, clusterA, node1); !slices.Equal(got.Services, want) {
			t.Errorf("stored services = %+v, want %+v", got.Services, want)
		}
		run.stop(t)
	})
}

func TestRun_ServiceSkip_NoCurrentData_ListsEveryServiceAndRecordsWhy(t *testing.T) {
	// Catches: a skip on stale or missing data (skip only where AST currently reports status 2). Every
	// way to have no data must list all four services: the top codes 14 and 10 (ErrUnavailable), any
	// other error, a Host with return code 16 (even if a buggy client left a status 2 in it), and a
	// node with no Host entry. The reason is stored for status, with the check time.
	unavailable := func(code int) error { return fmt.Errorf("%w: AST return code %d", cucm.ErrUnavailable, code) }
	cases := []struct {
		name    string
		script  func(string, []cucm.Node) (cucm.ServiceStates, error)
		message string
	}{
		{"top-code-14", func(string, []cucm.Node) (cucm.ServiceStates, error) { return cucm.ServiceStates{}, unavailable(14) },
			"cucm: unavailable: AST return code 14"},
		{"top-code-10", func(string, []cucm.Node) (cucm.ServiceStates, error) { return cucm.ServiceStates{}, unavailable(10) },
			"cucm: unavailable: AST return code 10"},
		{"plain-error", func(string, []cucm.Node) (cucm.ServiceStates, error) {
			return cucm.ServiceStates{}, errors.New("boom")
		}, "boom"},
		{"error-together-with-a-host-that-says-2", func(string, []cucm.Node) (cucm.ServiceStates, error) {
			return cucm.ServiceStates{Hosts: map[string]cucm.HostServices{node1: current(map[string]int{svcCM: 2})}}, errors.New("boom")
		}, "boom"},
		{"host-code-16", answer(map[string]cucm.HostServices{node1: {ReturnCode: 16, Services: map[string]int{svcCM: 2}}}),
			"AST host return code 16"},
		{"host-code-1", answer(map[string]cucm.HostServices{node1: {ReturnCode: 1}}), "AST host return code 1"},
		{"no-host-entry", answer(map[string]cucm.HostServices{"other": current(map[string]int{svcCM: 2})}),
			"AST gave no entry for the node"},
		{"no-hosts-at-all", answer(nil), "AST gave no entry for the node"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *svRig) {
				ast := newAST(r, nil, node1)
				ast.states = c.script
				run := r.runAST(ast)
				settle(5 * time.Second)
				for _, service := range []string{svcCM, svcCTI, svcTomcat, svcAudit} {
					if ast.listed(node1, service) == 0 {
						t.Errorf("%s was not listed without current data", service)
					}
				}
				got := reportNode(t, r, clusterA, node1)
				if got.ServicesError != c.message || !got.ServicesCheckedAt.Equal(epoch) || len(got.Services) != 0 {
					t.Errorf("error %q checked %v services %+v; want %q at %v and no services",
						got.ServicesError, got.ServicesCheckedAt, got.Services, c.message, epoch)
				}
				run.stop(t)
			})
		})
	}
}

func TestRun_ServiceSkip_DataThatIsLost_EndsTheSkipAndKeepsTheStoredStates(t *testing.T) {
	// Catches: a skip that outlives its data (the service stays unlisted although AST no longer says
	// it is not activated), stored states that are wiped by a check without data, and the INFO
	// lines of the change. First refresh at 0: CallManager is not activated. Second at 900 s: the
	// Host answers code 16.
	inBubble(t, func(t *testing.T, r *svRig) {
		ast := newAST(r, map[string]cucm.HostServices{node1: current(map[string]int{svcCM: 2})}, node1)
		run := r.runAST(ast)
		settle(800 * time.Second)
		if ast.listed(node1, svcCM) != 0 {
			t.Fatalf("CallManager was listed %d times while not activated", ast.listed(node1, svcCM))
		}
		if got := len(r.logs.Find("service not activated on the node, not listed")); got != 1 {
			t.Fatalf("%d INFO lines for the skip, want exactly 1 with no change in between", got)
		}
		ast.setStates(answer(map[string]cucm.HostServices{node1: {ReturnCode: 16}}))
		settle(200 * time.Second) // the refresh at 900 s
		if ast.listed(node1, svcCM) == 0 {
			t.Error("CallManager is still not listed after the host lost its data")
		}
		again := r.logs.Find("service listed again")
		if len(again) != 1 || again[0].Attrs["service"] != svcCM || again[0].Attrs["node"] != node1 {
			t.Errorf("listed-again logs = %+v", again)
		}
		got := reportNode(t, r, clusterA, node1)
		if want := []state.ServiceState{{Name: svcCM, Status: 2}}; !slices.Equal(got.Services, want) || got.ServicesError != "AST host return code 16" {
			t.Errorf("services %+v error %q; want the old state and the code 16 cause", got.Services, got.ServicesError)
		}
		if !got.ServicesCheckedAt.Equal(epoch.Add(900 * time.Second)) {
			t.Errorf("checked at %v, want 900 s", got.ServicesCheckedAt)
		}
		run.stop(t)
	})
}

func TestRun_ServiceSkip_HostWithoutData_AffectsOnlyThatNode(t *testing.T) {
	// Catches: a Host code 16 that is treated as "no data for the whole answer" (only that host
	// has no data) and a skip or a stored state that leaks between nodes. At 0 both nodes have
	// CallManager up (1). At 900 s n1 has code 16 and n2 reports status 2.
	inBubble(t, func(t *testing.T, r *svRig) {
		both := map[string]cucm.HostServices{node1: current(map[string]int{svcCM: 1}), "n2": current(map[string]int{svcCM: 1})}
		ast := newAST(r, both, node1, "n2")
		run := r.runAST(ast)
		settle(800 * time.Second)
		ast.setStates(answer(map[string]cucm.HostServices{
			node1: {ReturnCode: 16},
			"n2":  current(map[string]int{svcCM: 2}),
		}))
		settle(105 * time.Second) // the refresh at 900 s is done
		before1, before2 := ast.listed(node1, svcCM), ast.listed("n2", svcCM)
		settle(600 * time.Second)
		if ast.listed(node1, svcCM) <= before1 {
			t.Error("n1 stopped listing although its Host only lost its data")
		}
		if got := ast.listed("n2", svcCM); got != before2 {
			t.Errorf("n2 listed CallManager %d more times after status 2", got-before2)
		}
		n1, n2 := reportNode(t, r, clusterA, node1), reportNode(t, r, clusterA, "n2")
		if !slices.Equal(n1.Services, []state.ServiceState{{Name: svcCM, Status: 1}}) || n1.ServicesError != "AST host return code 16" {
			t.Errorf("n1: services %+v error %q; want the old state and the cause", n1.Services, n1.ServicesError)
		}
		if !slices.Equal(n2.Services, []state.ServiceState{{Name: svcCM, Status: 2}}) || n2.ServicesError != "" {
			t.Errorf("n2: services %+v error %q; want the new state and no error", n2.Services, n2.ServicesError)
		}
		run.stop(t)
	})
}

func TestRun_UnmatchedHost_IsWarnedPerHostAndNeverStored(t *testing.T) {
	// Catches: an AST host without a node that is dropped silently, one warning for several hosts,
	// a wrong attribute, and a service state that is stored for a name that is no node.
	inBubble(t, func(t *testing.T, r *svRig) {
		ast := newAST(r, nil, node1)
		ast.states = func(string, []cucm.Node) (cucm.ServiceStates, error) {
			return cucm.ServiceStates{
				Hosts:     map[string]cucm.HostServices{node1: current(map[string]int{svcTomcat: 1})},
				Unmatched: []string{"ghost1", "ghost2"},
			}, nil
		}
		run := r.runAST(ast)
		settle(5 * time.Second)
		warnings := r.logs.Find("AST host matches no node, its services are ignored")
		var hosts []string
		for _, warning := range warnings {
			if warning.Level.String() != "WARN" || warning.Attrs["cluster"] != clusterA {
				t.Errorf("warning = %+v", warning)
			}
			hosts = append(hosts, fmt.Sprint(warning.Attrs["host"]))
		}
		if !slices.Equal(hosts, []string{"ghost1", "ghost2"}) {
			t.Errorf("warned about %v, want [ghost1 ghost2]", hosts)
		}
		report, err := r.store.Report(context.Background(), time.Now())
		if err != nil || len(report.Nodes) != 1 {
			t.Fatalf("report nodes = %+v, %v", report.Nodes, err)
		}
		run.stop(t)
	})
}

func TestRun_ServicesCallFails_TheTopologyStaysFreshAndIsNotRetriedEarly(t *testing.T) {
	// Catches: a services failure that makes the topology stale, one that triggers the
	// one-minute retry of a failed node list, and a missing WARN. The node list works every time and
	// the services call fails every time: ListNodes at 0 and 900 s only.
	inBubble(t, func(t *testing.T, r *svRig) {
		ast := newAST(r, nil, node1)
		ast.states = func(string, []cucm.Node) (cucm.ServiceStates, error) {
			return cucm.ServiceStates{}, fmt.Errorf("%w: AST return code 14", cucm.ErrUnavailable)
		}
		run := r.runAST(ast)
		settle(950 * time.Second)
		nodeVia, stateVia := ast.calls()
		if !slices.Equal(nodeVia, []string{"", ""}) || !slices.Equal(stateVia, []string{"", ""}) {
			t.Fatalf("node list calls %q, services calls %q; want two of each, both to the Publisher", nodeVia, stateVia)
		}
		if got := r.clusterReport(clusterA); got.TopologyError != "" || !got.TopologyAt.Equal(epoch.Add(900*time.Second)) {
			t.Fatalf("topology at %v error %q; want fresh at 900 s", got.TopologyAt, got.TopologyError)
		}
		if got := len(r.logs.Find("service states not refreshed, every service is listed")); got != 2 {
			t.Fatalf("%d warnings, want 2", got)
		}
		run.stop(t)
	})
}

func TestRun_LoginRejectedByTheServicesCall_PausesTheCluster(t *testing.T) {
	// Catches: a rejected login on getServiceInfoRequest that is only logged (the account is then hit
	// again by every refresh and by the node workers), and a wrong pause length.
	inBubble(t, func(t *testing.T, r *svRig) {
		ast := newAST(r, nil, node1)
		ast.states = func(string, []cucm.Node) (cucm.ServiceStates, error) {
			return cucm.ServiceStates{}, errLogin
		}
		run := r.runAST(ast)
		settle(10 * time.Second)
		got := r.clusterReport(clusterA)
		if !got.PausedUntil.Equal(epoch.Add(15*time.Minute)) || got.PauseReason != "access rejected" {
			t.Fatalf("report = until %v reason %q", got.PausedUntil, got.PauseReason)
		}
		run.stop(t)
	})
}

// fallbackScript says how one node answers the node list.
type fallbackScript struct {
	err   error
	empty bool
}

func scriptedNodes(publisher fallbackScript, others map[string]fallbackScript) func(string) ([]cucm.Node, error) {
	return func(via string) ([]cucm.Node, error) {
		script := publisher
		if via != "" {
			script = others[via]
		}
		switch {
		case script.err != nil:
			return nil, script.err
		case script.empty:
			return nil, nil
		default:
			return []cucm.Node{{Name: node1, Usage: cucm.UsagePublisher}, {Name: "n2", Usage: "Subscriber"}, {Name: "n3", Usage: "Subscriber"}}, nil
		}
	}
}

func seedStored(t *testing.T, r *svRig, nodes ...state.NodeInfo) {
	t.Helper()
	if err := r.store.ReplaceNodes(context.Background(), clusterA, nodes, time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
}

var storedThree = []state.NodeInfo{
	{Name: node1, Usage: cucm.UsagePublisher}, {Name: "n2", Usage: "Subscriber"}, {Name: "n3", Usage: "Subscriber"},
}

func TestRun_NodeListFallback_AsksThePublisherFirstThenStoredNodesInNameOrderAndStopsAtTheFirstAnswer(t *testing.T) {
	// Catches: the node list fallback: no fallback at all, a fallback that asks the Publisher
	// again or asks the stored Publisher-usage node n1, one that asks in another order than by name,
	// one that goes on after an answer, one that asks all nodes at once, a services call that goes to
	// the wrong node (it must go to the node that answered), and a topology that stays stale after a
	// fallback answer. The stored nodes are seeded out of order on purpose: z9, n1 (Publisher), m5, n2.
	publisherDown := fmt.Errorf("%w: publisher refused", cucm.ErrUnavailable)
	failure := func(name string) fallbackScript {
		return fallbackScript{err: fmt.Errorf("%w: %s refused", cucm.ErrUnavailable, name)}
	}
	cases := []struct {
		name       string
		publisher  fallbackScript
		others     map[string]fallbackScript
		wantNodes  []string
		wantStates []string
	}{
		{"publisher-answers", fallbackScript{}, nil, []string{""}, []string{""}},
		{"first-fallback-answers", fallbackScript{err: publisherDown}, map[string]fallbackScript{}, []string{"", "m5"}, []string{"m5"}},
		{"second-fallback-answers", fallbackScript{err: publisherDown},
			map[string]fallbackScript{"m5": failure("m5")}, []string{"", "m5", "n2"}, []string{"n2"}},
		{"empty-answer-of-a-fallback-counts-as-failure", fallbackScript{err: publisherDown},
			map[string]fallbackScript{"m5": {empty: true}, "n2": failure("n2")}, []string{"", "m5", "n2", "z9"}, []string{"z9"}},
		{"empty-answer-of-the-publisher-counts-as-failure", fallbackScript{empty: true},
			map[string]fallbackScript{}, []string{"", "m5"}, []string{"m5"}},
		{"throttled-publisher", fallbackScript{err: fmt.Errorf("%w: busy", cucm.ErrThrottled)},
			map[string]fallbackScript{}, []string{"", "m5"}, []string{"m5"}},
		{"protocol-error-of-the-publisher", fallbackScript{err: fmt.Errorf("%w: odd", cucm.ErrProtocol)},
			map[string]fallbackScript{}, []string{"", "m5"}, []string{"m5"}},
		{"plain-error-of-the-publisher", fallbackScript{err: errors.New("boom")},
			map[string]fallbackScript{}, []string{"", "m5"}, []string{"m5"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *svRig) {
				ast := newAST(r, nil, node1)
				seedStored(t, r, state.NodeInfo{Name: "z9", Usage: "Subscriber"}, state.NodeInfo{Name: node1, Usage: cucm.UsagePublisher},
					state.NodeInfo{Name: "m5", Usage: "Subscriber"}, state.NodeInfo{Name: "n2", Usage: "Subscriber"})
				ast.setNodes(scriptedNodes(c.publisher, c.others))
				run := r.runAST(ast)
				settle(5 * time.Second)
				nodeVia, stateVia := ast.calls()
				if !slices.Equal(nodeVia, c.wantNodes) || !slices.Equal(stateVia, c.wantStates) {
					t.Fatalf("node list asked of %q, services asked of %q; want %q and %q", nodeVia, stateVia, c.wantNodes, c.wantStates)
				}
				if got := r.clusterReport(clusterA); got.TopologyError != "" || !got.TopologyAt.Equal(epoch) {
					t.Fatalf("topology at %v error %q; want fresh at 0", got.TopologyAt, got.TopologyError)
				}
				stored, err := r.store.Nodes(context.Background(), clusterA)
				if err != nil || len(stored) != 3 || stored[0].Name != node1 || stored[1].Name != "n2" || stored[2].Name != "n3" {
					t.Fatalf("stored nodes = %+v, %v; want the list the answering node gave", stored, err)
				}
				run.stop(t)
			})
		})
	}
}

func TestRun_NodeListFallback_FallbackAnswerIsLoggedAndFailuresAreWarned(t *testing.T) {
	// Catches: a silent fallback (the operator could not tell that the Publisher is down) and warnings
	// for the wrong node.
	inBubble(t, func(t *testing.T, r *svRig) {
		ast := newAST(r, nil, node1)
		seedStored(t, r, storedThree...)
		ast.setNodes(scriptedNodes(fallbackScript{err: cucm.ErrUnavailable},
			map[string]fallbackScript{"n2": {err: cucm.ErrUnavailable}}))
		run := r.runAST(ast)
		settle(5 * time.Second)
		taken := r.logs.Find("node list taken from another node")
		if len(taken) != 1 || taken[0].Level.String() != "INFO" || taken[0].Attrs["node"] != "n3" || taken[0].Attrs["cluster"] != clusterA {
			t.Errorf("taken = %+v, want one INFO for n3", taken)
		}
		refused := r.logs.Find("node list not available from this node")
		if len(refused) != 1 || refused[0].Level.String() != "WARN" || refused[0].Attrs["node"] != "n2" {
			t.Errorf("refused = %+v, want one WARN for n2", refused)
		}
		run.stop(t)
	})
}

func TestRun_NodeListFallback_AllFail_UsesTheStoredListMarksItStaleAndKeepsThePublishersError(t *testing.T) {
	// Catches: a stale topology that carries the error of the last fallback node instead of the
	// Publisher's, a stored list that is replaced or dropped, workers that stop, a services call
	// for a node list that does not exist, and a retry that is not after one minute: the whole round
	// (Publisher, n2, n3) repeats at 60 s. Node n1 is stored as the Publisher and is never asked as a
	// fallback.
	inBubble(t, func(t *testing.T, r *svRig) {
		ast := newAST(r, nil, node1)
		seedStored(t, r, storedThree...)
		failing := map[string]fallbackScript{
			"n2": {err: fmt.Errorf("%w: n2 refused", cucm.ErrUnavailable)},
			"n3": {err: fmt.Errorf("%w: n3 refused", cucm.ErrUnavailable)},
		}
		ast.setNodes(scriptedNodes(fallbackScript{err: fmt.Errorf("%w: publisher refused", cucm.ErrUnavailable)}, failing))
		run := r.runAST(ast)
		settle(5 * time.Second)
		nodeVia, stateVia := ast.calls()
		if !slices.Equal(nodeVia, []string{"", "n2", "n3"}) || len(stateVia) != 0 {
			t.Fatalf("node list asked of %q, services calls %q; want [\"\" n2 n3] and none", nodeVia, stateVia)
		}
		got := r.clusterReport(clusterA)
		if !strings.Contains(got.TopologyError, "publisher refused") || strings.Contains(got.TopologyError, "n3 refused") || strings.Contains(got.TopologyError, "n2 refused") {
			t.Fatalf("TopologyError = %q, want the Publisher's error only", got.TopologyError)
		}
		if !got.TopologyAt.Equal(epoch.Add(-time.Hour)) {
			t.Fatalf("TopologyAt = %v, want the old refresh time to stay", got.TopologyAt)
		}
		stored, _ := r.store.Nodes(context.Background(), clusterA)
		if len(stored) != 3 {
			t.Fatalf("stored nodes = %+v, want the three that were stored", stored)
		}
		for _, node := range []string{"n2", "n3"} {
			if ast.svRemote.selectCount(node) == 0 {
				t.Errorf("node %s did not work on the stored list", node)
			}
		}
		settle(56 * time.Second) // 61 s
		nodeVia, _ = ast.calls()
		if !slices.Equal(nodeVia, []string{"", "n2", "n3", "", "n2", "n3"}) {
			t.Fatalf("after the retry the node list was asked of %q", nodeVia)
		}
		run.stop(t)
	})
}

func TestRun_NodeListFallback_NoStoredNodeToAsk_FailsWithThePublishersError(t *testing.T) {
	// Catches: a fallback that asks a node it does not know (an empty name would mean the Publisher
	// again), and a missing failure record. Only a stored Publisher exists, which is not asked.
	inBubble(t, func(t *testing.T, r *svRig) {
		ast := newAST(r, nil, node1)
		seedStored(t, r, state.NodeInfo{Name: node1, Usage: cucm.UsagePublisher})
		ast.setNodes(scriptedNodes(fallbackScript{err: fmt.Errorf("%w: publisher refused", cucm.ErrUnavailable)}, nil))
		run := r.runAST(ast)
		settle(5 * time.Second)
		nodeVia, stateVia := ast.calls()
		if !slices.Equal(nodeVia, []string{""}) || len(stateVia) != 0 {
			t.Fatalf("node list asked of %q, services calls %q; want just the Publisher", nodeVia, stateVia)
		}
		if got := r.clusterReport(clusterA); !strings.Contains(got.TopologyError, "publisher refused") {
			t.Fatalf("TopologyError = %q", got.TopologyError)
		}
		run.stop(t)
	})
}

func TestRun_NodeListFallback_LoginRejected_StopsTheFallbackAndPausesTheCluster(t *testing.T) {
	// Catches: a fallback that goes on after a rejected login (every further node would add a bad
	// login against the lockout of the account), from the Publisher or from a fallback node.
	cases := []struct {
		name      string
		publisher fallbackScript
		others    map[string]fallbackScript
		want      []string
	}{
		{"publisher-rejects", fallbackScript{err: errLogin}, nil, []string{""}},
		{"first-fallback-rejects", fallbackScript{err: cucm.ErrUnavailable},
			map[string]fallbackScript{"n2": {err: errLogin}}, []string{"", "n2"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *svRig) {
				ast := newAST(r, nil, node1)
				seedStored(t, r, storedThree...)
				ast.setNodes(scriptedNodes(c.publisher, c.others))
				run := r.runAST(ast)
				settle(10 * time.Second)
				nodeVia, stateVia := ast.calls()
				if !slices.Equal(nodeVia, c.want) || len(stateVia) != 0 {
					t.Fatalf("node list asked of %q, services calls %q; want %q and none", nodeVia, stateVia, c.want)
				}
				if got := r.clusterReport(clusterA); !got.PausedUntil.Equal(epoch.Add(15*time.Minute)) || got.PauseReason != "access rejected" {
					t.Fatalf("report = until %v reason %q", got.PausedUntil, got.PauseReason)
				}
				run.stop(t)
			})
		})
	}
}

func TestRun_NodeListFallback_NextRefreshAsksThePublisherFirstAgain(t *testing.T) {
	// Catches: a fallback node that becomes the new first choice for good. The Publisher is down
	// at 0 and back at 900 s: the second refresh goes to the Publisher, and so does its services call.
	inBubble(t, func(t *testing.T, r *svRig) {
		ast := newAST(r, nil, node1)
		seedStored(t, r, storedThree...)
		down := scriptedNodes(fallbackScript{err: cucm.ErrUnavailable}, map[string]fallbackScript{})
		ast.setNodes(down)
		run := r.runAST(ast)
		settle(5 * time.Second)
		ast.setNodes(scriptedNodes(fallbackScript{}, nil))
		settle(900 * time.Second)
		nodeVia, stateVia := ast.calls()
		if !slices.Equal(nodeVia, []string{"", "n2", ""}) || !slices.Equal(stateVia, []string{"n2", ""}) {
			t.Fatalf("node list asked of %q, services asked of %q; want [\"\" n2 \"\"] and [n2 \"\"]", nodeVia, stateVia)
		}
		run.stop(t)
	})
}

func TestRun_ServicesCallGoesToTheNodeThatAnsweredAndReceivesTheListedNodes(t *testing.T) {
	// Catches: a services call that is handed the stored nodes instead of the listed ones, so that
	// hosts are matched against an outdated list. The list that n2 gave has three nodes.
	inBubble(t, func(t *testing.T, r *svRig) {
		ast := newAST(r, nil, node1)
		seedStored(t, r, state.NodeInfo{Name: "n2", Usage: "Subscriber"})
		ast.setNodes(scriptedNodes(fallbackScript{err: cucm.ErrUnavailable}, map[string]fallbackScript{}))
		run := r.runAST(ast)
		settle(5 * time.Second)
		ast.mu.Lock()
		defer ast.mu.Unlock()
		if len(ast.stateFor) != 1 || !slices.Equal(ast.stateFor[0], []string{node1, "n2", "n3"}) {
			t.Fatalf("the services call got the nodes %v, want the list n2 gave", ast.stateFor)
		}
		run.stop(t)
	})
}

// clusterKeyCount counts the top-level keys "cluster" of one JSON log line.
func clusterKeyCount(t *testing.T, line []byte) (count int, value string) {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(line))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		t.Fatalf("a log line is not a JSON object: %s", line)
	}
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			t.Fatalf("a log line is not JSON: %v: %s", err, line)
		}
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil && !errors.Is(err, io.EOF) {
			t.Fatalf("a log line is not JSON: %v: %s", err, line)
		}
		if key == "cluster" {
			count++
			_ = json.Unmarshal(raw, &value)
		}
	}
	return count, value
}

func TestRun_LogRecordsOfTheSyncer_HoldTheClusterAttributeExactlyOnce(t *testing.T) {
	// Catches: the cluster attribute added twice: the supervisor wraps its logger with the cluster
	// and the syncer adds the cluster again, so that every logsync record has the key twice (a JSON
	// object with a double key). Three messages of the syncer are provoked: the INFO of a skipped
	// service, the WARN of a service that the node does not offer, and the WARN of an empty service
	// list. Every record in the output, not only these, must hold at most one "cluster", and these
	// exactly one with the cluster's name. The in-memory logcapture helper hides a double key, so
	// raw JSON is read.
	cases := []struct {
		name    string
		offered []string
		hosts   map[string]cucm.HostServices
		message string
	}{
		{"skipped-service", nil, map[string]cucm.HostServices{node1: current(map[string]int{svcTomcat: 2})},
			"service not activated on the node, not listed"},
		{"service-not-offered", []string{"Cisco Other"}, nil, "service not offered by the node"},
		{"empty-service-list", []string{}, nil, "service list empty, configured services not checked"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *svRig) {
				r.jsonOut = &bytes.Buffer{}
				ast := newAST(r, c.hosts, node1)
				ast.offered = c.offered
				run := r.runAST(ast)
				settle(5 * time.Second)
				run.stop(t)
				found := 0
				for _, line := range bytes.Split(bytes.TrimSpace(r.jsonOut.Bytes()), []byte("\n")) {
					count, value := clusterKeyCount(t, line)
					if count > 1 {
						t.Errorf("the record has the key cluster %d times: %s", count, line)
					}
					var decoded map[string]any
					if err := json.Unmarshal(line, &decoded); err == nil && decoded["msg"] == c.message {
						found++
						if count != 1 || value != clusterA {
							t.Errorf("record of %q has cluster %d times with value %q: %s", c.message, count, value, line)
						}
					}
				}
				if found == 0 {
					t.Fatalf("the message %q was not logged:\n%s", c.message, r.jsonOut.String())
				}
			})
		})
	}
}
