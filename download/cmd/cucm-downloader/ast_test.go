package main

import (
	"bytes"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// quickClient returns a second client for the same fake, with an AST interval of 1 ms like probeFake.
func quickClient(t *testing.T, mutate func(*cucmfake.Scenario)) (*cucmfake.Server, *cucm.Client, *bytes.Buffer, func() error) {
	t.Helper()
	server, cluster, _ := probeFake(t, mutate)
	limits := fastLimits()
	client := insecureClient(t, cluster, cluster.Credentials, limits)
	var out bytes.Buffer
	return server, client, &out, func() error { return probe(ctx, &out, cluster, client, (&fakeClock{}).now) }
}

// insecureClient builds a client that skips the certificate check, as probeFake does. The cluster
// that the probe prints a warning for is a copy, so the caller's cluster stays as it is.
func insecureClient(t *testing.T, cluster config.Cluster, credentials cucm.Credentials, limits cucm.Limits) *cucm.Client {
	t.Helper()
	cluster.InsecureSkipVerify = true
	client, err := cucm.NewClient(cluster, credentials, limits)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestProbe_ServiceStatesLine_CountsHostsAndUnmatchedHosts(t *testing.T) {
	// Catches: a probe without the AST service lines: no getServiceInfoRequest line, a wrong host
	// count, an unmatched host that is counted as matched (or not counted at all), a Host with code
	// 16 that is dropped from the count, and a line that comes after the SXML calls. Nodes are
	// 127.0.0.1 and cucm2.
	cases := []struct {
		name  string
		hosts []cucmfake.Host
		want  string
	}{
		{"one-host", []cucmfake.Host{{Name: "127.0.0.1"}}, "getServiceInfoRequest: ok in 7ms, 1 hosts, 0 unmatched\n"},
		{"two-hosts-both-matched", []cucmfake.Host{{Name: "127.0.0.1"}, {Name: "CUCM2"}}, "getServiceInfoRequest: ok in 7ms, 2 hosts, 0 unmatched\n"},
		{"host-without-data-counts", []cucmfake.Host{{Name: "127.0.0.1"}, {Name: "cucm2", ReturnCode: 16}}, "getServiceInfoRequest: ok in 7ms, 2 hosts, 0 unmatched\n"},
		{"one-unmatched", []cucmfake.Host{{Name: "127.0.0.1"}, {Name: "ghost"}}, "getServiceInfoRequest: ok in 7ms, 2 hosts, 1 unmatched\n"},
		{"only-unmatched", []cucmfake.Host{{Name: "ghost1"}, {Name: "ghost2"}, {Name: "cucm20"}}, "getServiceInfoRequest: ok in 7ms, 3 hosts, 3 unmatched\n"},
		{"no-host", nil, "getServiceInfoRequest: ok in 7ms, 0 hosts, 0 unmatched\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, _, out, run := quickClient(t, func(s *cucmfake.Scenario) { s.Hosts = c.hosts })
			if err := run(); err != nil {
				t.Fatalf("probe = %v\n%s", err, out.String())
			}
			lines := strings.SplitAfter(out.String(), "\n")
			if len(lines) < 3 || !strings.HasPrefix(lines[0], "GetClusterInfoList: ok in 7ms, 2 nodes: ") ||
				lines[1] != c.want || !strings.HasPrefix(lines[2], "listNodeServiceLogs: ") {
				t.Fatalf("output:\n%s\nwant the node list line, then %q, then the SXML calls", out.String(), c.want)
			}
		})
	}
}

func TestProbe_NodeListLine_ShowsUsageFromTheConfiguredPublisher(t *testing.T) {
	// Catches: a node list line that lost the usage (the fake's cluster has the Publisher
	// 127.0.0.1) or that prints the FQDN instead of the short name.
	_, _, out, run := quickClient(t, func(s *cucmfake.Scenario) {
		s.Nodes = []cucmfake.Node{{Name: "127.0.0.1", FQDN: "pub.example.com"}, {Name: "cucm2", FQDN: "cucm2.example.com"}}
	})
	if err := run(); err != nil {
		t.Fatalf("probe = %v\n%s", err, out.String())
	}
	if first, _, _ := strings.Cut(out.String(), "\n"); first != "GetClusterInfoList: ok in 7ms, 2 nodes: 127.0.0.1(Publisher) cucm2(Subscriber)" {
		t.Fatalf("first line = %q", first)
	}
}

func TestProbe_ServiceStatesFail_IsReportedAndLaterCallsStillRun(t *testing.T) {
	// Catches: a probe that stops at the first AST failure, one that hides it, and an exit that is
	// not a failure. The top code 14 ("this node has no data") is a plain failure of that call.
	server, _, out, run := quickClient(t, nil)
	server.FailNext("getServiceInfoRequest", cucmfake.Failure{ASTReturnCode: 14})
	err := run()
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if !errors.Is(err, errProbeFailed) || len(lines) != 5 {
		t.Fatalf("err = %v, %d lines:\n%s", err, len(lines), out.String())
	}
	if lines[1] != "getServiceInfoRequest: FAILED after 7ms: cucm: unavailable: getServiceInfoRequest: AST return code 14" {
		t.Errorf("line 2 = %q", lines[1])
	}
	if !strings.HasPrefix(lines[2], "listNodeServiceLogs: ok") || !strings.HasPrefix(lines[4], "GetOneFile: ok") {
		t.Errorf("the later calls did not run:\n%s", out.String())
	}
}

func TestProbe_NodeListFails_StopsBeforeTheServiceStatesAndTheSXMLCalls(t *testing.T) {
	// Catches: a probe that asks for the service states without nodes to match them to (or goes on
	// to the Log Collection calls with a node that does not exist). A starting node answers an HTML
	// 404 page.
	server, _, out, run := quickClient(t, nil)
	server.FailNext("GetClusterInfoList", cucmfake.Failure{Status: http.StatusNotFound, HTMLPage: true})
	err := run()
	want := "GetClusterInfoList: FAILED after 7ms: cucm: unavailable: GetClusterInfoList: status 404, service not ready\n"
	if !errors.Is(err, errProbeFailed) || out.String() != want {
		t.Fatalf("err = %v\ngot:\n%swant:\n%s", err, out.String(), want)
	}
	if got := server.Requests("getServiceInfoRequest"); got != 0 {
		t.Fatalf("%d getServiceInfoRequest requests after a failed node list", got)
	}
}

func TestProbe_WrongPassword_StopsAfterTheNodeList(t *testing.T) {
	// Catches: the second AST call after a rejected login (one more bad login against the lockout).
	server, cluster, _ := probeFake(t, nil)
	cluster.Credentials = mustCredentials(t, server, "wrong-password-Qq77")
	limits := fastLimits()
	client := insecureClient(t, cluster, cluster.Credentials, limits)
	var out bytes.Buffer
	if err := probe(ctx, &out, cluster, client, (&fakeClock{}).now); !errors.Is(err, errProbeFailed) {
		t.Fatalf("probe = %v", err)
	}
	if got := server.Requests("GetClusterInfoList") + server.Requests("getServiceInfoRequest") + server.Requests("selectLogFiles"); got != 1 {
		t.Fatalf("%d requests reached the server, want 1", got)
	}
}

func mustCredentials(t *testing.T, server *cucmfake.Server, password string) cucm.Credentials {
	t.Helper()
	options := server.Options()
	options.Password = password
	options.Insecure = true
	options.CAPEM = nil
	return cucmfake.LoadCluster(t, options).Credentials
}

func TestFormatReport_NodeServices_AreTheDocumentedLines(t *testing.T) {
	// Catches: a status without the AST service states: services that are not printed, a wrong
	// order, "name=status" in another form, a check time in another format, the stale line without
	// the error text or printed without an error, and any line for a node that was never checked.
	// The services of the first node are printed in the given order, which the store has sorted by
	// name.
	checked := t0.Add(-3 * time.Minute)
	report := state.Report{
		GeneratedAt: t0,
		Nodes: []state.NodeReport{
			{Cluster: "c1", Node: "n1", SDLAlarm: "ok", ServicesCheckedAt: checked,
				Services: []state.ServiceState{{Name: "Cisco CallManager", Status: 1}, {Name: "Cisco Tomcat", Status: 2}}},
			{Cluster: "c1", Node: "n2", SDLAlarm: "ok", ServicesCheckedAt: checked, ServicesError: "AST host return code 16",
				Services: []state.ServiceState{{Name: "Cisco Tomcat", Status: 0}}},
			{Cluster: "c1", Node: "n3", SDLAlarm: "ok", ServicesCheckedAt: checked, ServicesError: "AST gave no entry for the node"},
			{Cluster: "c1", Node: "n4", SDLAlarm: "ok", ServicesCheckedAt: checked},
			{Cluster: "c1", Node: "n5", SDLAlarm: "ok"},
		},
	}
	got := formatReport(report)
	wantLines := []string{
		"node c1/n1: services checked=2026-11-06T11:57:00Z Cisco CallManager=1 Cisco Tomcat=2",
		"node c1/n2: services checked=2026-11-06T11:57:00Z Cisco Tomcat=0",
		"node c1/n2: services_stale error=AST host return code 16",
		"node c1/n3: services checked=2026-11-06T11:57:00Z",
		"node c1/n3: services_stale error=AST gave no entry for the node",
		"node c1/n4: services checked=2026-11-06T11:57:00Z",
	}
	var services []string
	for _, line := range strings.Split(got, "\n") {
		if strings.Contains(line, ": services") {
			services = append(services, line)
		}
	}
	if strings.Join(services, "\n") != strings.Join(wantLines, "\n") {
		t.Fatalf("service lines:\n%s\nwant:\n%s\nfull report:\n%s", strings.Join(services, "\n"), strings.Join(wantLines, "\n"), got)
	}
	// The services lines of a node follow its other lines, so that a node's block stays together.
	if strings.Index(got, "node c1/n1: stored=") > strings.Index(got, "node c1/n1: services checked") {
		t.Errorf("the services line comes before the counters line of its node:\n%s", got)
	}
}

func TestRun_Status_ShowsTheStoredServiceStates(t *testing.T) {
	// Catches: a status command whose text lacks the stored service states and the stale reason (the
	// path from RecordNodeServices through Report to the text), or that shows the check time of the
	// wrong node. The state is seeded through the public store interface.
	configPath, stateDir := writeStatusConfig(t)
	store := openSeed(t, stateDir)
	if err := store.ReplaceNodes(ctx, "c1", []state.NodeInfo{{Name: "n1", Usage: "Subscriber"}, {Name: "n2", Usage: "Subscriber"}}, time.Now()); err != nil {
		t.Fatal(err)
	}
	good := []state.ServiceState{{Name: "Cisco CallManager", Status: 2}}
	if err := store.RecordNodeServices(ctx, "c1", "n1", good, nil, t0); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordNodeServices(ctx, "c1", "n1", nil, errors.New("AST host return code 16"), t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := execute("status", "--config", configPath)
	if code != exitOK || stderr != "" {
		t.Fatalf("status: code=%d stderr=%q", code, stderr)
	}
	for _, line := range []string{
		"node c1/n1: services checked=2026-11-06T13:00:00Z Cisco CallManager=2\n",
		"node c1/n1: services_stale error=AST host return code 16\n",
	} {
		if !strings.Contains(stdout, line) {
			t.Errorf("status lacks %q:\n%s", line, stdout)
		}
	}
	if strings.Contains(stdout, "node c1/n2: services") {
		t.Errorf("status shows services for a node that was never checked:\n%s", stdout)
	}
}
