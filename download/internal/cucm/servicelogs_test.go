package cucm_test

import (
	"context"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

// All names are invented. A block of the listNodeServiceLogs answer holds the node name and its
// services, as a test system's Publisher sends them.

// logsBlock is one listNodeServiceLogsReturn. A nil items list renders as a nil service list.
func logsBlock(name string, items ...string) string {
	var out strings.Builder
	out.WriteString(`<listNodeServiceLogsReturn>`)
	if name != "" {
		out.WriteString(`<name>` + name + `</name>`)
	}
	if len(items) == 0 {
		out.WriteString(`<ServiceLog xsi:nil="1"/>`)
	} else {
		out.WriteString(`<ServiceLog>`)
		for _, item := range items {
			out.WriteString(`<item>` + item + `</item>`)
		}
		out.WriteString(`</ServiceLog>`)
	}
	out.WriteString(`<SystemLog xsi:nil="1"/></listNodeServiceLogsReturn>`)
	return out.String()
}

func logsAnswer(blocks ...string) string {
	return soapOpen + `<listNodeServiceLogsResponse>` + strings.Join(blocks, "") + `</listNodeServiceLogsResponse>` + soapClose
}

// logsProbe answers every request with the same body and records the Host header of each.
type logsProbe struct {
	*probeServer
	mu    sync.Mutex
	hosts []string
}

func newLogsProbe(t *testing.T, body string) *logsProbe {
	t.Helper()
	probe := &logsProbe{}
	probe.probeServer = newProbeServer(t, func(w http.ResponseWriter, r *http.Request, _ int, _ []byte) {
		probe.mu.Lock()
		probe.hosts = append(probe.hosts, r.Host)
		probe.mu.Unlock()
		writeXML(w, http.StatusOK, body)
	})
	return probe
}

func (p *logsProbe) askedHosts() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.hosts...)
}

// logsClient returns a client for the probe whose Publisher value is publisher. The server is
// reached through the loopback addresses, so TLS verification is off.
func (p *logsProbe) logsClient(t *testing.T, publisher string, overrides map[string]string) *cucm.Client {
	t.Helper()
	options := p.options()
	options.Publisher, options.Insecure, options.CAPEM, options.Overrides = publisher, true, nil, overrides
	return newClient(t, options, testLimits())
}

var twoNodes = []cucm.Node{
	{Name: "cucm1", Usage: "Publisher", FQDN: "cucm1.example.test"},
	{Name: "cucm2", Usage: "Subscriber", FQDN: "cucm2.example.test"},
}

func fqdnScenario(t *testing.T) cucmfake.Scenario {
	s := scenario(t)
	s.Nodes = []cucmfake.Node{
		{Name: "cucm1", Usage: "Publisher", FQDN: "cucm1.example.test"},
		{Name: "cucm2", Usage: "Subscriber", FQDN: "cucm2.example.test"},
	}
	return s
}

func TestListServiceLogs_PublisherShape_FqdnNamedBlocksFillTheNodesByShortName(t *testing.T) {
	// Catches: blocks named by FQDN that match no node (a warning for the Subscriber again), results
	// keyed by the FQDN instead of Node.Name, and a block that is lost on the way.
	fake := cucmfake.New(t, fqdnScenario(t))
	got, err := fakeClient(t, fake).ListServiceLogs(ctx, "", twoNodes)
	want := cucm.ServiceLogs{Nodes: map[string][]string{
		"cucm1": {serviceCM, serviceTomcat}, "cucm2": {serviceCM, serviceTomcat},
	}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("ListServiceLogs = %+v, %v; want %+v", got, err, want)
	}
	if fake.Requests("listNodeServiceLogs") != 1 {
		t.Fatalf("%d requests, want 1", fake.Requests("listNodeServiceLogs"))
	}
}

func TestListServiceLogs_SubscriberShape_EveryNodeHasAKeyWithNoService(t *testing.T) {
	// Catches: a nil service list that is taken for "no block" (the key is missing, so the supervisor
	// could not tell an empty list from a node the answer forgot), and a service list invented
	// for it.
	s := fqdnScenario(t)
	s.EmptyServiceLists = true
	got, err := fakeClient(t, cucmfake.New(t, s)).ListServiceLogs(ctx, "", twoNodes)
	if err != nil || len(got.Nodes) != 2 || len(got.Unmatched) != 0 {
		t.Fatalf("ListServiceLogs = %+v, %v; want two keys and nothing unmatched", got, err)
	}
	for _, name := range []string{"cucm1", "cucm2"} {
		services, present := got.Nodes[name]
		if !present || len(services) != 0 {
			t.Fatalf("node %s = %v, present %t; want a key with an empty list", name, services, present)
		}
	}
}

func TestListServiceLogs_AnswerWithoutBlocks_HasNoKeyAndNothingUnmatched(t *testing.T) {
	// Catches: a node without a block that gets a key (the supervisor would then warn "empty"
	// instead of the same, so the difference is only the type of the result), and an error for
	// the plain empty answer.
	probe := newLogsProbe(t, logsAnswer())
	got, err := probe.logsClient(t, "localhost", nil).ListServiceLogs(ctx, "", twoNodes)
	if err != nil || len(got.Nodes) != 0 || len(got.Unmatched) != 0 {
		t.Fatalf("ListServiceLogs = %+v, %v; want an empty result", got, err)
	}
}

func TestListServiceLogs_NameForms_AreMatchedExactlyAndIgnoringCase(t *testing.T) {
	// Catches: a case-sensitive comparison, a missing FQDN comparison, a missing HostName
	// comparison, and a name that is not trimmed.
	cases := map[string]string{
		"hostname":           "cucm1",
		"hostname-uppercase": "CUCM1",
		"fqdn":               "cucm1.example.test",
		"fqdn-mixed-case":    "Cucm1.Example.TEST",
		"hostname-padded":    "  cucm1\n\t",
		"fqdn-padded":        " cucm1.example.test ",
	}
	for name, block := range cases {
		t.Run(name, func(t *testing.T) {
			probe := newLogsProbe(t, logsAnswer(logsBlock(block, serviceCM)))
			got, err := probe.logsClient(t, "localhost", nil).ListServiceLogs(ctx, "", twoNodes)
			want := cucm.ServiceLogs{Nodes: map[string][]string{"cucm1": {serviceCM}}}
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("ListServiceLogs = %+v, %v; want %+v", got, err, want)
			}
		})
	}
}

func TestListServiceLogs_Items_AreTrimmedAndKeepTheirOrder(t *testing.T) {
	// Catches: service names with the white space of the XML, which would never equal a configured
	// name, and a changed order.
	probe := newLogsProbe(t, logsAnswer(logsBlock("cucm1", " Zeta ", "Alpha\n", "Mid")))
	got, err := probe.logsClient(t, "localhost", nil).ListServiceLogs(ctx, "", twoNodes)
	want := []string{"Zeta", "Alpha", "Mid"}
	if err != nil || !reflect.DeepEqual(got.Nodes["cucm1"], want) {
		t.Fatalf("services = %v, %v; want %v", got.Nodes["cucm1"], err, want)
	}
}

func TestListServiceLogs_NameThatIsOnlyAPartOfANode_IsUnmatchedNotGuessed(t *testing.T) {
	// Catches: a substring or prefix match (cucm1 would take the lists of cucm10), a match of a short
	// name against a node that has no FQDN, and a FQDN that matches by its first label only.
	cases := []struct {
		name  string
		nodes []cucm.Node
		block string
	}{
		{"prefix-of-the-hostname", []cucm.Node{{Name: "cucm10", FQDN: "cucm10.example.test"}}, "cucm1"},
		{"prefix-of-the-fqdn", []cucm.Node{{Name: "cucm10", FQDN: "cucm10.example.test"}}, "cucm10.example"},
		{"hostname-is-a-part-of-the-block", []cucm.Node{{Name: "cucm1"}}, "xcucm1"},
		{"fqdn-block-for-a-node-without-fqdn", []cucm.Node{{Name: "cucm1"}}, "cucm1.example.test"},
		{"empty-node-list", nil, "cucm1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			probe := newLogsProbe(t, logsAnswer(logsBlock(c.block, serviceCM)))
			got, err := probe.logsClient(t, "localhost", nil).ListServiceLogs(ctx, "", c.nodes)
			if err != nil || len(got.Nodes) != 0 || !reflect.DeepEqual(got.Unmatched, []string{c.block}) {
				t.Fatalf("ListServiceLogs = %+v, %v; want no node and Unmatched %v", got, err, []string{c.block})
			}
		})
	}
}

func TestListServiceLogs_UnmatchedNames_AreTrimmedAndKeepTheOrderOfTheAnswer(t *testing.T) {
	// Catches: an unmatched name with its padding, a changed order, and an unmatched block that
	// stops the matched ones behind it.
	probe := newLogsProbe(t, logsAnswer(logsBlock(" zz.example.test ", serviceCM), logsBlock("cucm1", serviceTomcat), logsBlock("yy", serviceCM)))
	got, err := probe.logsClient(t, "localhost", nil).ListServiceLogs(ctx, "", twoNodes)
	want := cucm.ServiceLogs{Nodes: map[string][]string{"cucm1": {serviceTomcat}}, Unmatched: []string{"zz.example.test", "yy"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("ListServiceLogs = %+v, %v; want %+v", got, err, want)
	}
}

func TestListServiceLogs_NameThatFitsTwoNodes_IsErrProtocol(t *testing.T) {
	// Catches: the first of two candidate nodes taking the block (an ambiguous match is an error). The
	// HostName of one node is the FQDN of the other, and two nodes differ only in case.
	cases := map[string]struct {
		nodes []cucm.Node
		block string
	}{
		"hostname-of-one-is-fqdn-of-other": {[]cucm.Node{{Name: "alpha", FQDN: "beta.example.test"}, {Name: "beta.example.test"}}, "beta.example.test"},
		"two-hostnames-differ-in-case":     {[]cucm.Node{{Name: "Beta"}, {Name: "beta"}}, "BETA"},
	}
	for name, c := range cases {
		nodes, block := c.nodes, c.block
		t.Run(name, func(t *testing.T) {
			probe := newLogsProbe(t, logsAnswer(logsBlock(block, serviceCM)))
			got, err := probe.logsClient(t, "localhost", nil).ListServiceLogs(ctx, "", nodes)
			onlyKind(t, err, cucm.ErrProtocol)
			if len(got.Nodes) != 0 || len(got.Unmatched) != 0 {
				t.Fatalf("a failed call returned %+v", got)
			}
		})
	}
}

func TestListServiceLogs_TwoBlocksForOneNode_IsErrProtocol(t *testing.T) {
	// Catches: the second block that replaces the first (or is dropped) without a word, so that the
	// services of a node depend on the order of the answer.
	cases := map[string][]string{
		"same-name-twice":          {logsBlock("cucm1", serviceCM), logsBlock("cucm1", serviceTomcat)},
		"hostname-and-fqdn":        {logsBlock("cucm1", serviceCM), logsBlock("cucm1.example.test", serviceCM)},
		"differ-in-case":           {logsBlock("cucm1", serviceCM), logsBlock("CUCM1", serviceCM)},
		"second-block-is-empty":    {logsBlock("cucm1", serviceCM), logsBlock("cucm1")},
		"between-an-unmatched-one": {logsBlock("cucm1", serviceCM), logsBlock("other"), logsBlock("cucm1", serviceCM)},
	}
	for name, blocks := range cases {
		t.Run(name, func(t *testing.T) {
			probe := newLogsProbe(t, logsAnswer(blocks...))
			got, err := probe.logsClient(t, "localhost", nil).ListServiceLogs(ctx, "", twoNodes)
			onlyKind(t, err, cucm.ErrProtocol)
			if len(got.Nodes) != 0 {
				t.Fatalf("a failed call returned %+v", got)
			}
		})
	}
}

func TestListServiceLogs_BlockWithNoNameAndNoService_KeepsItsKeyForTheAskedHost(t *testing.T) {
	// Catches: a block without name that is dropped before the match, and a nil service list that
	// does not give the key.
	probe := newLogsProbe(t, logsAnswer(logsBlock("")))
	got, err := probe.logsClient(t, "localhost", nil).ListServiceLogs(ctx, "", []cucm.Node{{Name: "localhost"}})
	services, present := got.Nodes["localhost"]
	if err != nil || !present || len(services) != 0 || len(got.Nodes) != 1 {
		t.Fatalf("ListServiceLogs = %+v, %v; want a key localhost with an empty list", got, err)
	}
}

func TestListServiceLogs_EmptyName_BelongsToTheAskedHost(t *testing.T) {
	// Catches: an empty name that stays empty (never matches), one that is filled with the wrong
	// host (always the Publisher), and one filled with the Publisher when a node was asked. The
	// Publisher value is LOCALHOST and node cucm2 is reached through an override.
	overrides := map[string]string{"cucm2": "127.0.0.1"}
	nodes := []cucm.Node{{Name: "localhost", Usage: "Publisher"}, {Name: "cucm2", Usage: "Subscriber"}}
	cases := []struct {
		name  string
		via   string
		whoIs string
		host  string
	}{
		{"publisher", "", "localhost", "localhost"},
		{"whitespace-name-is-empty", "", "localhost", "localhost"},
		{"node", "cucm2", "cucm2", "127.0.0.1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			block := logsBlock("", serviceCM)
			if c.name == "whitespace-name-is-empty" {
				block = strings.Replace(block, "<listNodeServiceLogsReturn>", "<listNodeServiceLogsReturn><name> \n </name>", 1)
			}
			probe := newLogsProbe(t, logsAnswer(block))
			got, err := probe.logsClient(t, "LOCALHOST", overrides).ListServiceLogs(ctx, c.via, nodes)
			want := cucm.ServiceLogs{Nodes: map[string][]string{c.whoIs: {serviceCM}}}
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("ListServiceLogs = %+v, %v; want %+v", got, err, want)
			}
			hosts := probe.askedHosts()
			if len(hosts) != 1 || !strings.HasPrefix(strings.ToLower(hosts[0]), c.host+":") {
				t.Fatalf("request went to %v, want the host %s", hosts, c.host)
			}
		})
	}
}

func TestListServiceLogs_EmptyNameThatMatchesNoNode_ListsTheAskedHostAsUnmatched(t *testing.T) {
	// Catches: an empty name that is listed as "" (no use in a log line), the Publisher value that
	// is changed in case, and an unmatched block that is dropped.
	other := []cucm.Node{{Name: "cucm9"}}
	t.Run("publisher", func(t *testing.T) {
		probe := newLogsProbe(t, logsAnswer(logsBlock("", serviceCM)))
		got, err := probe.logsClient(t, "LOCALHOST", nil).ListServiceLogs(ctx, "", other)
		if err != nil || len(got.Nodes) != 0 || !reflect.DeepEqual(got.Unmatched, []string{"LOCALHOST"}) {
			t.Fatalf("ListServiceLogs = %+v, %v; want Unmatched [LOCALHOST]", got, err)
		}
	})
	t.Run("node", func(t *testing.T) {
		probe := newLogsProbe(t, logsAnswer(logsBlock("", serviceCM)))
		got, err := probe.logsClient(t, "LOCALHOST", map[string]string{"cucm2": "127.0.0.1"}).ListServiceLogs(ctx, "cucm2", other)
		if err != nil || len(got.Nodes) != 0 || !reflect.DeepEqual(got.Unmatched, []string{"cucm2"}) {
			t.Fatalf("ListServiceLogs = %+v, %v; want Unmatched [cucm2]", got, err)
		}
	})
}

func TestListServiceLogs_ViaEmpty_GoesToThePublisherHostAndViaNodeToThatNode(t *testing.T) {
	// Catches: via "" that is sent to a node, a via that is ignored, and a node request that goes
	// to the Publisher. Publisher and node are told apart by the Host header.
	probe := newLogsProbe(t, logsAnswer(logsBlock("cucm1", serviceCM)))
	client := probe.logsClient(t, "localhost", map[string]string{"cucm2": "127.0.0.1"})
	for _, via := range []string{"", "cucm2", ""} {
		if _, err := client.ListServiceLogs(ctx, via, twoNodes); err != nil {
			t.Fatalf("via %q: %v", via, err)
		}
	}
	hosts := probe.askedHosts()
	if len(hosts) != 3 || !strings.HasPrefix(hosts[0], "localhost:") || !strings.HasPrefix(hosts[1], "127.0.0.1:") || !strings.HasPrefix(hosts[2], "localhost:") {
		t.Fatalf("hosts asked = %v, want localhost, 127.0.0.1, localhost", hosts)
	}
}

func TestListServiceLogs_AfterAnASTCall_IsNotPaced(t *testing.T) {
	// Catches: SXML calls behind the AST pacer (only AST calls are paced). With an interval of one
	// hour, a paced call would wait for the context, which ends after a minute.
	fake := cucmfake.New(t, fqdnScenario(t))
	limits := testLimits()
	limits.ASTInterval = time.Hour
	client := newClient(t, fake.Options(), limits)
	guard, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if _, err := client.ListNodes(guard, ""); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := client.ListServiceLogs(guard, "", twoNodes); err != nil {
			t.Fatalf("an SXML call after an AST call: %v", err)
		}
	}
}

func TestListServiceLogs_BodyThatIsNotXML_IsErrProtocol(t *testing.T) {
	// Catches: a damaged answer (cut inside a block) that gives a partial result.
	probe := newLogsProbe(t, soapOpen+`<listNodeServiceLogsReturn><name>cucm1</name><ServiceLog><item>Cisco`)
	_, err := probe.logsClient(t, "localhost", nil).ListServiceLogs(ctx, "", twoNodes)
	onlyKind(t, err, cucm.ErrProtocol)
}
