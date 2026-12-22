package cucm_test

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

// All host names and values here are invented. The XML texts follow the shapes of a CUCM 15.0.1 test system: the node
// list has no XML declaration and a space before each "=", the service answer starts with one.

const (
	astClusterQuery = "GetClusterInfoList"
	astServiceQuery = "GetPreCannedInfo&Items=getServiceInfoRequest"
	astLatin1Type   = "text/xml;charset=ISO-8859-1"
	htmlPage        = "<html><head><title>404</title></head><body>Not found</body></html>"
)

// astAnswer is what the probe server sends for one AST query.
type astAnswer struct {
	status      int
	contentType string
	body        []byte
}

func okAnswer(body string) astAnswer {
	return astAnswer{http.StatusOK, astLatin1Type, latin1Bytes(body)}
}

// latin1Bytes turns each rune up to U+00FF into one byte, as ISO-8859-1 does.
func latin1Bytes(text string) []byte {
	out := make([]byte, 0, len(text))
	for _, r := range text {
		if r > 0xFF {
			panic("not representable in ISO-8859-1")
		}
		out = append(out, byte(r))
	}
	return out
}

func labNode(name, fqdn string) string {
	return fmt.Sprintf(`<Node HostName ="%s" FQDN ="%s"  Role ="CUCM Voice/Video" productTypeId ="1" DNSResolved ="true" ASTAlive ="true" />`, name, fqdn)
}

func labCluster(nodes ...string) string {
	return `<GetClusterInformationListReply ErrorCode="0"><NodeList>` + strings.Join(nodes, "") + `</NodeList></GetClusterInformationListReply>`
}

func labService(name string, status string) string {
	return fmt.Sprintf(`<Service ServiceName="%s" ServiceStatus="%s" ElapsedTime="100"/>`, name, status)
}

func labHost(name, code string, services ...string) string {
	return fmt.Sprintf(`<Host Name="%s" ReturnCode="%s" ErrorMessage="">%s</Host>`, name, code, strings.Join(services, ""))
}

func labServices(hosts ...string) string {
	return `<?xml version="1.0"?><PreCannedReplies ReturnCode="0" CollectingRate="30" AMC="h1" RisDc="h1">` +
		`<getServiceInfoReply ReturnCode="0" ErrorMessage="" Timestamp="1700000000" NumOfHosts="` + fmt.Sprint(len(hosts)) + `">` +
		strings.Join(hosts, "") + `</getServiceInfoReply></PreCannedReplies>`
}

// astSeen is one AST request as the probe server saw it.
type astSeen struct {
	Method, Path, Query, Host, Authorization, SOAPAction, Body string
}

// astProbe is a probe server that answers the two AST queries with the given answers and records
// every request. A query without an answer gets the unknown-item answer of AST.
type astProbe struct {
	*probeServer
	mu   sync.Mutex
	seen []astSeen
}

func newASTProbe(t *testing.T, cluster, services astAnswer) *astProbe {
	t.Helper()
	probe := &astProbe{}
	probe.probeServer = newProbeServer(t, func(w http.ResponseWriter, r *http.Request, _ int, body []byte) {
		probe.mu.Lock()
		probe.seen = append(probe.seen, astSeen{
			Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Host: r.Host,
			Authorization: r.Header.Get("Authorization"), SOAPAction: r.Header.Get("SOAPAction"), Body: string(body),
		})
		probe.mu.Unlock()
		answer := okAnswer(`<item ErrorCode="3"/>`)
		switch r.URL.RawQuery {
		case astClusterQuery:
			answer = cluster
		case astServiceQuery:
			answer = services
		}
		w.Header().Set("Content-Type", answer.contentType)
		w.WriteHeader(answer.status)
		_, _ = w.Write(answer.body)
	})
	return probe
}

func (p *astProbe) requests() []astSeen {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]astSeen(nil), p.seen...)
}

// answerClient returns a client whose server sends the same answer to both AST queries.
func answerClient(t *testing.T, answer astAnswer) *cucm.Client {
	t.Helper()
	return newASTProbe(t, answer, answer).client(t, testLimits())
}

// nodes returns the cucm nodes for names, which is what the supervisor hands to ListServiceStates.
func nodesOf(names ...string) []cucm.Node {
	out := make([]cucm.Node, len(names))
	for index, name := range names {
		out[index] = cucm.Node{Name: name, Usage: "Subscriber"}
	}
	return out
}

func TestListNodes_OneNodeAndSeveralNodes_AreBothLists(t *testing.T) {
	// Catches: a one-node answer decoded as a scalar instead of a list, and a several-node answer
	// that keeps only the first or last node or changes the order. The Publisher value of the
	// fake cluster is 127.0.0.1, so only the node of that name is the Publisher.
	cases := []struct {
		name  string
		nodes []cucmfake.Node
		want  []cucm.Node
	}{
		{"one-node", []cucmfake.Node{{Name: "127.0.0.1", FQDN: "pub.example.com"}},
			[]cucm.Node{{Name: "127.0.0.1", Usage: "Publisher", FQDN: "pub.example.com"}}},
		{"several-nodes", []cucmfake.Node{{Name: "h3", FQDN: "h3.example.com"}, {Name: "127.0.0.1", FQDN: "p.example.com"}, {Name: "h1"}, {Name: "h2", FQDN: "h2.example.com"}},
			[]cucm.Node{
				{Name: "h3", Usage: "Subscriber", FQDN: "h3.example.com"},
				{Name: "127.0.0.1", Usage: "Publisher", FQDN: "p.example.com"},
				{Name: "h1", Usage: "Subscriber"},
				{Name: "h2", Usage: "Subscriber", FQDN: "h2.example.com"},
			}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			scenarioWith := scenario(t)
			scenarioWith.Nodes = c.nodes
			fake := cucmfake.New(t, scenarioWith)
			got, err := fakeClient(t, fake).ListNodes(ctx, "")
			if err != nil || !reflect.DeepEqual(got, c.want) {
				t.Fatalf("ListNodes = %v, %v; want %v", got, err, c.want)
			}
		})
	}
}

func TestListNodes_PublisherByHostName_IsCaseInsensitive(t *testing.T) {
	// Catches: a Publisher flag that needs an exact-case match of the HostName, and one that marks
	// every node. The configured publisher LOCALHOST is also the host the request goes to.
	body := labCluster(labNode("localhost", ""), labNode("h3", "h3.example.com"))
	probe := newASTProbe(t, okAnswer(body), okAnswer(""))
	options := probe.options()
	options.Publisher, options.Insecure, options.CAPEM = "LOCALHOST", true, nil
	got, err := newClient(t, options, testLimits()).ListNodes(ctx, "")
	want := []cucm.Node{{Name: "localhost", Usage: "Publisher"}, {Name: "h3", Usage: "Subscriber", FQDN: "h3.example.com"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("ListNodes = %v, %v; want %v", got, err, want)
	}
}

func TestListNodes_PublisherByFQDN_IsCaseInsensitive(t *testing.T) {
	// Catches: a Publisher flag that looks at the HostName only. The node name h1 differs from the
	// configured publisher, only its FQDN equals it. The request goes to h1 through its override,
	// because the configured publisher host does not exist here.
	body := labCluster(labNode("h1", "LOCALHOST.example.com"), labNode("h2", "h2.example.com"))
	probe := newASTProbe(t, okAnswer(body), okAnswer(""))
	options := probe.options()
	options.Publisher, options.Insecure, options.CAPEM = "localhost.EXAMPLE.com", true, nil
	options.Overrides = map[string]string{"h1": "localhost"}
	got, err := newClient(t, options, testLimits()).ListNodes(ctx, "h1")
	want := []cucm.Node{{Name: "h1", Usage: "Publisher", FQDN: "LOCALHOST.example.com"}, {Name: "h2", Usage: "Subscriber", FQDN: "h2.example.com"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("ListNodes = %v, %v; want %v", got, err, want)
	}
}

func TestListNodes_NamesAreTrimmed(t *testing.T) {
	// Catches: a node name with the spaces of the XML attribute, which would not match its worker,
	// its stored row or the AST host.
	probe := newASTProbe(t, okAnswer(labCluster(labNode("  h1 ", " h1.example.com "))), okAnswer(""))
	got, err := probe.client(t, testLimits()).ListNodes(ctx, "")
	want := []cucm.Node{{Name: "h1", Usage: "Subscriber", FQDN: "h1.example.com"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("ListNodes = %v, %v; want %v", got, err, want)
	}
}

func TestListNodes_InvalidAnswers_AreErrProtocol(t *testing.T) {
	// Catches: each validation rule for the node list and the answer envelope that is missing: a
	// name that is absent, empty, not a host name, or twice in the list (also with another case), a
	// FQDN without a dot or with a path, an answer without a node, a wrong root, an ErrorCode other
	// than 0, one that is not a number, and text that is not XML.
	cases := map[string]string{
		"no-node":                 labCluster(),
		"missing-hostname":        labCluster(`<Node FQDN ="h1.example.com" />`),
		"empty-hostname":          labCluster(labNode("", "h1.example.com")),
		"blank-hostname":          labCluster(labNode("   ", "")),
		"hostname-with-slash":     labCluster(labNode("h1/x", "")),
		"hostname-with-space":     labCluster(labNode("h 1", "")),
		"hostname-leading-dash":   labCluster(labNode("-h1", "")),
		"hostname-non-ascii":      labCluster(labNode("hé", "")),
		"duplicate-hostname":      labCluster(labNode("h1", ""), labNode("h2", ""), labNode("h1", "")),
		"duplicate-other-case":    labCluster(labNode("h1", ""), labNode("H1", "")),
		"fqdn-without-dot":        labCluster(labNode("h1", "h1")),
		"fqdn-with-slash":         labCluster(labNode("h1", "h1.example.com/x")),
		"fqdn-with-port":          labCluster(labNode("h1", "h1.example.com:8443")),
		"wrong-root":              `<PreCannedReplies ReturnCode="0"/>`,
		"unknown-item":            `<item ErrorCode="3"/>`,
		"error-code-3":            `<GetClusterInformationListReply ErrorCode="3"/>`,
		"error-code-not-a-number": `<GetClusterInformationListReply ErrorCode="x"/>`,
		"error-code-with-nodes":   `<GetClusterInformationListReply ErrorCode="2"><NodeList>` + labNode("h1", "") + `</NodeList></GetClusterInformationListReply>`,
		"plain-text":              "this is not xml",
		"empty-body":              "",
		"truncated":               labCluster(labNode("h1", ""))[:60],
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			nodes, err := answerClient(t, okAnswer(body)).ListNodes(ctx, "")
			if err == nil {
				t.Fatalf("ListNodes returned %v and no error", nodes)
			}
			onlyKind(t, err, cucm.ErrProtocol)
		})
	}
}

func TestListNodes_ReturnCodeOtherThanZero_IsErrUnavailable(t *testing.T) {
	// Catches: a node list from an AST that has no data, taken for a protocol error (the node would
	// be asked again at once and the account hammered) or for a good answer.
	body := `<GetClusterInformationListReply ErrorCode="0" ReturnCode="14"><NodeList>` + labNode("h1", "") + `</NodeList></GetClusterInformationListReply>`
	nodes, err := answerClient(t, okAnswer(body)).ListNodes(ctx, "")
	if err == nil {
		t.Fatalf("ListNodes returned %v and no error", nodes)
	}
	onlyKind(t, err, cucm.ErrUnavailable)
}

func TestListNodes_ErrorCodeIsCheckedBeforeTheNodes(t *testing.T) {
	// Catches: a parser that returns the nodes of an answer that carries an error code.
	body := `<GetClusterInformationListReply ErrorCode="3"><NodeList>` + labNode("h1", "") + `</NodeList></GetClusterInformationListReply>`
	nodes, err := answerClient(t, okAnswer(body)).ListNodes(ctx, "")
	if nodes != nil || !errors.Is(err, cucm.ErrProtocol) {
		t.Fatalf("ListNodes = %v, %v; want nil and ErrProtocol", nodes, err)
	}
}

func TestListServiceStates_OneHostAndSeveralHosts_AreBothLists(t *testing.T) {
	// Catches: a one-host or one-service answer decoded as a scalar, a host or service that is lost,
	// and a service order that matters (the order inside a Host is not stable). The services of
	// the second host come in the reverse order of the first one.
	oneHost := labServices(labHost("h1", "0", labService("Cisco CallManager", "1")))
	twoHosts := labServices(
		labHost("h1", "0", labService("Cisco CallManager", "1"), labService("Cisco CTIManager", "2"), labService("Cisco Tomcat", "0")),
		labHost("h2", "0", labService("Cisco Tomcat", "5"), labService("Cisco CTIManager", "4"), labService("Cisco CallManager", "3")),
	)
	cases := []struct {
		name  string
		body  string
		nodes []cucm.Node
		want  map[string]cucm.HostServices
	}{
		{"one-host-one-service", oneHost, nodesOf("h1"),
			map[string]cucm.HostServices{"h1": {Services: map[string]int{"Cisco CallManager": 1}}}},
		{"two-hosts-three-services", twoHosts, nodesOf("h1", "h2"), map[string]cucm.HostServices{
			"h1": {Services: map[string]int{"Cisco CallManager": 1, "Cisco CTIManager": 2, "Cisco Tomcat": 0}},
			"h2": {Services: map[string]int{"Cisco CallManager": 3, "Cisco CTIManager": 4, "Cisco Tomcat": 5}},
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := answerClient(t, okAnswer(c.body)).ListServiceStates(ctx, "", c.nodes)
			if err != nil || !reflect.DeepEqual(got.Hosts, c.want) || len(got.Unmatched) != 0 {
				t.Fatalf("ListServiceStates = %+v, %v; want hosts %v and none unmatched", got, err, c.want)
			}
		})
	}
}

func TestListServiceStates_HostWithoutData_HasItsCodeAndNoServicesAndOthersStayCurrent(t *testing.T) {
	// Catches: a Host with ReturnCode 16 that is taken for current data, one that fails the whole
	// answer (only that host has no data), one whose code is lost, and a code that leaks into
	// the next host. The Host of h2 carries a broken service that must be ignored, because a Host
	// with a code holds no states.
	body := labServices(
		labHost("h1", "0", labService("Cisco CallManager", "1")),
		labHost("h2", "16", labService("Cisco Tomcat", "not-a-number")),
		labHost("h3", "0", labService("Cisco Tomcat", "2")),
	)
	got, err := answerClient(t, okAnswer(body)).ListServiceStates(ctx, "", nodesOf("h1", "h2", "h3"))
	if err != nil {
		t.Fatal(err)
	}
	if got.Hosts["h1"].ReturnCode != 0 || got.Hosts["h1"].Services["Cisco CallManager"] != 1 || len(got.Hosts["h1"].Services) != 1 {
		t.Errorf("h1 = %+v, want current with CallManager=1", got.Hosts["h1"])
	}
	if h2, found := got.Hosts["h2"]; !found || h2.ReturnCode != 16 || len(h2.Services) != 0 {
		t.Errorf("h2 = %+v (listed %v), want code 16 and no services", h2, found)
	}
	if got.Hosts["h3"].ReturnCode != 0 || got.Hosts["h3"].Services["Cisco Tomcat"] != 2 {
		t.Errorf("h3 = %+v, want current with Tomcat=2", got.Hosts["h3"])
	}
}

func TestListServiceStates_TopReturnCode_IsErrUnavailableForEveryCode(t *testing.T) {
	// Catches: a top-level code 14 (this node cannot answer, for example Publisher down) or 10 that
	// is taken for a protocol error or for success with no hosts, and codes that are ignored.
	for _, code := range []string{"14", "10", "1", "-1"} {
		t.Run(code, func(t *testing.T) {
			body := `<?xml version="1.0"?><PreCannedReplies ReturnCode="` + code + `" PrimaryAMC="h1" SecondaryAMC="null"/>`
			got, err := answerClient(t, okAnswer(body)).ListServiceStates(ctx, "", nodesOf("h1"))
			if err == nil {
				t.Fatalf("ListServiceStates returned %+v and no error", got)
			}
			onlyKind(t, err, cucm.ErrUnavailable)
		})
	}
}

func TestListServiceStates_ReplyReturnCodeOtherThanZero_IsErrUnavailable(t *testing.T) {
	// Catches: a getServiceInfoReply with a code that is read as current data for its hosts.
	body := `<?xml version="1.0"?><PreCannedReplies ReturnCode="0"><getServiceInfoReply ReturnCode="9" NumOfHosts="1">` +
		labHost("h1", "0", labService("Cisco Tomcat", "1")) + `</getServiceInfoReply></PreCannedReplies>`
	got, err := answerClient(t, okAnswer(body)).ListServiceStates(ctx, "", nodesOf("h1"))
	if err == nil {
		t.Fatalf("ListServiceStates returned %+v and no error", got)
	}
	onlyKind(t, err, cucm.ErrUnavailable)
}

func TestListServiceStates_InvalidAnswers_AreErrProtocol(t *testing.T) {
	// Catches: each rule for the answer envelope and the host match that is missing: an unknown
	// item, a wrong root, a PreCannedReplies with code 0 but no reply, a non-numeric code, a Host
	// without a numeric code, a status that is not an integer, an empty or repeated service name,
	// two Hosts for one node (also under different spellings), a Host name that fits two nodes, and
	// text that is not XML.
	cases := []struct {
		name  string
		body  string
		nodes []cucm.Node
	}{
		{"unknown-item", `<item ErrorCode="3"/>`, nodesOf("h1")},
		{"wrong-root", labCluster(labNode("h1", "")), nodesOf("h1")},
		{"no-reply", `<?xml version="1.0"?><PreCannedReplies ReturnCode="0"/>`, nodesOf("h1")},
		{"top-code-not-a-number", `<?xml version="1.0"?><PreCannedReplies ReturnCode="x"/>`, nodesOf("h1")},
		{"error-code-in-reply", `<?xml version="1.0"?><PreCannedReplies ReturnCode="0"><getServiceInfoReply ReturnCode="0" ErrorCode="3"/></PreCannedReplies>`, nodesOf("h1")},
		{"host-without-code", labServices(`<Host Name="h1"><Service ServiceName="Cisco Tomcat" ServiceStatus="1"/></Host>`), nodesOf("h1")},
		{"host-code-not-a-number", labServices(labHost("h1", "ok")), nodesOf("h1")},
		{"status-not-a-number", labServices(labHost("h1", "0", labService("Cisco Tomcat", "up"))), nodesOf("h1")},
		{"status-empty", labServices(labHost("h1", "0", labService("Cisco Tomcat", ""))), nodesOf("h1")},
		{"status-missing", labServices(`<Host Name="h1" ReturnCode="0"><Service ServiceName="Cisco Tomcat"/></Host>`), nodesOf("h1")},
		{"service-name-empty", labServices(labHost("h1", "0", labService("", "1"))), nodesOf("h1")},
		{"service-name-blank", labServices(labHost("h1", "0", labService("  ", "1"))), nodesOf("h1")},
		{"service-name-twice", labServices(labHost("h1", "0", labService("Cisco Tomcat", "1"), labService("Cisco Tomcat", "2"))), nodesOf("h1")},
		{"host-twice", labServices(labHost("h1", "0"), labHost("h1", "0")), nodesOf("h1")},
		{"host-twice-other-case", labServices(labHost("h1", "0"), labHost("H1", "0")), nodesOf("h1")},
		{"host-twice-name-and-fqdn", labServices(labHost("h1", "0"), labHost("h1.example.com", "0")),
			[]cucm.Node{{Name: "h1", Usage: "Subscriber", FQDN: "h1.example.com"}}},
		{"host-twice-without-data", labServices(labHost("h1", "16"), labHost("h1", "16")), nodesOf("h1")},
		{"host-fits-two-nodes", labServices(labHost("shared.example.com", "0")),
			[]cucm.Node{{Name: "h1", Usage: "Subscriber", FQDN: "shared.example.com"}, {Name: "shared.example.com", Usage: "Subscriber"}}},
		{"plain-text", "this is not xml", nodesOf("h1")},
		{"empty-body", "", nodesOf("h1")},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := answerClient(t, okAnswer(c.body)).ListServiceStates(ctx, "", c.nodes)
			if err == nil {
				t.Fatalf("ListServiceStates returned %+v and no error", got)
			}
			onlyKind(t, err, cucm.ErrProtocol)
		})
	}
}

func TestListServiceStates_HostMatching_IsExactByNameOrFQDNIgnoringCase(t *testing.T) {
	// Catches: a prefix or substring match (h1 taking the services of h10, or h10 those of h1),
	// a case-sensitive match, a match by FQDN that is missing, a short Host name that matches the
	// start of an FQDN, an unmatched Host that is attached to a node anyway, and a Hosts map keyed by
	// the AST spelling instead of the node name.
	body := labServices(
		labHost("h10", "0", labService("Cisco Tomcat", "10")),
		labHost("H1", "0", labService("Cisco Tomcat", "1")),
		labHost("H2.EXAMPLE.COM", "0", labService("Cisco Tomcat", "2")),
		labHost("h3.example.com.evil", "0", labService("Cisco Tomcat", "9")),
		labHost("h", "0", labService("Cisco Tomcat", "8")),
		labHost("ghost", "0", labService("Cisco Tomcat", "7")),
	)
	nodes := []cucm.Node{
		{Name: "h1", Usage: "Subscriber"},
		{Name: "h10", Usage: "Subscriber"},
		{Name: "h2", Usage: "Subscriber", FQDN: "h2.example.com"},
		{Name: "h3", Usage: "Subscriber", FQDN: "h3.example.com"},
	}
	got, err := answerClient(t, okAnswer(body)).ListServiceStates(ctx, "", nodes)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]cucm.HostServices{
		"h1":  {Services: map[string]int{"Cisco Tomcat": 1}},
		"h10": {Services: map[string]int{"Cisco Tomcat": 10}},
		"h2":  {Services: map[string]int{"Cisco Tomcat": 2}},
	}
	if !reflect.DeepEqual(got.Hosts, want) {
		t.Errorf("Hosts = %v, want %v", got.Hosts, want)
	}
	if !reflect.DeepEqual(got.Unmatched, []string{"h3.example.com.evil", "h", "ghost"}) {
		t.Errorf("Unmatched = %q, want the three hosts that match no node, in answer order", got.Unmatched)
	}
}

func TestListServiceStates_NodeWithoutHost_IsNotInTheMap(t *testing.T) {
	// Catches: an invented entry for a node that AST did not report, which would count as current
	// data with no services.
	body := labServices(labHost("h1", "0", labService("Cisco Tomcat", "1")))
	got, err := answerClient(t, okAnswer(body)).ListServiceStates(ctx, "", nodesOf("h1", "h2"))
	if _, found := got.Hosts["h2"]; err != nil || found || len(got.Hosts) != 1 {
		t.Fatalf("Hosts = %v, err %v; want only h1", got.Hosts, err)
	}
}

func TestListServiceStates_AnswerWithoutHosts_IsEmptyNotAnError(t *testing.T) {
	// Catches: a reply with NumOfHosts 0 that is refused, although it is a valid (empty) answer.
	body := labServices()
	got, err := answerClient(t, okAnswer(body)).ListServiceStates(ctx, "", nodesOf("h1"))
	if err != nil || len(got.Hosts) != 0 || len(got.Unmatched) != 0 {
		t.Fatalf("ListServiceStates = %+v, %v; want an empty answer", got, err)
	}
}

func TestAST_Fake_ServesBothCallsEndToEnd(t *testing.T) {
	// Catches: a fake and a client that no longer agree on the AST shapes: the nodes, the hosts
	// with code 0 and 16, and the services all arrive as the scenario states them.
	scenarioWith := scenario(t)
	scenarioWith.Nodes = []cucmfake.Node{{Name: "h1", FQDN: "h1.example.com"}, {Name: "h2", FQDN: "h2.example.com"}}
	scenarioWith.Hosts = []cucmfake.Host{
		{Name: "h1", Services: []cucmfake.Service{{Name: "Cisco CallManager", Status: 1}, {Name: "Cisco Tomcat", Status: 2}}},
		{Name: "h2.example.com", ReturnCode: 16},
	}
	client := fakeClient(t, cucmfake.New(t, scenarioWith))
	nodes, err := client.ListNodes(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	got, err := client.ListServiceStates(ctx, "", nodes)
	if err != nil {
		t.Fatal(err)
	}
	if got.Hosts["h1"].Services["Cisco Tomcat"] != 2 || got.Hosts["h1"].Services["Cisco CallManager"] != 1 ||
		got.Hosts["h2"].ReturnCode != 16 || len(got.Hosts["h2"].Services) != 0 || len(got.Unmatched) != 0 {
		t.Fatalf("states = %+v", got)
	}
}

func TestAST_Fake_FailuresMapToTheErrors(t *testing.T) {
	// Catches: a wrong kind for each HTTP status and ReturnCode failure of an AST answer on both calls: the top codes 14 and 10
	// of the service answer and the starting node (HTML 404) are ErrUnavailable, a rejected login is
	// ErrAuth, and no hidden retry happens (one request arrives). The fake sends a code for the node
	// list as ErrorCode, which is a protocol error (the node list has no "no data" code).
	cases := []struct {
		name         string
		failure      cucmfake.Failure
		wantServices error
		wantCluster  error
	}{
		{"top-code-14", cucmfake.Failure{ASTReturnCode: 14}, cucm.ErrUnavailable, cucm.ErrProtocol},
		{"top-code-10", cucmfake.Failure{ASTReturnCode: 10}, cucm.ErrUnavailable, cucm.ErrProtocol},
		{"html-404", cucmfake.Failure{Status: http.StatusNotFound, HTMLPage: true}, cucm.ErrUnavailable, cucm.ErrUnavailable},
		{"html-401", cucmfake.Failure{Status: http.StatusUnauthorized, HTMLPage: true}, cucm.ErrAuth, cucm.ErrAuth},
		{"503", cucmfake.Failure{Status: http.StatusServiceUnavailable}, cucm.ErrThrottled, cucm.ErrThrottled},
		{"500", cucmfake.Failure{Status: http.StatusInternalServerError}, cucm.ErrUnavailable, cucm.ErrUnavailable},
	}
	for _, c := range cases {
		t.Run("GetClusterInfoList/"+c.name, func(t *testing.T) {
			fake := cucmfake.New(t, scenario(t))
			fake.FailNext("GetClusterInfoList", c.failure)
			onlyKind(t, listNodes(fakeClient(t, fake)), c.wantCluster)
			if got := fake.Requests("GetClusterInfoList"); got != 1 {
				t.Fatalf("%d requests arrived, want 1", got)
			}
		})
		t.Run("getServiceInfoRequest/"+c.name, func(t *testing.T) {
			fake := cucmfake.New(t, scenario(t))
			fake.FailNext("getServiceInfoRequest", c.failure)
			_, err := fakeClient(t, fake).ListServiceStates(ctx, "", nodesOf("cucm1"))
			onlyKind(t, err, c.wantServices)
			if got := fake.Requests("getServiceInfoRequest"); got != 1 {
				t.Fatalf("%d requests arrived, want 1", got)
			}
		})
	}
}

func TestAST_WrongPassword_IsErrAuthForBothCallsWithOneRequestEach(t *testing.T) {
	// Catches: a rejected login on AST that is retried or mapped to another error.
	for _, op := range []string{"GetClusterInfoList", "getServiceInfoRequest"} {
		t.Run(op, func(t *testing.T) {
			fake := cucmfake.New(t, scenario(t))
			options := fake.Options()
			options.Password = "wrong-password-Qq77"
			client := newClient(t, options, testLimits())
			var err error
			if op == "GetClusterInfoList" {
				_, err = client.ListNodes(ctx, "")
			} else {
				_, err = client.ListServiceStates(ctx, "", nodesOf("h1"))
			}
			onlyKind(t, err, cucm.ErrAuth)
			if got := fake.Requests(op); got != 1 {
				t.Fatalf("%d requests, want 1", got)
			}
		})
	}
}

func TestAST_NoConnection_IsErrUnavailable(t *testing.T) {
	// Catches: a refused connection (a starting node, after its 503) that is not ErrUnavailable.
	probe := newASTProbe(t, okAnswer(""), okAnswer(""))
	client := probe.client(t, testLimits())
	probe.Close()
	_, err := client.ListNodes(ctx, "")
	onlyKind(t, err, cucm.ErrUnavailable)
	_, err = client.ListServiceStates(ctx, "", nodesOf("h1"))
	onlyKind(t, err, cucm.ErrUnavailable)
}

func TestAST_Requests_AreGetsWithTheFixedQueryAndBasicAuthAndNoBody(t *testing.T) {
	// Catches: a POST or a SOAPAction on AST, a query that differs from the two fixed ones by a
	// character, a missing or wrong login header, and a body.
	probe := newASTProbe(t,
		okAnswer(labCluster(labNode("h1", ""))),
		okAnswer(labServices(labHost("h1", "0"))))
	client := probe.client(t, testLimits())
	if _, err := client.ListNodes(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListServiceStates(ctx, "", nodesOf("h1")); err != nil {
		t.Fatal(err)
	}
	login := "Basic " + base64.StdEncoding.EncodeToString([]byte(testUser+":"+testPassword))
	want := []astSeen{
		{Method: "GET", Path: "/ast/ASTIsapi.dll", Query: "GetClusterInfoList", Host: probeHost(probe), Authorization: login},
		{Method: "GET", Path: "/ast/ASTIsapi.dll", Query: "GetPreCannedInfo&Items=getServiceInfoRequest", Host: probeHost(probe), Authorization: login},
	}
	if got := probe.requests(); !reflect.DeepEqual(got, want) {
		t.Fatalf("requests = %+v\nwant %+v", got, want)
	}
}

func probeHost(p *astProbe) string {
	return strings.TrimPrefix(p.URL, "https://")
}

func TestAST_Via_SendsTheRequestToThatNodeAndEmptyMeansThePublisher(t *testing.T) {
	// Catches: a via that is ignored (every request goes to the Publisher, so the fallback to another node
	// asks the dead node again), a Publisher request that goes to the node, and credentials sent to
	// a host that the address rules would refuse. Node h2 is reached through its override.
	probe := newASTProbe(t,
		okAnswer(labCluster(labNode("h2", ""))),
		okAnswer(labServices(labHost("h2", "0"))))
	options := probe.options()
	options.Insecure, options.CAPEM = true, nil
	options.Overrides = map[string]string{"h2": "localhost"}
	client := newClient(t, options, testLimits())
	port := strings.TrimPrefix(probeHost(probe), "127.0.0.1:")
	steps := []struct {
		name string
		call func() error
		host string
	}{
		{"nodes-publisher", func() error { _, err := client.ListNodes(ctx, ""); return err }, "127.0.0.1:" + port},
		{"nodes-via-h2", func() error { _, err := client.ListNodes(ctx, "h2"); return err }, "localhost:" + port},
		{"states-publisher", func() error { _, err := client.ListServiceStates(ctx, "", nodesOf("h2")); return err }, "127.0.0.1:" + port},
		{"states-via-h2", func() error { _, err := client.ListServiceStates(ctx, "h2", nodesOf("h2")); return err }, "localhost:" + port},
	}
	for index, step := range steps {
		if err := step.call(); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if got := probe.requests(); len(got) != index+1 || got[index].Host != step.host {
			t.Fatalf("%s: requests %+v, want request %d to host %s", step.name, got, index+1, step.host)
		}
	}
}

func TestAST_ViaOutsideTheDomain_SendsNothing(t *testing.T) {
	// Catches: a via from the stored topology that bypasses the address rules, so that the login goes
	// to a host outside the cluster domain.
	probe := newASTProbe(t, okAnswer(labCluster(labNode("h1", ""))), okAnswer(labServices()))
	client := probe.client(t, testLimits())
	for _, via := range []string{"evil.example.org", "203.0.113.9", "a/b", " "} {
		if _, err := client.ListNodes(ctx, via); !errors.Is(err, cucm.ErrProtocol) {
			t.Errorf("ListNodes via %q = %v, want ErrProtocol", via, err)
		}
		if _, err := client.ListServiceStates(ctx, via, nodesOf("h1")); !errors.Is(err, cucm.ErrProtocol) {
			t.Errorf("ListServiceStates via %q = %v, want ErrProtocol", via, err)
		}
	}
	if got := probe.requests(); len(got) != 0 {
		t.Fatalf("%d requests were sent: %+v", len(got), got)
	}
}

func TestAST_Charset_Latin1ByteIsDecodedToTheRune(t *testing.T) {
	// Catches: ISO-8859-1 bytes that are read as UTF-8 (an invalid-UTF-8 error or a garbled name),
	// a conversion that maps the byte to the wrong rune, and a name that is cut at the byte. The
	// invented service name holds the bytes E4 (a-umlaut), DC (U-umlaut), DF (sharp s) and FF (y-diaeresis).
	name := "Cisco äÜßÿ"
	probe := newASTProbe(t, okAnswer(""), okAnswer(labServices(labHost("h1", "0", labService(name, "1")))))
	got, err := probe.client(t, testLimits()).ListServiceStates(ctx, "", nodesOf("h1"))
	if err != nil || !reflect.DeepEqual(got.Hosts["h1"].Services, map[string]int{name: 1}) {
		t.Fatalf("services = %v, err %v; want the decoded name %q", got.Hosts["h1"].Services, err, name)
	}
}

func TestAST_Charset_ContentTypeDecidesWhatTheBodyIs(t *testing.T) {
	// Catches: a charset that is guessed instead of read: a missing charset or utf-8 must leave
	// UTF-8 bytes as they are (no double conversion into "Ã©"), any case of the label works, and a
	// charset that is neither utf-8 nor iso-8859-1 is refused with ErrProtocol.
	utf8Name := "Cisco café"
	utf8Body := []byte(labServices(labHost("h1", "0", labService(utf8Name, "1"))))
	cases := []struct {
		name        string
		contentType string
		body        []byte
		want        string // the service name, or "" for a refusal
	}{
		{"no-charset", "text/xml", utf8Body, utf8Name},
		{"utf-8", "text/xml; charset=utf-8", utf8Body, utf8Name},
		{"utf-8-upper-case", "text/xml;charset=UTF-8", utf8Body, utf8Name},
		{"empty-content-type", "", utf8Body, utf8Name},
		{"latin-1-lower-case", "text/xml;charset=iso-8859-1", latin1Bytes(string(utf8Body)), utf8Name},
		{"latin-1-quoted", `text/xml; charset="ISO-8859-1"`, latin1Bytes(string(utf8Body)), utf8Name},
		{"windows-1252", "text/xml;charset=windows-1252", latin1Bytes(string(utf8Body)), ""},
		{"utf-16", "text/xml;charset=utf-16", utf8Body, ""},
		{"latin-2", "text/xml;charset=ISO-8859-2", latin1Bytes(string(utf8Body)), ""},
		{"unreadable-content-type", "text/xml;;;charset", utf8Body, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			answer := astAnswer{http.StatusOK, c.contentType, c.body}
			got, err := answerClient(t, answer).ListServiceStates(ctx, "", nodesOf("h1"))
			if c.want == "" {
				onlyKind(t, err, cucm.ErrProtocol)
				return
			}
			if err != nil || !reflect.DeepEqual(got.Hosts["h1"].Services, map[string]int{c.want: 1}) {
				t.Fatalf("services = %v, err %v; want %q", got.Hosts["h1"].Services, err, c.want)
			}
		})
	}
}

func TestAST_Charset_XMLDeclarationLabelsAreAcceptedOnlyForTheTwoKnownOnes(t *testing.T) {
	// Catches: a CharsetReader that refuses the label that AST itself writes, or one that accepts
	// any label and so reads a foreign encoding as if it were UTF-8.
	body := func(label string) astAnswer {
		text := `<?xml version="1.0" encoding="` + label + `"?><PreCannedReplies ReturnCode="0"><getServiceInfoReply ReturnCode="0">` +
			labHost("h1", "0", labService("Cisco Tomcat", "1")) + `</getServiceInfoReply></PreCannedReplies>`
		return okAnswer(text)
	}
	for _, label := range []string{"ISO-8859-1", "iso-8859-1", "UTF-8", "utf-8"} {
		t.Run("accepts-"+label, func(t *testing.T) {
			got, err := answerClient(t, body(label)).ListServiceStates(ctx, "", nodesOf("h1"))
			if err != nil || got.Hosts["h1"].Services["Cisco Tomcat"] != 1 {
				t.Fatalf("ListServiceStates = %+v, %v", got, err)
			}
		})
	}
	for _, label := range []string{"windows-1252", "utf-16", "ISO-8859-15"} {
		t.Run("refuses-"+label, func(t *testing.T) {
			_, err := answerClient(t, body(label)).ListServiceStates(ctx, "", nodesOf("h1"))
			onlyKind(t, err, cucm.ErrProtocol)
		})
	}
}

func TestAST_ResponseLimit_AppliesToTheAnswer(t *testing.T) {
	// Catches: an AST answer that is read without the body limit (an endless answer would fill the
	// memory). A body one byte over the limit is ErrTooLarge, the exact limit passes.
	body := labCluster(labNode("h1", ""))
	for _, c := range []struct {
		name  string
		limit int64
		ok    bool
	}{{"exactly-the-limit", int64(len(body)), true}, {"one-byte-more", int64(len(body)) - 1, false}} {
		t.Run(c.name, func(t *testing.T) {
			limits := testLimits()
			limits.MaxResponseBytes = c.limit
			client := newASTProbe(t, okAnswer(body), okAnswer("")).client(t, limits)
			nodes, err := client.ListNodes(ctx, "")
			if c.ok {
				if err != nil || len(nodes) != 1 {
					t.Fatalf("ListNodes = %v, %v", nodes, err)
				}
				return
			}
			onlyKind(t, err, cucm.ErrTooLarge)
		})
	}
}

func TestAST_NoRedirectIsFollowed(t *testing.T) {
	// Catches: a redirect on AST that carries the basic auth header to another host.
	target := newASTProbe(t, okAnswer(labCluster(labNode("h1", ""))), okAnswer(""))
	redirect := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		w.Header().Set("Location", target.URL+"/ast/ASTIsapi.dll?GetClusterInfoList")
		w.WriteHeader(http.StatusFound)
	})
	nodes, err := redirect.client(t, testLimits()).ListNodes(ctx, "")
	if err == nil {
		t.Fatalf("ListNodes returned %v and no error", nodes)
	}
	if got := target.requests(); len(got) != 0 {
		t.Fatalf("the redirect target received %d requests with the login", len(got))
	}
}

func TestListNodes_RemembersTheFQDNsForTheAddressOfLaterRequests(t *testing.T) {
	// Catches: a ListNodes that does not hand the FQDNs of its answer to address. The domain
	// is test.invalid, a name that never resolves. Node h3 is reported with an FQDN outside the
	// domain: asking via h3 afterwards must be refused with ErrProtocol and send nothing. Without
	// the remembered FQDN the old rule would build h3.test.invalid and fail as ErrUnavailable.
	probe := newASTProbe(t, okAnswer(labCluster(labNode("h3", "h3.evil.invalid"))), okAnswer(labServices()))
	options := probe.options()
	options.DNSSuffix = "test.invalid"
	client := newClient(t, options, testLimits())
	if _, err := client.ListNodes(ctx, "h3"); errors.Is(err, cucm.ErrProtocol) {
		t.Fatalf("before the node list is known, h3 gets the old rule, got %v", err)
	}
	if _, err := client.ListNodes(ctx, ""); err != nil {
		t.Fatal(err)
	}
	before := len(probe.requests())
	_, err := client.ListNodes(ctx, "h3")
	onlyKind(t, err, cucm.ErrProtocol)
	_, err = client.ListServiceStates(ctx, "h3", nodesOf("h3"))
	onlyKind(t, err, cucm.ErrProtocol)
	if got := len(probe.requests()); got != before {
		t.Fatalf("%d requests were sent to a refused host", got-before)
	}
}

func TestAST_PacingDoesNotApplyToSOAPCalls(t *testing.T) {
	// Catches: a pacer that also holds back the Log Collection calls (SOAP calls are not
	// paced). With an interval of one hour, a SOAP call right after an AST call must still go
	// through. A paced SOAP call would wait for an hour, so the context guards the test.
	scenarioWith := scenario(t)
	fake := cucmfake.New(t, scenarioWith)
	limits := testLimits()
	limits.ASTInterval = time.Hour
	client := newClient(t, fake.Options(), limits)
	guard, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if _, err := client.ListNodes(guard, ""); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := client.ListServiceLogs(guard, publisherNode, nil); err != nil {
			t.Fatalf("a SOAP call after an AST call: %v", err)
		}
	}
}

func TestNewClient_ASTIntervalNotPositive_IsRefused(t *testing.T) {
	// Catches: a zero or negative interval that disables the pacing (it must be positive).
	for _, interval := range []time.Duration{0, -time.Second} {
		t.Run(interval.String(), func(t *testing.T) {
			fake := cucmfake.New(t, scenario(t))
			cluster := cucmfake.LoadCluster(t, fake.Options())
			limits := testLimits()
			limits.ASTInterval = interval
			if client, err := cucm.NewClient(cluster, cluster.Credentials, limits); err == nil {
				t.Fatalf("NewClient accepted ASTInterval %v: %v", interval, client)
			}
		})
	}
}
