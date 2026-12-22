package cucmfake_test

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

// The AST tests read the answers of the fake the way a client does: by their bytes and headers,
// and by decoding the XML. All names are invented.

const (
	astPath          = "/ast/ASTIsapi.dll"
	clusterQuery     = "GetClusterInfoList"
	servicesQuery    = "GetPreCannedInfo&Items=getServiceInfoRequest"
	astContentType   = "text/xml;charset=ISO-8859-1"
	unknownItemReply = `<item ErrorCode="3"/>`
)

// astGet sends a GET to the AST path with the given raw query and the login of the fake.
func astGet(t *testing.T, fake *cucmfake.Server, query string, withLogin bool) answer {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, fake.URL()+astPath+"?"+query, nil)
	if err != nil {
		t.Fatal(err)
	}
	if withLogin {
		request.SetBasicAuth(user, password)
	}
	response, err := fake.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return answer{response.StatusCode, response.Header.Get("Content-Type"), data}
}

func astFake(t *testing.T, nodes []cucmfake.Node, hosts []cucmfake.Host) *cucmfake.Server {
	t.Helper()
	return cucmfake.New(t, cucmfake.Scenario{Username: user, Password: password, Nodes: nodes, Hosts: hosts})
}

type xmlNode struct {
	HostName string `xml:"HostName,attr"`
	FQDN     string `xml:"FQDN,attr"`
}

type xmlCluster struct {
	XMLName   xml.Name  `xml:"GetClusterInformationListReply"`
	ErrorCode string    `xml:"ErrorCode,attr"`
	Nodes     []xmlNode `xml:"NodeList>Node"`
}

type xmlService struct {
	Name   string `xml:"ServiceName,attr"`
	Status string `xml:"ServiceStatus,attr"`
}

type xmlHost struct {
	Name     string       `xml:"Name,attr"`
	Code     string       `xml:"ReturnCode,attr"`
	Services []xmlService `xml:"Service"`
}

type xmlServices struct {
	XMLName xml.Name `xml:"PreCannedReplies"`
	Code    string   `xml:"ReturnCode,attr"`
	Reply   struct {
		Code  string    `xml:"ReturnCode,attr"`
		Count string    `xml:"NumOfHosts,attr"`
		Hosts []xmlHost `xml:"Host"`
	} `xml:"getServiceInfoReply"`
}

// decodeLatin1 turns the bytes of an ISO-8859-1 body into the text they stand for.
func decodeLatin1(body []byte) string {
	var text strings.Builder
	for _, b := range body {
		text.WriteRune(rune(b))
	}
	return text.String()
}

// decodeXML decodes a body that is already UTF-8 text. The document may declare an encoding.
func decodeXML(t *testing.T, text string, into any) {
	t.Helper()
	decoder := xml.NewDecoder(strings.NewReader(text))
	decoder.CharsetReader = func(_ string, input io.Reader) (io.Reader, error) { return input, nil }
	if err := decoder.Decode(into); err != nil {
		t.Fatalf("the answer is not the expected XML: %v\n%s", err, text)
	}
}

func TestAST_ClusterInfo_OneNodeAndSeveralNodes_AreServedAsNodeElementsInOrder(t *testing.T) {
	// Catches: a one-node answer that is not a list of one, a node that is lost or reordered, an FQDN
	// that is mixed up between nodes, and the form of a real answer: no XML declaration and a space
	// before each "=" in the Node attributes.
	cases := []struct {
		name  string
		nodes []cucmfake.Node
		want  []xmlNode
	}{
		{"one-node", []cucmfake.Node{{Name: "h1", FQDN: "h1.example.com"}}, []xmlNode{{"h1", "h1.example.com"}}},
		{"several-nodes", []cucmfake.Node{{Name: "h3", FQDN: "h3.example.com"}, {Name: "h1"}, {Name: "h2", FQDN: "h2.example.com"}},
			[]xmlNode{{"h3", "h3.example.com"}, {"h1", ""}, {"h2", "h2.example.com"}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := astGet(t, astFake(t, c.nodes, nil), clusterQuery, true)
			if got.status != http.StatusOK || got.contentType != astContentType {
				t.Fatalf("status %d, Content-Type %q; want 200 and %q", got.status, got.contentType, astContentType)
			}
			text := decodeLatin1(got.body)
			if !strings.HasPrefix(text, `<GetClusterInformationListReply ErrorCode="0"><NodeList>`) {
				t.Errorf("the answer starts with %q, want the root element without a declaration", text[:min(60, len(text))])
			}
			for _, node := range c.want {
				if !strings.Contains(text, `<Node HostName ="`+node.HostName+`" FQDN ="`+node.FQDN+`"  Role =`) {
					t.Errorf("no Node element in the real answer form for %+v in %s", node, text)
				}
			}
			var reply xmlCluster
			decodeXML(t, text, &reply)
			if reply.ErrorCode != "0" || len(reply.Nodes) != len(c.want) {
				t.Fatalf("reply = %+v, want ErrorCode 0 and %d nodes", reply, len(c.want))
			}
			for index, node := range c.want {
				if reply.Nodes[index] != node {
					t.Errorf("node %d = %+v, want %+v", index, reply.Nodes[index], node)
				}
			}
		})
	}
}

func TestAST_ServiceInfo_OneHostAndSeveralHosts_AreServedWithTheirServices(t *testing.T) {
	// Catches: a one-host answer that is not a list of one, a wrong NumOfHosts, a status that is
	// altered (all six raw values 0 to 5 must arrive as they are), the services of one host that
	// leak into another, a Host with a return code that still lists services, and the declaration
	// that a real answer starts with.
	hosts := []cucmfake.Host{
		{Name: "h1", Services: []cucmfake.Service{
			{Name: "Cisco CallManager", Status: 0}, {Name: "Cisco CTIManager", Status: 1}, {Name: "Cisco Tomcat", Status: 2},
			{Name: "Cisco AXL Tomcat", Status: 3}, {Name: "Cisco UDS Tomcat", Status: 4}, {Name: "Cisco SSOSP Tomcat", Status: 5},
		}},
		{Name: "h2", ReturnCode: 16, Services: []cucmfake.Service{{Name: "Cisco Tomcat", Status: 1}}},
		{Name: "h3.example.com", Services: []cucmfake.Service{{Name: "Cisco Tomcat", Status: 2}}},
	}
	for _, count := range []int{1, 3} {
		got := astGet(t, astFake(t, nil, hosts[:count]), servicesQuery, true)
		if got.status != http.StatusOK || got.contentType != astContentType {
			t.Fatalf("%d hosts: status %d, Content-Type %q", count, got.status, got.contentType)
		}
		text := decodeLatin1(got.body)
		if !strings.HasPrefix(text, `<?xml version="1.0"?><PreCannedReplies ReturnCode="0"`) {
			t.Errorf("%d hosts: the answer starts with %q", count, text[:min(60, len(text))])
		}
		var reply xmlServices
		decodeXML(t, text, &reply)
		if reply.Code != "0" || reply.Reply.Code != "0" || reply.Reply.Count != map[int]string{1: "1", 3: "3"}[count] || len(reply.Reply.Hosts) != count {
			t.Fatalf("%d hosts: reply = %+v", count, reply)
		}
		first := reply.Reply.Hosts[0]
		wantServices := []xmlService{
			{"Cisco CallManager", "0"}, {"Cisco CTIManager", "1"}, {"Cisco Tomcat", "2"},
			{"Cisco AXL Tomcat", "3"}, {"Cisco UDS Tomcat", "4"}, {"Cisco SSOSP Tomcat", "5"},
		}
		if first.Name != "h1" || first.Code != "0" || len(first.Services) != 6 {
			t.Fatalf("%d hosts: first host = %+v", count, first)
		}
		for index, want := range wantServices {
			if first.Services[index] != want {
				t.Errorf("service %d = %+v, want %+v", index, first.Services[index], want)
			}
		}
		if count == 3 {
			second, third := reply.Reply.Hosts[1], reply.Reply.Hosts[2]
			if second.Name != "h2" || second.Code != "16" || len(second.Services) != 0 {
				t.Errorf("second host = %+v, want code 16 and no services", second)
			}
			if third.Name != "h3.example.com" || third.Code != "0" || len(third.Services) != 1 || third.Services[0] != (xmlService{"Cisco Tomcat", "2"}) {
				t.Errorf("third host = %+v", third)
			}
		}
	}
}

func TestAST_Answers_AreLatin1BytesNotUTF8(t *testing.T) {
	// Catches: an answer in UTF-8 that carries an ISO-8859-1 Content-Type (the charset test of a
	// client would then pass for the wrong reason). The invented service name holds E9 (e-acute)
	// and FF (y-diaeresis), which must be single bytes.
	hosts := []cucmfake.Host{{Name: "h1", Services: []cucmfake.Service{{Name: "Café ÿ", Status: 1}}}}
	got := astGet(t, astFake(t, nil, hosts), servicesQuery, true)
	if !bytes.Contains(got.body, []byte("ServiceName=\"Caf\xe9 \xff\"")) {
		t.Fatalf("the body does not hold the single Latin-1 bytes: %q", got.body)
	}
	if bytes.Contains(got.body, []byte("\xc3")) {
		t.Fatalf("the body holds UTF-8 lead bytes: %q", got.body)
	}
}

func TestAST_Answers_EscapeXMLCharactersInNamesAndKeepTheDocumentWellFormed(t *testing.T) {
	// Catches: a name with a quote, an ampersand or an angle bracket that breaks the attribute or
	// the document, so that a client test fails for the fake's fault.
	odd := `h"1&<x>`
	nodes := []cucmfake.Node{{Name: odd, FQDN: `f"&.example.com`}}
	hosts := []cucmfake.Host{{Name: odd, Services: []cucmfake.Service{{Name: `Svc "A" & <B>`, Status: 1}}}}
	fake := astFake(t, nodes, hosts)
	var cluster xmlCluster
	decodeXML(t, decodeLatin1(astGet(t, fake, clusterQuery, true).body), &cluster)
	if len(cluster.Nodes) != 1 || cluster.Nodes[0] != (xmlNode{odd, `f"&.example.com`}) {
		t.Errorf("nodes = %+v", cluster.Nodes)
	}
	var services xmlServices
	decodeXML(t, decodeLatin1(astGet(t, fake, servicesQuery, true).body), &services)
	if len(services.Reply.Hosts) != 1 || services.Reply.Hosts[0].Name != odd || services.Reply.Hosts[0].Services[0].Name != `Svc "A" & <B>` {
		t.Errorf("services = %+v", services)
	}
}

// recordingT is a testing.TB that records Errorf instead of failing, so that the fake's own
// failure for a rune above U+00FF can be observed.
type recordingT struct {
	testing.TB
	mu     sync.Mutex
	errors []string
}

func (r *recordingT) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errors = append(r.errors, format)
}

func TestAST_RuneAboveLatin1_FailsTheTestAndAnswersHTTP500(t *testing.T) {
	// Catches: a fake that silently truncates or replaces a rune that ISO-8859-1 cannot carry, so
	// that a test sends a name the real interface could never send. U+0100 is the first rune above
	// the range (a limit of n + 1), U+20AC is the euro sign.
	for _, name := range []string{"Price Ā", "Price €"} {
		t.Run(fmt.Sprintf("%U", []rune(name)[len([]rune(name))-1]), func(t *testing.T) {
			recorder := &recordingT{TB: t}
			hosts := []cucmfake.Host{{Name: "h1", Services: []cucmfake.Service{{Name: name, Status: 1}}}}
			fake := cucmfake.New(recorder, cucmfake.Scenario{Username: user, Password: password, Hosts: hosts})
			got := astGet(t, fake, servicesQuery, true)
			if got.status != http.StatusInternalServerError {
				t.Errorf("status = %d, want 500", got.status)
			}
			recorder.mu.Lock()
			defer recorder.mu.Unlock()
			if len(recorder.errors) != 1 || !strings.Contains(recorder.errors[0], "ISO-8859-1") {
				t.Errorf("Errorf calls = %q, want exactly one that names ISO-8859-1", recorder.errors)
			}
		})
	}
}

func TestAST_UnknownQuery_AnswersItemErrorCode3WithHTTP200(t *testing.T) {
	// Catches: an unknown query that is answered with a SOAP fault, a 404 or a node list, and one
	// that is counted as a known operation. A test system answers `<item ErrorCode="3"/>` with 200.
	fake := astFake(t, []cucmfake.Node{{Name: "h1"}}, nil)
	for _, query := range []string{"", "GetPreCannedInfo&Items=other", "GetPreCannedInfo", "getclusterinfolist", "GetClusterInfoList&x=1", "Items=getServiceInfoRequest"} {
		got := astGet(t, fake, query, true)
		if got.status != http.StatusOK || got.contentType != astContentType || string(got.body) != unknownItemReply {
			t.Errorf("query %q: status %d type %q body %q; want 200, %q, %q", query, got.status, got.contentType, got.body, astContentType, unknownItemReply)
		}
	}
	if fake.Requests("GetClusterInfoList") != 0 || fake.Requests("getServiceInfoRequest") != 0 {
		t.Errorf("an unknown query was counted as a known operation")
	}
}

func TestAST_PostToTheASTPath_AnswersTheUnknownItem(t *testing.T) {
	// Catches: a POST that is served as a query (AST is read with GET only).
	fake := astFake(t, []cucmfake.Node{{Name: "h1"}}, nil)
	got := post(t, fake, astPath+"?"+clusterQuery, "")
	if got.status != http.StatusOK || string(got.body) != unknownItemReply {
		t.Fatalf("status %d body %q, want 200 and %q", got.status, got.body, unknownItemReply)
	}
}

func TestAST_WrongOrMissingLogin_Answers401AndStillCountsTheRequest(t *testing.T) {
	// Catches: AST answers without a login check, and a rejected request that is not counted (the
	// tests of "one request only" would pass for the wrong reason).
	fake := astFake(t, []cucmfake.Node{{Name: "h1"}}, []cucmfake.Host{{Name: "h1"}})
	if got := astGet(t, fake, clusterQuery, false); got.status != http.StatusUnauthorized {
		t.Errorf("without login: status %d, want 401", got.status)
	}
	if got := astGet(t, fake, servicesQuery, false); got.status != http.StatusUnauthorized {
		t.Errorf("without login: status %d, want 401", got.status)
	}
	if fake.Requests("GetClusterInfoList") != 1 || fake.Requests("getServiceInfoRequest") != 1 {
		t.Errorf("requests = %d and %d, want 1 and 1", fake.Requests("GetClusterInfoList"), fake.Requests("getServiceInfoRequest"))
	}
}

func TestAST_Requests_AreCountedPerOperation(t *testing.T) {
	// Catches: one counter for both calls, and a call that is not counted.
	fake := astFake(t, []cucmfake.Node{{Name: "h1"}}, []cucmfake.Host{{Name: "h1"}})
	astGet(t, fake, clusterQuery, true)
	astGet(t, fake, clusterQuery, true)
	astGet(t, fake, servicesQuery, true)
	if fake.Requests("GetClusterInfoList") != 2 || fake.Requests("getServiceInfoRequest") != 1 {
		t.Fatalf("requests = %d and %d, want 2 and 1", fake.Requests("GetClusterInfoList"), fake.Requests("getServiceInfoRequest"))
	}
}

func TestAST_FailNext_ReturnCode_IsABareCodeElementWithHTTP200Once(t *testing.T) {
	// Catches: a scripted code that is sent with the status of the Failure instead of 200, one that
	// keeps the form of a real answer wrong (the service answer is a bare PreCannedReplies, the node answer has
	// the code as ErrorCode), one that is not consumed after one request, and one that leaks into
	// the other operation. Status 500 is what FailNext defaults to.
	fake := astFake(t, []cucmfake.Node{{Name: "h1"}}, []cucmfake.Host{{Name: "h1", Services: []cucmfake.Service{{Name: "Cisco Tomcat", Status: 1}}}})
	fake.FailNext("getServiceInfoRequest", cucmfake.Failure{ASTReturnCode: 14})
	fake.FailNext("getServiceInfoRequest", cucmfake.Failure{ASTReturnCode: 10, Status: http.StatusBadGateway})
	fake.FailNext("GetClusterInfoList", cucmfake.Failure{ASTReturnCode: 3})
	first := astGet(t, fake, servicesQuery, true)
	if first.status != http.StatusOK || first.contentType != astContentType ||
		string(first.body) != `<?xml version="1.0"?><PreCannedReplies ReturnCode="14" PrimaryAMC="h1" SecondaryAMC="null"/>` {
		t.Errorf("first = %d %q %q", first.status, first.contentType, first.body)
	}
	second := astGet(t, fake, servicesQuery, true)
	if second.status != http.StatusOK || !strings.Contains(string(second.body), `<PreCannedReplies ReturnCode="10" `) {
		t.Errorf("second = %d %q, want code 10 with HTTP 200", second.status, second.body)
	}
	cluster := astGet(t, fake, clusterQuery, true)
	if cluster.status != http.StatusOK || string(cluster.body) != `<GetClusterInformationListReply ErrorCode="3"/>` {
		t.Errorf("cluster = %d %q", cluster.status, cluster.body)
	}
	if third := astGet(t, fake, servicesQuery, true); !strings.Contains(string(third.body), `<Host Name="h1" ReturnCode="0"`) {
		t.Errorf("the third request still fails: %q", third.body)
	}
}

func TestAST_FailNext_HTMLPage_Is404HTMLNotAnASTAnswer(t *testing.T) {
	// Catches: a starting node that is simulated with XML (the client would then parse it), a lost
	// status, and a lost HTML content type.
	fake := astFake(t, []cucmfake.Node{{Name: "h1"}}, nil)
	for _, query := range []string{clusterQuery, servicesQuery} {
		op := map[string]string{clusterQuery: "GetClusterInfoList", servicesQuery: "getServiceInfoRequest"}[query]
		fake.FailNext(op, cucmfake.Failure{Status: http.StatusNotFound, HTMLPage: true})
		got := astGet(t, fake, query, true)
		if got.status != http.StatusNotFound || !strings.HasPrefix(got.contentType, "text/html") || !strings.Contains(string(got.body), "<html>") {
			t.Errorf("%s: status %d type %q body %q; want a 404 HTML page", op, got.status, got.contentType, got.body)
		}
	}
}

func TestAST_ScenarioIsCopied_LaterChangesOfTheCallersSlicesDoNotReachTheServer(t *testing.T) {
	// Catches: a Hosts slice or a Services slice that is shared with the caller, so that a test
	// that reuses its scenario changes the answers of a running fake.
	hosts := []cucmfake.Host{{Name: "h1", Services: []cucmfake.Service{{Name: "Cisco Tomcat", Status: 1}}}}
	fake := astFake(t, []cucmfake.Node{{Name: "h1"}}, hosts)
	hosts[0].Name = "changed"
	hosts[0].Services[0].Status = 5
	var reply xmlServices
	decodeXML(t, decodeLatin1(astGet(t, fake, servicesQuery, true).body), &reply)
	if got := reply.Reply.Hosts[0]; got.Name != "h1" || got.Services[0].Status != "1" {
		t.Fatalf("host = %+v, want the values at New", got)
	}
}

func TestAST_NoHostsAndNoNodes_ServeEmptyLists(t *testing.T) {
	// Catches: a template that fails or prints a broken document for an empty scenario; the node
	// list is then an empty NodeList and the service answer has NumOfHosts 0.
	fake := astFake(t, nil, nil)
	var cluster xmlCluster
	decodeXML(t, decodeLatin1(astGet(t, fake, clusterQuery, true).body), &cluster)
	var services xmlServices
	decodeXML(t, decodeLatin1(astGet(t, fake, servicesQuery, true).body), &services)
	if len(cluster.Nodes) != 0 || services.Reply.Count != "0" || len(services.Reply.Hosts) != 0 {
		t.Fatalf("cluster %+v services %+v, want both empty", cluster, services)
	}
}
