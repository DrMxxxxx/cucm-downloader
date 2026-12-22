package cucmfake_test

import (
	"bytes"
	"encoding/xml"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

const (
	user     = "fake-user"
	password = "Fake-pw-9Zk2" // synthetic test value, allowlisted in .gitleaks.toml

	logPath  = "/logcollectionservice2/services/LogCollectionPortTypeService"
	filePath = "/logcollectionservice/services/DimeGetFileService"

	existing = "/var/log/active/x/one.txt"
	content  = "line one\nline two\n"

	envelopeHead = `<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"><soapenv:Body>`
	envelopeFoot = `</soapenv:Body></soapenv:Envelope>`
)

func newFake(t *testing.T, files ...cucmfake.File) *cucmfake.Server {
	t.Helper()
	return cucmfake.New(t, cucmfake.Scenario{
		Username: user, Password: password,
		Nodes:       []cucmfake.Node{{Name: "n1", Usage: "Publisher"}},
		ServiceLogs: []string{"Svc"},
		Files:       files,
	})
}

func oneFile() cucmfake.File {
	return cucmfake.File{Service: "Svc", Name: "one.txt", AbsolutePath: existing, ModifiedDate: "d", Content: []byte(content)}
}

// answer is a response with its body read.
type answer struct {
	status      int
	contentType string
	body        []byte
}

func post(t *testing.T, fake *cucmfake.Server, path, body string) answer {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, fake.URL()+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.SetBasicAuth(user, password)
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

// wsdlOrder is the order of the selection criteria in log.wsdl.
var wsdlOrder = []string{
	"ServiceLogs", "SystemLogs", "SearchStr", "Frequency", "JobType", "ToDate", "FromDate", "TimeZone",
	"RelText", "RelTime", "Port", "IPAddress", "UserName", "Password", "ZipInfo", "RemoteFolder",
}

func selectRequest(children []string) string {
	var b strings.Builder
	b.WriteString(`<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/" xmlns:ns="urn:x"><soapenv:Header/><soapenv:Body>` +
		`<ns:selectLogFiles><ns:FileSelectionCriteria>`)
	for _, name := range children {
		if name == "ServiceLogs" {
			b.WriteString(`<ns:ServiceLogs><ns:item>Svc</ns:item></ns:ServiceLogs>`)
			continue
		}
		b.WriteString("<ns:" + name + "></ns:" + name + ">")
	}
	b.WriteString(`</ns:FileSelectionCriteria></ns:selectLogFiles></soapenv:Body></soapenv:Envelope>`)
	return b.String()
}

// moved returns a copy of order with the element at index from placed so that it ends at index to.
func moved(order []string, from, to int) []string {
	rest := append([]string(nil), order[:from]...)
	rest = append(rest, order[from+1:]...)
	out := append([]string(nil), rest[:to]...)
	out = append(out, order[from])
	return append(out, rest[to:]...)
}

// firstPart returns the first part of a multipart answer, and fails if the answer is not Axis2 shaped.
func firstPart(t *testing.T, a answer) string {
	t.Helper()
	mediaType, params, err := mime.ParseMediaType(a.contentType)
	if err != nil || mediaType != "multipart/related" || params["boundary"] == "" {
		t.Fatalf("Content-Type = %q, want multipart/related with a boundary (%v)", a.contentType, err)
	}
	part, err := multipart.NewReader(bytes.NewReader(a.body), params["boundary"]).NextRawPart()
	if err != nil {
		t.Fatalf("no first part: %v", err)
	}
	if part.Header.Get("Content-ID") == "" {
		t.Errorf("the part has no Content-ID header")
	}
	data, err := io.ReadAll(part)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// faultstring returns the text of the faultstring element, or "" if there is none.
func faultstring(t *testing.T, envelope string) string {
	t.Helper()
	decoder := xml.NewDecoder(strings.NewReader(envelope))
	for {
		token, err := decoder.Token()
		if err != nil {
			return ""
		}
		if start, ok := token.(xml.StartElement); ok && start.Name.Local == "faultstring" {
			var text string
			if err := decoder.DecodeElement(&text, &start); err != nil {
				t.Fatal(err)
			}
			return text
		}
	}
}

func TestSelectLogFiles_WrongOrderOfTheCriteria_AnswersTheAxis2Fault(t *testing.T) {
	// Catches: a fake that accepts any order (the first probe passed offline and failed live), a
	// fault in plain XML instead of multipart, a wrong text or a status other than 500. Axis2
	// stops at the first element that is not the expected one.
	cases := []struct {
		name     string
		children []string
		want     string
	}{
		// The old order of the client: TimeZone ahead of ToDate. Position 6 expects ToDate, so
		// the first mismatch is TimeZone.
		{"timezone-before-the-dates", moved(wsdlOrder, 7, 5), "TimeZone"},
		// Position 1 expects ServiceLogs.
		{"first-two-swapped", moved(wsdlOrder, 1, 0), "SystemLogs"},
		{"last-moved-first", moved(wsdlOrder, 15, 0), "RemoteFolder"},
		// All 16 right, a 17th follows: n + 1.
		{"extra-element-at-the-end", append(append([]string(nil), wsdlOrder...), "Extra"), "Extra"},
		{"wrong-element-in-the-middle", append(append([]string(nil), wsdlOrder[:3]...), "Bogus"), "Bogus"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fake := newFake(t, oneFile())
			a := post(t, fake, logPath, selectRequest(c.children))
			if a.status != http.StatusInternalServerError {
				t.Fatalf("status = %d, want 500", a.status)
			}
			text := faultstring(t, firstPart(t, a))
			want := "org.apache.axis2.databinding.ADBException: Unexpected subelement " + c.want
			if text != want {
				t.Fatalf("faultstring = %q, want %q", text, want)
			}
		})
	}
}

func TestSelectLogFiles_RightOrder_AnswersMultipartWithTheFileAndAnEmptyNodeName(t *testing.T) {
	// Catches: a fake that rejects the right order, an answer that is no multipart, a node name
	// that is filled (the real one is empty), or a wrong size (the length of the content, 18).
	fake := newFake(t, oneFile())
	a := post(t, fake, logPath, selectRequest(wsdlOrder))
	if a.status != http.StatusOK {
		t.Fatalf("status = %d, want 200", a.status)
	}
	envelope := firstPart(t, a)
	for _, fragment := range []string{
		`<ns1:Node><ns1:name></ns1:name>`,
		`<ns1:name>one.txt</ns1:name><ns1:absolutepath>` + existing + `</ns1:absolutepath><ns1:filesize>18</ns1:filesize><ns1:modifiedDate>d</ns1:modifiedDate>`,
	} {
		if !strings.Contains(envelope, fragment) {
			t.Errorf("envelope lacks %s\n%s", fragment, envelope)
		}
	}
}

func TestSelectLogFiles_NoMatchingFile_AnswersANilNode(t *testing.T) {
	// Catches: an empty Node element or a File-less list where the real service answers
	// xsi:nil, which hides the nil handling of the client.
	fake := newFake(t)
	a := post(t, fake, logPath, selectRequest(wsdlOrder))
	if a.status != http.StatusOK {
		t.Fatalf("status = %d, want 200", a.status)
	}
	envelope := firstPart(t, a)
	if !strings.Contains(envelope, `<ns1:SchemaFileSelectionResult><ns1:Node xsi:nil="1"/></ns1:SchemaFileSelectionResult>`) {
		t.Errorf("no nil Node in\n%s", envelope)
	}
	if strings.Contains(envelope, "<ns1:File>") {
		t.Errorf("a File element in an empty result\n%s", envelope)
	}
}

func TestGetOneFile_MissingFile_AnswersThePlainAxis1FaultNamingTheFile(t *testing.T) {
	// Catches: a missing-file fault in multipart (the real one is plain text/xml), a text that
	// does not name the file ("FileName <path> do not exist"), a status other than 500 and a
	// faultcode other than the one of Axis1.
	fake := newFake(t, oneFile())
	body := envelopeHead + `<ns:GetOneFile xmlns:ns="urn:x"><ns:FileName>/var/log/none.txt</ns:FileName></ns:GetOneFile>` + envelopeFoot
	a := post(t, fake, filePath, body)
	if a.status != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", a.status)
	}
	if a.contentType != "text/xml;charset=utf-8" {
		t.Fatalf("Content-Type = %q, want text/xml;charset=utf-8", a.contentType)
	}
	if text := faultstring(t, string(a.body)); text != "FileName /var/log/none.txt do not exist" {
		t.Fatalf("faultstring = %q", text)
	}
	if !strings.Contains(string(a.body), "<faultcode>soapenv:Server.generalException</faultcode>") {
		t.Errorf("faultcode missing in\n%s", a.body)
	}
}

func TestGetOneFile_ExistingFile_AnswersAxis1MultipartWithTheFileInTheSecondPart(t *testing.T) {
	// Catches: the old plain shape, a missing leading CRLF or tab before the quoted boundary
	// (the spellings a client must cope with), and a file part that is not the second part or
	// not byte-exact.
	fake := newFake(t, oneFile())
	body := envelopeHead + `<ns:GetOneFile xmlns:ns="urn:x"><ns:FileName>` + existing + `</ns:FileName></ns:GetOneFile>` + envelopeFoot
	a := post(t, fake, filePath, body)
	if a.status != http.StatusOK {
		t.Fatalf("status = %d, want 200", a.status)
	}
	if !strings.Contains(a.contentType, "; \tboundary=\"") {
		t.Errorf("Content-Type = %q, want a tab and a quoted boundary", a.contentType)
	}
	if !bytes.HasPrefix(a.body, []byte("\r\n--")) {
		t.Errorf("the body does not start with CRLF and a delimiter: %q", a.body[:min(10, len(a.body))])
	}
	_, params, err := mime.ParseMediaType(a.contentType)
	if err != nil {
		t.Fatalf("Content-Type: %v", err)
	}
	reader := multipart.NewReader(bytes.NewReader(a.body), params["boundary"])
	root, err := reader.NextRawPart()
	if err != nil || root.Header.Get("Content-Id") == "" {
		t.Fatalf("root part: %v", err)
	}
	file, err := reader.NextRawPart()
	if err != nil {
		t.Fatalf("file part: %v", err)
	}
	data, _ := io.ReadAll(file)
	if string(data) != content {
		t.Fatalf("file part = %q, want %q", data, content)
	}
	if got := file.Header.Get("Content-Type"); got != "text/plain" {
		t.Errorf("file Content-Type = %q, want text/plain for .txt", got)
	}
}

func TestListings_ContentTypes_ListNodeServiceLogsIsMultipart(t *testing.T) {
	// Catches: listNodeServiceLogs left plain, the second operation of the Log Collection service.
	fake := newFake(t)
	logs := post(t, fake, logPath, envelopeHead+`<ns:listNodeServiceLogs xmlns:ns="urn:x"/>`+envelopeFoot)
	if logs.status != http.StatusOK {
		t.Fatalf("status = %d", logs.status)
	}
	if envelope := firstPart(t, logs); !strings.Contains(envelope, "<ns1:item>Svc</ns1:item>") {
		t.Errorf("no service in\n%s", envelope)
	}
}

func TestFailNext_Fault_IsMultipartForTheLogCollectionServiceAndPlainForTheOthers(t *testing.T) {
	// Catches: scripted faults that ignore the transport of their service: Axis2 faults are
	// multipart, GetOneFile faults are plain.
	fake := newFake(t, oneFile())
	cases := []struct {
		op, path  string
		multipart bool
	}{
		{"listNodeServiceLogs", logPath, true},
		{"selectLogFiles", logPath, true},
		{"GetOneFile", filePath, false},
	}
	for _, c := range cases {
		fake.FailNext(c.op, cucmfake.Failure{SOAPFault: "boom " + c.op})
	}
	for _, c := range cases {
		a := post(t, fake, c.path, envelopeHead+`<ns:`+c.op+` xmlns:ns="urn:x"/>`+envelopeFoot)
		if a.status != http.StatusInternalServerError {
			t.Fatalf("%s: status = %d", c.op, a.status)
		}
		envelope := string(a.body)
		if c.multipart {
			envelope = firstPart(t, a)
		} else if strings.HasPrefix(a.contentType, "multipart/") {
			t.Fatalf("%s: Content-Type = %q, want plain XML", c.op, a.contentType)
		}
		if text := faultstring(t, envelope); text != "boom "+c.op {
			t.Errorf("%s: faultstring = %q, want %q", c.op, text, "boom "+c.op)
		}
	}
}

// serviceLogsEnvelope asks a fake with the given scenario for listNodeServiceLogs and returns the
// envelope of the answer.
func serviceLogsEnvelope(t *testing.T, nodes []cucmfake.Node, services []string, empty bool) string {
	t.Helper()
	fake := cucmfake.New(t, cucmfake.Scenario{
		Username: user, Password: password, Nodes: nodes, ServiceLogs: services, EmptyServiceLists: empty,
	})
	a := post(t, fake, logPath, envelopeHead+`<ns:listNodeServiceLogs xmlns:ns="urn:x"/>`+envelopeFoot)
	if a.status != http.StatusOK {
		t.Fatalf("status = %d", a.status)
	}
	return firstPart(t, a)
}

func TestListNodeServiceLogs_PublisherShape_OneBlockPerNodeNamedByFQDNWithTheServices(t *testing.T) {
	// Catches: one block for the first node only (the old shape), a node named by its short name
	// although it has an FQDN (the real Publisher names every node by FQDN), no fall back to the
	// short name for a node without FQDN, a changed order of nodes or services.
	nodes := []cucmfake.Node{
		{Name: "n1", Usage: "Publisher", FQDN: "n1.example.test"},
		{Name: "n2", Usage: "Subscriber"},
		{Name: "n3", Usage: "Subscriber", FQDN: "n3.example.test"},
	}
	envelope := serviceLogsEnvelope(t, nodes, []string{"Svc", "Other"}, false)
	const services = `<ns1:ServiceLog><ns1:item>Svc</ns1:item><ns1:item>Other</ns1:item></ns1:ServiceLog><ns1:SystemLog xsi:nil="1"/></ns1:listNodeServiceLogsReturn>`
	want := `<ns1:listNodeServiceLogsResponse xmlns:ns1="http://schemas.cisco.com/ast/soap">` +
		`<ns1:listNodeServiceLogsReturn><ns1:name>n1.example.test</ns1:name>` + services +
		`<ns1:listNodeServiceLogsReturn><ns1:name>n2</ns1:name>` + services +
		`<ns1:listNodeServiceLogsReturn><ns1:name>n3.example.test</ns1:name>` + services +
		`</ns1:listNodeServiceLogsResponse>`
	if !strings.Contains(envelope, want) {
		t.Errorf("envelope lacks\n%s\nin\n%s", want, envelope)
	}
}

func TestListNodeServiceLogs_EmptyServiceLists_EveryBlockHasANilServiceList(t *testing.T) {
	// Catches: the flag being ignored (the Subscriber would list services), a block that is left
	// out for an empty list, and an empty ServiceLog element instead of the nil one of a real answer.
	nodes := []cucmfake.Node{{Name: "n1", FQDN: "n1.example.test"}, {Name: "n2"}}
	envelope := serviceLogsEnvelope(t, nodes, []string{"Svc"}, true)
	const tail = `<ns1:ServiceLog xsi:nil="1"/><ns1:SystemLog xsi:nil="1"/></ns1:listNodeServiceLogsReturn>`
	want := `<ns1:listNodeServiceLogsReturn><ns1:name>n1.example.test</ns1:name>` + tail +
		`<ns1:listNodeServiceLogsReturn><ns1:name>n2</ns1:name>` + tail + `</ns1:listNodeServiceLogsResponse>`
	if !strings.Contains(envelope, want) {
		t.Errorf("envelope lacks\n%s\nin\n%s", want, envelope)
	}
	if strings.Contains(envelope, "<ns1:item>") {
		t.Errorf("a service is listed although the lists are empty:\n%s", envelope)
	}
}

func TestListNodeServiceLogs_NoServicesInTheScenario_RendersTheNilListToo(t *testing.T) {
	// Catches: an empty ServiceLogs that renders `<ServiceLog></ServiceLog>`, which is a different
	// shape from the nil one that a real answer holds.
	envelope := serviceLogsEnvelope(t, []cucmfake.Node{{Name: "n1"}}, nil, false)
	want := `<ns1:listNodeServiceLogsReturn><ns1:name>n1</ns1:name><ns1:ServiceLog xsi:nil="1"/>`
	if !strings.Contains(envelope, want) {
		t.Errorf("envelope lacks %s\n%s", want, envelope)
	}
}
