package cucm

import (
	"strings"
	"testing"
)

const (
	testEnvelopeStart = `<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/" ` +
		`xmlns:ns="http://schemas.cisco.com/ast/soap"><soapenv:Header/><soapenv:Body>`
	testEnvelopeEnd = `</soapenv:Body></soapenv:Envelope>`
)

func TestRender_EveryOperationTemplate_ProducesItsEnvelope(t *testing.T) {
	// Catches: a template ID that no longer exists in requestTemplates (render would panic at the first
	// request instead of in a test), and a body that is cut or lacks its method element.
	data := requestData{
		Namespace: sxmlNamespace, Service: "Svc", TimeZone: "TZ", Port: "22",
		From: "F", To: "T", Login: "unused", Folder: "/tmp", FileName: "/a.gz",
	}
	tests := []struct {
		operation soapOperation
		wantBody  string
	}{
		{opListNodeServiceLogs, `<ns:listNodeServiceLogs><ns:ListRequest></ns:ListRequest></ns:listNodeServiceLogs>`},
		{opSelectLogFiles, `<ns:selectLogFiles><ns:FileSelectionCriteria>` +
			`<ns:ServiceLogs><ns:item>Svc</ns:item></ns:ServiceLogs><ns:SystemLogs/><ns:SearchStr></ns:SearchStr>` +
			`<ns:Frequency>OnDemand</ns:Frequency><ns:JobType>DownloadtoClient</ns:JobType>` +
			`<ns:ToDate>T</ns:ToDate><ns:FromDate>F</ns:FromDate>` +
			`<ns:TimeZone>TZ</ns:TimeZone><ns:RelText>None</ns:RelText><ns:RelTime>0</ns:RelTime>` +
			`<ns:Port>22</ns:Port><ns:IPAddress></ns:IPAddress>` +
			`<ns:UserName>unused</ns:UserName><ns:Password>unused</ns:Password>` +
			`<ns:ZipInfo>false</ns:ZipInfo><ns:RemoteFolder>/tmp</ns:RemoteFolder>` +
			`</ns:FileSelectionCriteria></ns:selectLogFiles>`},
		{opGetOneFile, `<ns:GetOneFile><ns:FileName>/a.gz</ns:FileName></ns:GetOneFile>`},
	}
	for _, test := range tests {
		t.Run(test.operation.name, func(t *testing.T) {
			got := string(render(test.operation.name, data))
			want := testEnvelopeStart + test.wantBody + testEnvelopeEnd
			if got != want {
				t.Fatalf("render(%q):\n got %s\nwant %s", test.operation.name, got, want)
			}
		})
	}
}

func TestRender_UnknownTemplate_Panics(t *testing.T) {
	// Catches: a render that swallows a template error and sends an empty body.
	defer func() {
		got, _ := recover().(string)
		if !strings.HasPrefix(got, "cucm: render noSuchTemplate: ") {
			t.Fatalf("panic = %q, want a message that starts with %q", got, "cucm: render noSuchTemplate: ")
		}
	}()
	render("noSuchTemplate", requestData{})
	t.Fatal("render of an unknown template did not panic")
}

func TestSOAPOperation_Table_KeepsNameTemplateAndActionApart(t *testing.T) {
	// Catches: the SelectLogFiles action spelled like its template (the service needs the capital S),
	// and an error-text name that drifts from today's.
	tests := []struct {
		operation                  soapOperation
		name, template, wantAction string
	}{
		{opListNodeServiceLogs, "listNodeServiceLogs", "listNodeServiceLogs",
			"http://schemas.cisco.com/ast/soap/action/#LogCollectionPort#listNodeServiceLogs"},
		{opSelectLogFiles, "selectLogFiles", "selectLogFiles",
			"http://schemas.cisco.com/ast/soap/action/#LogCollectionPort#SelectLogFiles"},
		{opGetOneFile, "GetOneFile", "GetOneFile",
			"http://schemas.cisco.com/ast/soap/action/#DimeGetFileServicePort#GetOneFile"},
	}
	for _, test := range tests {
		if test.operation.name != test.name || test.operation.name != test.template {
			t.Errorf("%s: name %q, template %q; want %q, %q",
				test.name, test.operation.name, test.operation.name, test.name, test.template)
		}
		if got := test.operation.soapAction(); got != test.wantAction {
			t.Errorf("%s: action %q, want %q", test.name, got, test.wantAction)
		}
	}
}
