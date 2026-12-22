package cucm

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"strings"
	"text/template"
)

const (
	// Cisco asks for this fixed time zone text, whatever the real zone is.
	timeZoneText = "Client: (GMT+0:0)Greenwich Mean Time-Europe/London"
	// windowLayout is the date format of the Log Collection service.
	windowLayout = "01/02/06 03:04 PM"

	// The selection criteria also hold fields for SFTP push, which this service never uses. The
	// service wants them present, so they carry fixed placeholders. The Password element is filled
	// from placeholderLogin as well. The service has accepted these placeholders so far (the same
	// values were sent before this refactor). Not verified: whether it requires the Password element
	// or ignores its value.
	placeholderLogin  = "unused"
	placeholderPort   = "22"
	placeholderFolder = "/tmp"

	envelopeStart = `<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/" ` +
		`xmlns:ns="{{.Namespace}}"><soapenv:Header/><soapenv:Body>`
	envelopeEnd = `</soapenv:Body></soapenv:Envelope>`

	templateListNodeServiceLogs = "listNodeServiceLogs"
	templateSelectLogFiles      = "selectLogFiles"
	templateGetOneFile          = "GetOneFile"

	// The Axis2 service rejects any other order of the selectLogFiles criteria than the one of the WSDL
	// (verified on CUCM 15.0.1).
	requestTemplates = `
{{- define "listNodeServiceLogs" -}}` + envelopeStart + `<ns:listNodeServiceLogs><ns:ListRequest></ns:ListRequest></ns:listNodeServiceLogs>` +
		envelopeEnd + `{{- end -}}

{{- define "selectLogFiles" -}}` + envelopeStart + `<ns:selectLogFiles><ns:FileSelectionCriteria>` +
		`<ns:ServiceLogs><ns:item>{{xml .Service}}</ns:item></ns:ServiceLogs><ns:SystemLogs/><ns:SearchStr></ns:SearchStr>` +
		`<ns:Frequency>OnDemand</ns:Frequency><ns:JobType>DownloadtoClient</ns:JobType>` +
		`<ns:ToDate>{{xml .To}}</ns:ToDate><ns:FromDate>{{xml .From}}</ns:FromDate>` +
		`<ns:TimeZone>{{xml .TimeZone}}</ns:TimeZone><ns:RelText>None</ns:RelText><ns:RelTime>0</ns:RelTime>` +
		`<ns:Port>{{xml .Port}}</ns:Port><ns:IPAddress></ns:IPAddress>` +
		`<ns:UserName>{{xml .Login}}</ns:UserName><ns:Password>{{xml .Login}}</ns:Password>` +
		`<ns:ZipInfo>false</ns:ZipInfo><ns:RemoteFolder>{{xml .Folder}}</ns:RemoteFolder>` +
		`</ns:FileSelectionCriteria></ns:selectLogFiles>` + envelopeEnd + `{{- end -}}

{{- define "GetOneFile" -}}` + envelopeStart + `<ns:GetOneFile><ns:FileName>{{xml .FileName}}</ns:FileName></ns:GetOneFile>` +
		envelopeEnd + `{{- end -}}
`
)

// soapOperation is one SOAP call of the Log Collection or file service. name is what error texts
// show and also the ID of the request template. action is the method part of the SOAPAction on port,
// and it differs from name in the case of one call.
type soapOperation struct {
	name   string
	port   string
	action string
}

var (
	opListNodeServiceLogs = soapOperation{
		name: templateListNodeServiceLogs, port: portTypeLog, action: "listNodeServiceLogs",
	}
	// The SOAPAction of this call is "SelectLogFiles" with a capital S, unlike its template and its name
	// in errors. This is the spelling that works on a test system and the one sent before; whether
	// the service rejects the lower-case form is not verified.
	opSelectLogFiles = soapOperation{
		name: templateSelectLogFiles, port: portTypeLog, action: "SelectLogFiles",
	}
	opGetOneFile = soapOperation{
		name: templateGetOneFile, port: portTypeFile, action: "GetOneFile",
	}
)

// soapAction is the SOAPAction value of the operation, without the quotes of the header.
func (o soapOperation) soapAction() string {
	return fmt.Sprintf(sxmlActionFormat, o.port, o.action)
}

// requests holds the fixed request templates. Values pass through XML escaping only.
var requests = template.Must(template.New("requests").Funcs(template.FuncMap{
	"xml": escapeXML,
}).Parse(requestTemplates))

func escapeXML(value string) (string, error) {
	var escaped strings.Builder
	if err := xml.EscapeText(&escaped, []byte(value)); err != nil {
		return "", err
	}
	return escaped.String(), nil
}

// requestData is the data of all templates. Unused fields stay empty.
type requestData struct {
	Namespace string
	Service   string
	TimeZone  string
	Port      string
	From      string
	To        string
	Login     string
	Folder    string
	FileName  string
}

// render fills the template name. The templates are fixed and parsed at init, and escapeXML cannot
// fail on a strings.Builder, so an error here is a programming error and panics. Deliberate: the
// templates are fixed and a test renders each one, so an error can only be a programming error.
func render(name string, data requestData) []byte {
	var body bytes.Buffer
	if err := requests.ExecuteTemplate(&body, name, data); err != nil {
		panic("cucm: render " + name + ": " + err.Error())
	}
	return body.Bytes()
}

// formatWindow returns the From and To texts, which are empty for a nil window.
func formatWindow(w *TimeWindow) (from, to string) {
	if w == nil {
		return "", ""
	}
	return w.From.UTC().Format(windowLayout), w.To.UTC().Format(windowLayout)
}
