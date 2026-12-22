package cucmfake

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"
	"text/template"
)

const (
	envelopeOpen = `<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/" ` +
		`xmlns:xsd="http://www.w3.org/2001/XMLSchema" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">` +
		`<soapenv:Body>`
	envelopeClose = `</soapenv:Body></soapenv:Envelope>`

	xmlContentType = "text/xml;charset=utf-8"

	templateFault      = "fault"
	templateFileReturn = "fileReturn"

	faultCodeServer      = "soapenv:Server"
	faultCodeGeneral     = "soapenv:Server.generalException"
	faultDetailEmpty     = `<detail />`
	faultDetailAxis1     = `<detail><ns1:stackTrace xmlns:ns1="http://xml.apache.org/axis/">synthetic stack trace</ns1:stackTrace><ns2:hostname xmlns:ns2="http://xml.apache.org/axis/">cucmfake</ns2:hostname></detail>`
	missingFileFormat    = "FileName %s do not exist"
	notAuthorizedFormat  = "%s is not authorized to access logcollectionservice2"
	unexpectedSubelement = "org.apache.axis2.databinding.ADBException: Unexpected subelement "

	// Axis2 packages the answers and faults of the Log Collection service as XOP. All ids are
	// synthetic and fixed, so that responses are the same in every run.
	axis2Boundary = "MIMEBoundaryurn_uuid_00000000000000000000000000000F11"
	axis2RootID   = "0.urn:uuid:00000000000000000000000000000F12@apache.org"

	// Axis1 packages the GetOneFile answer, also with synthetic ids.
	axis1Boundary = "----=_Part_0_100000000.1000000000000"
	axis1RootID   = "00000000000000000000000000000A01"
	axis1FileID   = "00000000000000000000000000000A02"

	// The file part carries a type by extension. text/plain for .txt is verified on CUCM 15.0.1. The
	// type of other extensions is unverified.
	textFileExtension = ".txt"
	textFileType      = "text/plain"
	otherFileType     = "application/octet-stream"

	crlf = "\r\n"

	responseTemplates = `
{{- define "listNodeServiceLogs" -}}
<ns1:listNodeServiceLogsResponse xmlns:ns1="http://schemas.cisco.com/ast/soap">
{{- range . -}}
<ns1:listNodeServiceLogsReturn><ns1:name>{{xml .Name}}</ns1:name>
{{- if .Services -}}
<ns1:ServiceLog>
{{- range .Services -}}
<ns1:item>{{xml .}}</ns1:item>
{{- end -}}
</ns1:ServiceLog>
{{- else -}}
<ns1:ServiceLog xsi:nil="1"/>
{{- end -}}
<ns1:SystemLog xsi:nil="1"/></ns1:listNodeServiceLogsReturn>
{{- end -}}
</ns1:listNodeServiceLogsResponse>
{{- end -}}

{{- define "selectLogFiles" -}}
<ns1:selectLogFilesResponse xmlns:ns1="http://schemas.cisco.com/ast/soap"><ns1:ResultSet><ns1:SchemaFileSelectionResult>
{{- if . -}}
<ns1:Node><ns1:name></ns1:name><ns1:ServiceList><ns1:ServiceLogs><ns1:name xsi:nil="1"/><ns1:SetOfFiles>
{{- range . -}}
<ns1:File><ns1:name>{{xml .Name}}</ns1:name><ns1:absolutepath>{{xml .AbsolutePath}}</ns1:absolutepath><ns1:filesize>{{len .Content}}</ns1:filesize><ns1:modifiedDate>{{xml .ModifiedDate}}</ns1:modifiedDate></ns1:File>
{{- end -}}
</ns1:SetOfFiles></ns1:ServiceLogs></ns1:ServiceList></ns1:Node>
{{- else -}}
<ns1:Node xsi:nil="1"/>
{{- end -}}
</ns1:SchemaFileSelectionResult></ns1:ResultSet></ns1:selectLogFilesResponse>
{{- end -}}

{{- define "fileReturn" -}}
<ns1:GetOneFileResponse soapenv:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/" xmlns:ns1="http://schemas.cisco.com/ast/soap"><DataHandler href="cid:{{xml .}}" xsi:type="ns2:DataHandler" xmlns:ns2="DimeGetFileService"/></ns1:GetOneFileResponse>
{{- end -}}

{{- define "fault" -}}
<soapenv:Fault><faultcode>{{xml .Code}}</faultcode><faultstring>{{xml .Text}}</faultstring>{{.Detail}}</soapenv:Fault>
{{- end -}}
`
)

var responses = template.Must(template.New("responses").Funcs(template.FuncMap{
	"xml": escapeXML,
}).Parse(responseTemplates + astTemplates))

// faultData fills the fault template. Detail is trusted markup from the constants above.
type faultData struct {
	Code   string
	Text   string
	Detail string
}

// escapeXML escapes text for the templates. It is not shared with cucm because that would be an import
// cycle: cucm/ast_pacing_internal_test.go imports cucmfake.
func escapeXML(value string) (string, error) {
	var escaped strings.Builder
	if err := xml.EscapeText(&escaped, []byte(value)); err != nil {
		return "", err
	}
	return escaped.String(), nil
}

// soapOperation returns the name of the first element inside the SOAP body, or "" if there is none.
func soapOperation(body []byte) string {
	decoder := xml.NewDecoder(bytes.NewReader(body))
	insideBody := false
	for {
		token, err := decoder.Token()
		if err != nil {
			return ""
		}
		start, isStart := token.(xml.StartElement)
		if !isStart {
			continue
		}
		if insideBody {
			return start.Name.Local
		}
		insideBody = start.Name.Local == "Body"
	}
}

// elementTexts returns the text of every element with the given name below the given parent. An
// empty parent accepts any parent. A malformed body yields what was read up to the error, which
// the caller then treats as not found.
func elementTexts(body []byte, parent, element string) []string {
	decoder := xml.NewDecoder(bytes.NewReader(body))
	var texts []string
	var open []string
	var current *strings.Builder
	for {
		token, err := decoder.Token()
		if err != nil {
			return texts
		}
		switch typed := token.(type) {
		case xml.StartElement:
			matches := typed.Name.Local == element &&
				(parent == "" || (len(open) > 0 && open[len(open)-1] == parent))
			open = append(open, typed.Name.Local)
			if matches {
				current = &strings.Builder{}
			}
		case xml.CharData:
			if current != nil {
				current.Write(typed)
			}
		case xml.EndElement:
			open = open[:len(open)-1]
			if current != nil {
				texts = append(texts, current.String())
				current = nil
			}
		}
	}
}

// criteriaChildren returns the names of the direct children of FileSelectionCriteria, in order.
func criteriaChildren(body []byte) []string {
	decoder := xml.NewDecoder(bytes.NewReader(body))
	var children []string
	inside := false
	depth := 0
	for {
		token, err := decoder.Token()
		if err != nil {
			return children
		}
		switch typed := token.(type) {
		case xml.StartElement:
			if !inside {
				inside = typed.Name.Local == "FileSelectionCriteria"
				continue
			}
			if depth == 0 {
				children = append(children, typed.Name.Local)
			}
			depth++
		case xml.EndElement:
			if inside && depth == 0 {
				return children
			}
			if inside {
				depth--
			}
		}
	}
}

// firstUnexpectedElement returns the first child that is not the one expected at its position, or
// "" if the children follow the expected order. Axis2 deserialises strictly in schema order.
func firstUnexpectedElement(got, expected []string) string {
	for index, name := range got {
		if index >= len(expected) || name != expected[index] {
			return name
		}
	}
	return ""
}

func renderEnvelope(name string, data any) ([]byte, error) {
	var body bytes.Buffer
	body.WriteString(envelopeOpen)
	if err := responses.ExecuteTemplate(&body, name, data); err != nil {
		return nil, err
	}
	body.WriteString(envelopeClose)
	return body.Bytes(), nil
}

// writeEnvelope answers with a rendered envelope. An Axis2 answer is wrapped in multipart/related
// like the Log Collection service does, any other one is plain XML.
func (s *Server) writeEnvelope(w http.ResponseWriter, status int, name string, data any, axis2 bool) {
	body, err := renderEnvelope(name, data)
	if err != nil {
		s.t.Errorf("cucmfake: rendering %s: %v", name, err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if axis2 {
		body = axis2Body(body)
		w.Header().Set("Content-Type", fmt.Sprintf(
			`multipart/related; boundary=%s; type="application/xop+xml"; start="<%s>"; start-info="text/xml"`,
			axis2Boundary, axis2RootID))
	} else {
		w.Header().Set("Content-Type", xmlContentType)
	}
	w.WriteHeader(status)
	if _, err := w.Write(body); err != nil {
		s.t.Logf("cucmfake: writing %s: %v", name, err)
	}
}

// axis2Body wraps an envelope as the single part of an Axis2 answer.
func axis2Body(envelope []byte) []byte {
	var body bytes.Buffer
	body.WriteString("--" + axis2Boundary + crlf)
	body.WriteString(`Content-Type: application/xop+xml; charset=utf-8; type="text/xml"` + crlf)
	body.WriteString("Content-Transfer-Encoding: binary" + crlf)
	body.WriteString("Content-ID: <" + axis2RootID + ">" + crlf + crlf)
	body.Write(envelope)
	body.WriteString(crlf + "--" + axis2Boundary + "--" + crlf)
	return body.Bytes()
}

// isAxis2 says whether the Log Collection service of an operation answers through Axis2.
func isAxis2(op string) bool {
	return op == opListNodeServiceLogs || op == opSelectLogFiles
}

func (s *Server) writeFault(w http.ResponseWriter, status int, op string, fault faultData) {
	s.writeEnvelope(w, status, templateFault, fault, isAxis2(op))
}

// htmlErrorPage has the shape of the page a starting CUCM 15.0.1 node answers with HTTP 404: HTML,
// no SOAP envelope, the status and the requested path in the text. The text is synthetic.
const htmlErrorPage = `<!-- custom error page --><html><head><title>Error</title></head><body>` +
	`<div id="content-header">HTTP Status 404 - The requested resource [/example/path] is not available</div>` +
	`<p><b>Description: </b> http.404 </p></body></html>`

func (s *Server) writeFailure(w http.ResponseWriter, op string, failure Failure) {
	if isAST(op) && failure.ASTReturnCode != 0 {
		s.writeAST(w, http.StatusOK, astCodeAnswer(op, failure.ASTReturnCode))
		return
	}
	if failure.HTMLPage {
		w.Header().Set("Content-Type", "text/html;charset=utf-8")
		w.WriteHeader(failure.Status)
		if _, err := io.WriteString(w, htmlErrorPage); err != nil {
			s.t.Logf("cucmfake: writing the html page for %s: %v", op, err)
		}
		return
	}
	if failure.SOAPFault != "" {
		fault := faultData{Code: faultCodeServer, Text: failure.SOAPFault, Detail: faultDetailEmpty}
		s.writeFault(w, failure.Status, op, fault)
		return
	}
	w.WriteHeader(failure.Status)
}

// writeAttachment answers GetOneFile as multipart/related in the shape of Axis1. A client may hang
// up on purpose in a test, so a write error is only logged.
func (s *Server) writeAttachment(w http.ResponseWriter, file File) {
	root, err := renderEnvelope(templateFileReturn, axis1FileID)
	if err != nil {
		s.t.Errorf("cucmfake: rendering %s: %v", templateFileReturn, err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	// The tab before boundary is part of the real header.
	w.Header().Set("Content-Type", fmt.Sprintf(
		"multipart/related; type=\"text/xml\"; start=\"<%s>\"; \tboundary=\"%s\"", axis1RootID, axis1Boundary))
	if err := writeParts(w, root, file); err != nil {
		s.t.Logf("cucmfake: writing %s: %v", file.AbsolutePath, err)
	}
}

// writeParts sends the answer of Axis1: a preamble line break, the envelope part and the file part.
func writeParts(w http.ResponseWriter, root []byte, file File) error {
	delimiter := "--" + axis1Boundary
	rootHead := crlf + delimiter + crlf + partHeaders("text/xml; charset=UTF-8", axis1RootID)
	if err := writeChunks(w, []byte(rootHead), root); err != nil {
		return err
	}
	// Flushing before the end of the body makes the server send it chunked, as CUCM does.
	_ = http.NewResponseController(w).Flush()
	fileHead := crlf + delimiter + crlf + partHeaders(fileType(file.AbsolutePath), axis1FileID)
	return writeChunks(w, []byte(fileHead), file.Content, []byte(crlf+delimiter+"--"+crlf))
}

// partHeaders returns the headers of a part with the spelling of Axis1, which is Content-Id.
func partHeaders(contentType, contentID string) string {
	return "Content-Type: " + contentType + crlf +
		"Content-Transfer-Encoding: binary" + crlf +
		"Content-Id: <" + contentID + ">" + crlf + crlf
}

func fileType(absolutePath string) string {
	if path.Ext(absolutePath) == textFileExtension {
		return textFileType
	}
	return otherFileType
}

func writeChunks(w io.Writer, chunks ...[]byte) error {
	for _, chunk := range chunks {
		if _, err := w.Write(chunk); err != nil {
			return err
		}
	}
	return nil
}
