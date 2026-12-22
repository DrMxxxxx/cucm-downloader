package cucmfake

import (
	"bytes"
	"fmt"
	"net/http"
)

const (
	// astContentType is what the real AST interface sends, also for errors.
	astContentType = "text/xml;charset=ISO-8859-1"

	// unknownASTItem is the answer to a query that AST does not know.
	unknownASTItem = `<item ErrorCode="3"/>`

	astServiceCodeFormat = `<?xml version="1.0"?><PreCannedReplies ReturnCode="%d" PrimaryAMC="h1" SecondaryAMC="null"/>`
	astClusterCodeFormat = `<GetClusterInformationListReply ErrorCode="%d"/>`

	// astTemplates holds the AST answers in the form of a CUCM 15.0.1 test system: the node list
	// has no XML declaration and a space before each "=", the service answer has a declaration
	// without encoding. The timestamp is fixed, so that answers are the same in every run.
	astTemplates = `
{{- define "GetClusterInfoList" -}}
<GetClusterInformationListReply ErrorCode="0"><NodeList>
{{- range . -}}
<Node HostName ="{{xml .Name}}" FQDN ="{{xml .FQDN}}"  Role ="CUCM Voice/Video" productTypeId ="1" DNSResolved ="true" ASTAlive ="true" />
{{- end -}}
</NodeList></GetClusterInformationListReply>
{{- end -}}

{{- define "getServiceInfoRequest" -}}
<?xml version="1.0"?><PreCannedReplies ReturnCode="0" CollectingRate="30" AMC="h1" RisDc="h1"><getServiceInfoReply ReturnCode="0" ErrorMessage="" Timestamp="1700000000" NumOfHosts="{{len .}}">
{{- range . -}}
<Host Name="{{xml .Name}}" ReturnCode="{{.ReturnCode}}" ErrorMessage="">
{{- if eq .ReturnCode 0 -}}
{{- range .Services -}}
<Service ServiceName="{{xml .Name}}" ServiceStatus="{{.Status}}" ElapsedTime="100"/>
{{- end -}}
{{- end -}}
</Host>
{{- end -}}
</getServiceInfoReply></PreCannedReplies>
{{- end -}}
`
)

func isAST(op string) bool { return op == opClusterInfo || op == opServiceInfo }

// astOperation returns the AST operation of a request, or "" for a method or query the fake does not know.
func astOperation(r *http.Request) string {
	if r.Method != http.MethodGet {
		return ""
	}
	switch r.URL.RawQuery {
	case queryClusterInfo:
		return opClusterInfo
	case queryServiceInfo:
		return opServiceInfo
	default:
		return ""
	}
}

func astCodeAnswer(op string, code int) string {
	if op == opClusterInfo {
		return fmt.Sprintf(astClusterCodeFormat, code)
	}
	return fmt.Sprintf(astServiceCodeFormat, code)
}

// writeASTTemplate answers an AST operation from its template.
func (s *Server) writeASTTemplate(w http.ResponseWriter, op string, data any) {
	var body bytes.Buffer
	if err := responses.ExecuteTemplate(&body, op, data); err != nil {
		s.t.Errorf("cucmfake: rendering %s: %v", op, err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	s.writeAST(w, http.StatusOK, body.String())
}

// writeAST sends an AST answer with the bytes of ISO-8859-1. A rune above U+00FF cannot be sent in
// that charset, so it fails the test and answers HTTP 500.
func (s *Server) writeAST(w http.ResponseWriter, status int, text string) {
	encoded := make([]byte, 0, len(text))
	for _, r := range text {
		if r > 0xFF {
			s.t.Errorf("cucmfake: %q cannot be encoded as ISO-8859-1", r)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		encoded = append(encoded, byte(r))
	}
	w.Header().Set("Content-Type", astContentType)
	w.WriteHeader(status)
	if _, err := w.Write(encoded); err != nil {
		s.t.Logf("cucmfake: writing an AST answer: %v", err)
	}
}
