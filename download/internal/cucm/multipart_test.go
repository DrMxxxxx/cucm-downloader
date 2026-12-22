package cucm_test

import (
	"encoding/xml"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

// Shapes of the answers of a CUCM 15.0.1 test system. The ids are synthetic.
const (
	xopBoundary = "MIMEBoundaryurn_uuid_00000000000000000000000000000B01"
	xopType     = `multipart/related; boundary=` + xopBoundary + `; type="application/xop+xml"; ` +
		`start="<0.urn:uuid:00000000000000000000000000000B02@apache.org>"; start-info="text/xml"`
	axis2Envelope = `<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"` +
		` xmlns:ns1="http://schemas.cisco.com/ast/soap" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"><soapenv:Body>`
	axis2EnvelopeEnd = `</soapenv:Body></soapenv:Envelope>`
)

// xopBody wraps a SOAP body as the single part of an Axis2 answer. The Content-ID header is no XML
// and is what breaks a client that parses the whole answer as XML.
func xopBody(inner string) string {
	return "--" + xopBoundary + "\r\nContent-Type: application/xop+xml; charset=utf-8; type=\"text/xml\"\r\n" +
		"Content-Transfer-Encoding: binary\r\nContent-ID: <0.urn:uuid:00000000000000000000000000000B02@apache.org>\r\n\r\n" +
		axis2Envelope + inner + axis2EnvelopeEnd + "\r\n--" + xopBoundary + "--\r\n"
}

func writeRaw(w http.ResponseWriter, status int, contentType, body string) {
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func faultBody(text string) string {
	return `<soapenv:Fault><faultcode>soapenv:Server</faultcode><faultstring>` + text + `</faultstring><detail /></soapenv:Fault>`
}

const filesAnswer = `<ns1:selectLogFilesResponse><ns1:ResultSet><ns1:SchemaFileSelectionResult><ns1:Node><ns1:name></ns1:name>` +
	`<ns1:ServiceList><ns1:ServiceLogs><ns1:name xsi:nil="1"/><ns1:SetOfFiles>` +
	`<ns1:File><ns1:name>a.txt</ns1:name><ns1:absolutepath>/var/log/a.txt</ns1:absolutepath><ns1:filesize>5</ns1:filesize>` +
	`<ns1:modifiedDate>Fri Nov 06 12:00:01 CET 2026</ns1:modifiedDate></ns1:File>` +
	`<ns1:File><ns1:name>b.txt</ns1:name><ns1:absolutepath>/var/log/b.txt</ns1:absolutepath><ns1:filesize>0</ns1:filesize>` +
	`<ns1:modifiedDate>d</ns1:modifiedDate></ns1:File>` +
	`</ns1:SetOfFiles></ns1:ServiceLogs></ns1:ServiceList></ns1:Node></ns1:SchemaFileSelectionResult></ns1:ResultSet></ns1:selectLogFilesResponse>`

func TestSelectLogFiles_Axis2MultipartAnswerWithEmptyNodeName_ListsTheFiles(t *testing.T) {
	// Catches: a multipart/related answer parsed as plain XML, and a
	// listing that depends on the node name, which the real answer leaves empty.
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		writeRaw(w, http.StatusOK, xopType, xopBody(filesAnswer))
	})
	got, err := server.client(t, testLimits()).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	want := []cucm.RemoteFile{
		{Name: "a.txt", AbsolutePath: "/var/log/a.txt", ModifiedDate: "Fri Nov 06 12:00:01 CET 2026", Size: 5},
		{Name: "b.txt", AbsolutePath: "/var/log/b.txt", ModifiedDate: "d", Size: 0},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("files = %+v, want %+v", got, want)
	}
}

func TestSelectLogFiles_Axis2MultipartWithNilNode_IsAnEmptyListWithoutError(t *testing.T) {
	// Catches: an error for the real "no files" answer, whose Node is xsi:nil.
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		writeRaw(w, http.StatusOK, xopType, xopBody(`<ns1:selectLogFilesResponse><ns1:ResultSet><ns1:SchemaFileSelectionResult>`+
			`<ns1:Node xsi:nil="1"/></ns1:SchemaFileSelectionResult></ns1:ResultSet></ns1:selectLogFilesResponse>`))
	})
	got, err := server.client(t, testLimits()).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("files = %+v, want none", got)
	}
}

func TestListServiceLogs_Axis2MultipartAnswer_ReturnsTheServices(t *testing.T) {
	// Catches: listNodeServiceLogs answers parsed as plain XML (the same defect as for selectLogFiles).
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		writeRaw(w, http.StatusOK, xopType, xopBody(`<ns1:listNodeServiceLogsResponse><ns1:listNodeServiceLogsReturn>`+
			`<ns1:name>cucm1</ns1:name><ns1:ServiceLog><ns1:item>Cisco CallManager</ns1:item><ns1:item>Cisco Audit Logs</ns1:item>`+
			`</ns1:ServiceLog><ns1:SystemLog xsi:nil="1"/></ns1:listNodeServiceLogsReturn></ns1:listNodeServiceLogsResponse>`))
	})
	got, err := server.client(t, testLimits()).ListServiceLogs(ctx, publisherNode, []cucm.Node{{Name: "cucm1"}})
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if len(got.Nodes) != 1 || !slices.Equal(got.Nodes["cucm1"], []string{"Cisco CallManager", "Cisco Audit Logs"}) {
		t.Fatalf("services = %v, want cucm1 with both services in order", got)
	}
}

func TestSoap_BrokenMultipartAnswer_IsErrProtocol(t *testing.T) {
	// Catches: a multipart answer without boundary, without part or cut off that is handed to the
	// parser as XML or taken for an empty result (nil error).
	cases := map[string]struct{ contentType, body string }{
		"no-boundary": {`multipart/related; type="application/xop+xml"`, xopBody(filesAnswer)},
		"no-part":     {xopType, "--" + xopBoundary + "--\r\n"},
		"truncated":   {xopType, strings.TrimSuffix(xopBody(filesAnswer), "\r\n--"+xopBoundary+"--\r\n")},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
				writeRaw(w, http.StatusOK, c.contentType, c.body)
			})
			_, err := server.client(t, testLimits()).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
			onlyKind(t, err, cucm.ErrProtocol)
		})
	}
}

func TestStatusError_MultipartFault_IsReadFromTheEnvelope(t *testing.T) {
	// Catches: a fault inside multipart that is not unwrapped, so that its text is lost (the
	// Content-ID header breaks the XML parser) and a throttle fault is taken for a plain failure.
	const adb = "org.apache.axis2.databinding.ADBException: Unexpected subelement TimeZone"
	cases := []struct {
		name  string
		fault string
		want  error
		text  string
	}{
		{"adb-exception-is-a-protocol-error-with-its-text", adb, cucm.ErrProtocol, adb},
		{"throttle-fault-is-throttled", "Exceeded allowed rate for Real-Time information", cucm.ErrThrottled, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
				writeRaw(w, http.StatusInternalServerError, xopType, xopBody(faultBody(c.fault)))
			})
			_, err := server.client(t, testLimits()).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
			onlyKind(t, err, c.want)
			if !strings.Contains(err.Error(), c.text) {
				t.Fatalf("err = %v, want the fault text %q", err, c.text)
			}
		})
	}
}

func TestStatusError_MultipartFaultOfGetOneFile_IsErrFileGone(t *testing.T) {
	// Catches: a gone-fault inside multipart that is not unwrapped and so retried as a protocol error.
	const path = "/var/log/active/cm/trace/sdl/SDL001_100_000001.txt.gz"
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		writeRaw(w, http.StatusInternalServerError, xopType, xopBody(faultBody("FileName "+path+" do not exist")))
	})
	_, err := server.client(t, testLimits()).GetOneFile(ctx, publisherNode, path)
	onlyKind(t, err, cucm.ErrFileGone)
}

func TestStatusError_MultipartTypeButPlainFaultBody_FallsBackToTheRawBytes(t *testing.T) {
	// Catches: a fault that is lost when the Content-Type claims multipart but the body is plain
	// XML (or the boundary is missing): the unwrap error must not hide the fault.
	const path = "/var/log/active/cm/trace/sdl/SDL001_100_000001.txt.gz"
	gone := soapOpen + faultBody("FileName "+path+" do not exist") + soapClose
	throttled := soapOpen + faultBody("Exceeded allowed rate") + soapClose
	for name, contentType := range map[string]string{
		"boundary-never-appears": xopType,
		"no-boundary":            "multipart/related",
	} {
		t.Run(name+"-gone", func(t *testing.T) {
			server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
				writeRaw(w, http.StatusInternalServerError, contentType, gone)
			})
			_, err := server.client(t, testLimits()).GetOneFile(ctx, publisherNode, path)
			onlyKind(t, err, cucm.ErrFileGone)
		})
		t.Run(name+"-throttle", func(t *testing.T) {
			server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
				writeRaw(w, http.StatusInternalServerError, contentType, throttled)
			})
			_, err := server.client(t, testLimits()).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
			onlyKind(t, err, cucm.ErrThrottled)
		})
	}
}

func TestGetOneFile_RealMissingFileFault_IsErrFileGoneOnlyIfItNamesTheFile(t *testing.T) {
	// Catches: "do not exist" missing from the gone words (every removed file is retried), a
	// match without a file name (a fault about another file marks this one lost for good), and a
	// base-name match that is lost.
	const path = "/var/log/active/cm/trace/sdl/SDL001_100_000001.txt.gz"
	const axis1Detail = `<detail><ns1:stackTrace xmlns:ns1="http://xml.apache.org/axis/">trace</ns1:stackTrace></detail>`
	cases := []struct {
		name  string
		fault string
		want  error
	}{
		{"full-path", "FileName " + path + " do not exist", cucm.ErrFileGone},
		{"base-name-only", "FileName SDL001_100_000001.txt.gz do not exist", cucm.ErrFileGone},
		{"upper-case", "FILENAME " + strings.ToUpper(path) + " DO NOT EXIST", cucm.ErrFileGone},
		{"no-file-name", "FileName do not exist", cucm.ErrProtocol},
		{"another-file", "FileName /var/log/active/cm/trace/sdl/SDL001_100_000009.txt.gz do not exist", cucm.ErrProtocol},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
				writeRaw(w, http.StatusInternalServerError, "text/xml;charset=utf-8", soapOpen+
					`<soapenv:Fault><faultcode>soapenv:Server.generalException</faultcode><faultstring>`+c.fault+
					`</faultstring>`+axis1Detail+`</soapenv:Fault>`+soapClose)
			})
			_, err := server.client(t, testLimits()).GetOneFile(ctx, publisherNode, path)
			onlyKind(t, err, c.want)
		})
	}
}

// wantCriteriaOrder is the WSDL order of the selection criteria (log.wsdl, verified on CUCM 15.0.1).
var wantCriteriaOrder = []string{
	"ServiceLogs", "SystemLogs", "SearchStr", "Frequency", "JobType", "ToDate", "FromDate", "TimeZone",
	"RelText", "RelTime", "Port", "IPAddress", "UserName", "Password", "ZipInfo", "RemoteFolder",
}

// criteriaChildren returns the names of the direct children of FileSelectionCriteria, in order.
func criteriaChildren(t *testing.T, body string) []string {
	t.Helper()
	decoder := xml.NewDecoder(strings.NewReader(body))
	var children []string
	depth := 0
	inside := false
	for {
		token, err := decoder.Token()
		if err != nil {
			t.Fatalf("request is no well-formed XML or has no criteria: %v\n%s", err, body)
		}
		switch typed := token.(type) {
		case xml.StartElement:
			if inside {
				if depth == 1 {
					children = append(children, typed.Name.Local)
				}
				depth++
			} else if typed.Name.Local == "FileSelectionCriteria" {
				inside, depth = true, 1
			}
		case xml.EndElement:
			if inside {
				depth--
				if depth == 0 {
					return children
				}
			}
		}
	}
}

func TestSelectLogFiles_RequestElements_FollowTheWSDLOrder(t *testing.T) {
	// Catches: the first-probe 500 "Unexpected subelement TimeZone", Axis2 rejects any other order
	// than the WSDL. Checked on the rendered request, with and without a window.
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		writeRaw(w, http.StatusOK, xopType, xopBody(filesAnswer))
	})
	client := server.client(t, testLimits())
	window := &cucm.TimeWindow{From: time.Date(2026, 11, 6, 13, 5, 0, 0, time.UTC), To: time.Date(2026, 11, 7, 0, 0, 0, 0, time.UTC)}
	for _, w := range []*cucm.TimeWindow{nil, window} {
		if _, err := client.SelectLogFiles(ctx, publisherNode, serviceCM, w); err != nil {
			t.Fatalf("err = %v", err)
		}
	}
	requests := server.seen()
	if len(requests) != 2 {
		t.Fatalf("%d requests, want 2", len(requests))
	}
	for index, request := range requests {
		if got := criteriaChildren(t, request.Body); !slices.Equal(got, wantCriteriaOrder) {
			t.Errorf("request %d criteria = %v, want %v", index+1, got, wantCriteriaOrder)
		}
	}
}

func TestSelectLogFiles_AgainstTheFakeWithAWindow_ReturnsTheFiles(t *testing.T) {
	// Catches: a request order that the fake (which rejects a wrong order with the real fault)
	// refuses, on the windowed path that fills ToDate and FromDate.
	fake := cucmfake.New(t, scenario(t))
	window := &cucm.TimeWindow{From: time.Date(2026, 11, 6, 13, 5, 0, 0, time.UTC), To: time.Date(2026, 11, 7, 0, 0, 0, 0, time.UTC)}
	got, err := fakeClient(t, fake).SelectLogFiles(ctx, publisherNode, serviceTomcat, window)
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if len(got) != 1 || got[0].AbsolutePath != tomcatPath || got[0].Size != int64(len("plain tomcat text\n")) {
		t.Fatalf("files = %+v, want the one tomcat file of 18 bytes", got)
	}
}

func TestSelectLogFiles_AgainstTheFakeWithAWindowBeforeTheFile_ReturnsNoFile(t *testing.T) {
	// Catches: a client that sends a window the fake ignores or reads wrongly, so that a file outside
	// the window is still listed. The tomcat file is modified at 14:00 GMT; the window ends at 13:59.
	fake := cucmfake.New(t, scenario(t))
	window := &cucm.TimeWindow{From: time.Date(2026, 11, 6, 13, 5, 0, 0, time.UTC), To: time.Date(2026, 11, 6, 13, 59, 0, 0, time.UTC)}
	got, err := fakeClient(t, fake).SelectLogFiles(ctx, publisherNode, serviceTomcat, window)
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("files = %+v, want none", got)
	}
}
