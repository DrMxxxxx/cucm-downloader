package cucmfake_test

import (
	"bytes"
	"net/http"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

// LogCollectionDenied plays a CUCM user without the role Standard SERVICEABILITY: the two calls of the
// Log Collection service answer with a fault that names the user.

func deniedFake(t *testing.T, username string) *cucmfake.Server {
	t.Helper()
	return cucmfake.New(t, cucmfake.Scenario{
		Username: username, Password: password,
		Nodes:               []cucmfake.Node{{Name: "n1", Usage: "Publisher"}},
		ServiceLogs:         []string{"Svc"},
		Files:               []cucmfake.File{oneFile()},
		LogCollectionDenied: true,
	})
}

// postAs posts with the login of the scenario, whatever the user name is.
func postAs(t *testing.T, fake *cucmfake.Server, username, path, body string) answer {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, fake.URL()+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.SetBasicAuth(username, password)
	response, err := fake.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var buffer bytes.Buffer
	if _, err := buffer.ReadFrom(response.Body); err != nil {
		t.Fatal(err)
	}
	return answer{response.StatusCode, response.Header.Get("Content-Type"), buffer.Bytes()}
}

func TestLogCollectionDenied_Fault_HasTheSameShapeAsAScriptedAxis2Fault(t *testing.T) {
	// Catches: a denial written in another envelope than the other Log Collection faults (another
	// code, detail, boundary or content type), which a client might parse differently.
	denied := deniedFake(t, "logreader")
	scripted := cucmfake.New(t, cucmfake.Scenario{Username: "logreader", Password: password,
		Nodes: []cucmfake.Node{{Name: "n1", Usage: "Publisher"}}, ServiceLogs: []string{"Svc"}})
	scripted.FailNext("listNodeServiceLogs", cucmfake.Failure{SOAPFault: "logreader is not authorized to access logcollectionservice2"})
	request := envelopeHead + `<ns:listNodeServiceLogs xmlns:ns="urn:x"/>` + envelopeFoot
	got := postAs(t, denied, "logreader", logPath, request)
	want := postAs(t, scripted, "logreader", logPath, request)
	if got.status != want.status || got.contentType != want.contentType || string(got.body) != string(want.body) {
		t.Fatalf("denied answer differs from the scripted fault\ndenied: %d %q\n%s\nscripted: %d %q\n%s",
			got.status, got.contentType, got.body, want.status, want.contentType, want.body)
	}
}
