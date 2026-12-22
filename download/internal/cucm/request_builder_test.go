package cucm_test

import (
	"encoding/base64"
	"net/http"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
)

// callAll runs the four operations of the client once, in a fixed order, and ignores the results.
func callAll(c *cucm.Client) {
	_, _ = c.ListNodes(ctx, "")
	_, _ = c.ListServiceLogs(ctx, publisherNode, nil)
	_, _ = c.SelectLogFiles(ctx, publisherNode, serviceCM, nil)
	if stream, err := c.GetOneFile(ctx, publisherNode, sdlOnePath); err == nil {
		_ = stream.Close()
	}
}

func TestRequests_EveryOperation_CarriesBasicAuthAndTheExactSOAPAction(t *testing.T) {
	// Catches: a request path that skips the shared builder and so sends no login (the node answers 401),
	// and a SOAPAction that differs by one byte, such as selectLogFiles in lower case.
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		writeXML(w, http.StatusOK, soapOpen+`<x/>`+soapClose)
	})
	callAll(server.client(t, testLimits()))
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte(testUser+":"+testPassword))
	wantActions := []string{
		``, // AST is a GET without SOAPAction.
		`"http://schemas.cisco.com/ast/soap/action/#LogCollectionPort#listNodeServiceLogs"`,
		`"http://schemas.cisco.com/ast/soap/action/#LogCollectionPort#SelectLogFiles"`,
		`"http://schemas.cisco.com/ast/soap/action/#DimeGetFileServicePort#GetOneFile"`,
	}
	requests := server.seen()
	if len(requests) != len(wantActions) {
		t.Fatalf("%d requests, want %d", len(requests), len(wantActions))
	}
	for index, want := range wantActions {
		if requests[index].Authorize != wantAuth {
			t.Errorf("request %d: Authorization %q, want %q", index+1, requests[index].Authorize, wantAuth)
		}
		if requests[index].SOAPAction != want {
			t.Errorf("request %d: SOAPAction %q, want %q", index+1, requests[index].SOAPAction, want)
		}
	}
}

func TestErrors_NetworkError_TextIsUnchangedPerOperation(t *testing.T) {
	// Catches: a changed operation name or format in the shared network error. The server drops every
	// connection after reading the request, so the client sees a bare EOF without the URL.
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	})
	client := server.client(t, testLimits())
	tests := []struct {
		name string
		call func() error
		want string
	}{
		{"GetClusterInfoList", func() error { _, err := client.ListNodes(ctx, ""); return err },
			"cucm: unavailable: GetClusterInfoList: EOF"},
		{"listNodeServiceLogs", func() error { _, err := client.ListServiceLogs(ctx, publisherNode, nil); return err },
			"cucm: unavailable: listNodeServiceLogs: EOF"},
		{"selectLogFiles", func() error { _, err := client.SelectLogFiles(ctx, publisherNode, serviceCM, nil); return err },
			"cucm: unavailable: selectLogFiles: EOF"},
		{"GetOneFile", func() error { _, err := client.GetOneFile(ctx, publisherNode, sdlOnePath); return err },
			"cucm: unavailable: GetOneFile: EOF"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.call()
			if err == nil || err.Error() != test.want {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestErrors_StatusError_TextIsUnchangedPerOperation(t *testing.T) {
	// Catches: a changed operation name, status text or hint in statusError, and a changed precedence
	// for the plain status codes, one case for each operation.
	tests := []struct {
		name   string
		status int
		call   func(c *cucm.Client) error
		want   string
	}{
		{"GetClusterInfoList", http.StatusUnauthorized, func(c *cucm.Client) error { _, err := c.ListNodes(ctx, ""); return err },
			"cucm: access rejected: GetClusterInfoList: status 401, user name or password rejected"},
		{"listNodeServiceLogs", http.StatusServiceUnavailable,
			func(c *cucm.Client) error { _, err := c.ListServiceLogs(ctx, publisherNode, nil); return err },
			"cucm: throttled: listNodeServiceLogs: status 503"},
		{"selectLogFiles", http.StatusBadGateway,
			func(c *cucm.Client) error { _, err := c.SelectLogFiles(ctx, publisherNode, serviceCM, nil); return err },
			"cucm: unavailable: selectLogFiles: status 502"},
		{"GetOneFile", http.StatusForbidden,
			func(c *cucm.Client) error { _, err := c.GetOneFile(ctx, publisherNode, sdlOnePath); return err },
			"cucm: access rejected: GetOneFile: status 403, the CUCM user needs the roles " +
				"Standard CCM Admin Users and Standard SERVICEABILITY"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
				w.WriteHeader(test.status)
			})
			err := test.call(server.client(t, testLimits()))
			if err == nil || err.Error() != test.want {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
		})
	}
}
