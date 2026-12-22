package cucm_test

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

var allErrors = []error{cucm.ErrAuth, cucm.ErrThrottled, cucm.ErrUnavailable, cucm.ErrFileGone, cucm.ErrTooLarge, cucm.ErrProtocol}

// onlyKind fails unless err wraps want and none of the other errors of the package.
func onlyKind(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want it to wrap %v", err, want)
	}
	for _, other := range allErrors {
		if other != want && errors.Is(err, other) {
			t.Fatalf("err = %v wraps %v as well as %v", err, other, want)
		}
	}
	if containsSecret(err.Error()) {
		t.Fatalf("the error leaks the login: %v", err)
	}
}

// operation is one call of the client, so that the error mapping runs over all four.
type operation struct {
	name string
	call func(c *cucm.Client) error
}

func operations() []operation {
	return []operation{
		{"GetClusterInfoList", func(c *cucm.Client) error { _, err := c.ListNodes(ctx, ""); return err }},
		{"listNodeServiceLogs", func(c *cucm.Client) error { _, err := c.ListServiceLogs(ctx, publisherNode, nil); return err }},
		{"selectLogFiles", func(c *cucm.Client) error { _, err := c.SelectLogFiles(ctx, publisherNode, serviceCM, nil); return err }},
		{"GetOneFile", func(c *cucm.Client) error {
			stream, err := c.GetOneFile(ctx, publisherNode, sdlOnePath)
			if err == nil {
				_ = stream.Close()
			}
			return err
		}},
	}
}

func TestListNodes_Fake_ReturnsNodesInOrder(t *testing.T) {
	// Catches: a changed order. The Publisher of the fake cluster is 127.0.0.1, which matches no
	// node, so both are Subscribers.
	fake := cucmfake.New(t, scenario(t))
	got, err := fakeClient(t, fake).ListNodes(ctx, "")
	want := []cucm.Node{{Name: "cucm1", Usage: "Subscriber"}, {Name: "cucm2", Usage: "Subscriber"}}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("ListNodes = %v, %v; want %v", got, err, want)
	}
}

func TestListServiceLogs_Fake_ReturnsTheServicesOfEveryNodeOfTheAnswer(t *testing.T) {
	// Catches: services returned in another order, a node of the answer that is dropped, and services
	// filed under the asked host instead of the node the block names. The fake names both nodes by
	// their short name, because the scenario has no FQDN.
	fake := cucmfake.New(t, scenario(t))
	nodes := []cucm.Node{{Name: "cucm1", Usage: "Publisher"}, {Name: "cucm2", Usage: "Subscriber"}}
	got, err := fakeClient(t, fake).ListServiceLogs(ctx, "", nodes)
	want := cucm.ServiceLogs{Nodes: map[string][]string{
		"cucm1": {serviceCM, serviceTomcat}, "cucm2": {serviceCM, serviceTomcat},
	}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("ListServiceLogs = %v, %v; want %v", got, err, want)
	}
}

func TestSelectLogFiles_Fake_ReturnsOneServiceWithRawDatesAndListedSizes(t *testing.T) {
	// Catches: files of another service in the answer, a modifiedDate that is parsed or reformatted,
	// a size that is not the content length, and a lost absolute path.
	scenario := scenario(t)
	fake := cucmfake.New(t, scenario)
	client := fakeClient(t, fake)
	got, err := client.SelectLogFiles(ctx, publisherNode, serviceCM, nil)
	want := []cucm.RemoteFile{
		{Name: "SDL001_100_000001.txt.gz", AbsolutePath: sdlOnePath, ModifiedDate: "Fri Nov 06 12:00:01 CET 2026",
			Size: int64(len(scenario.Files[0].Content))},
		{Name: "SDL001_100_000002.txt.gz", AbsolutePath: sdlTwoPath, ModifiedDate: "not a date at all",
			Size: int64(len(scenario.Files[1].Content))},
	}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("SelectLogFiles = %+v, %v; want %+v", got, err, want)
	}
	tomcat, err := client.SelectLogFiles(ctx, publisherNode, serviceTomcat, nil)
	if err != nil || len(tomcat) != 1 || tomcat[0].AbsolutePath != tomcatPath || tomcat[0].Size != 18 {
		t.Fatalf("tomcat listing = %+v, %v", tomcat, err)
	}
}

func TestSelectLogFiles_UnknownServiceOrNoFiles_ReturnsEmptyListWithoutError(t *testing.T) {
	// Catches: an empty listing treated as a protocol error, which would stop a quiet node.
	fake := cucmfake.New(t, scenario(t))
	got, err := fakeClient(t, fake).SelectLogFiles(ctx, publisherNode, "Cisco Nothing", &cucm.TimeWindow{})
	if err != nil || len(got) != 0 {
		t.Fatalf("SelectLogFiles = %v, %v; want an empty list", got, err)
	}
}

func TestSelectLogFiles_SpecialCharactersInPath_SurviveTheRoundTrip(t *testing.T) {
	// Catches: a path that is not escaped on the way out (broken XML) or not unescaped on the way
	// in, for the listing and for GetOneFile.
	scenario := scenario(t)
	scenario.Files = append(scenario.Files, cucmfake.File{Service: serviceCM, Name: `<x>"y'.txt.gz`,
		AbsolutePath: oddPath, ModifiedDate: "d", Content: []byte("odd")})
	fake := cucmfake.New(t, scenario)
	client := fakeClient(t, fake)
	files, err := client.SelectLogFiles(ctx, publisherNode, serviceCM, nil)
	if err != nil || len(files) != 3 || files[2].AbsolutePath != oddPath || files[2].Name != `<x>"y'.txt.gz` {
		t.Fatalf("listing = %+v, %v", files, err)
	}
	stream, err := client.GetOneFile(ctx, publisherNode, oddPath)
	if err != nil {
		t.Fatal(err)
	}
	data, err := readAll(t, stream)
	if err != nil || string(data) != "odd" {
		t.Fatalf("content = %q, %v; want odd", data, err)
	}
}

func TestGetOneFile_Fake_StreamsTheExactBytes(t *testing.T) {
	// Catches: a transfer encoding applied to the file part, a trailing CRLF of the multipart
	// framing counted into the file, a file that loses bytes that look like framing, an empty file
	// that fails, and a stream that holds the whole file in memory (3 MiB here).
	binary := make([]byte, 0, 1024)
	for value := range 256 {
		binary = append(binary, byte(value))
	}
	binary = append(binary, []byte("\r\n--not-the-boundary\r\n\r\n")...)
	large := make([]byte, 3<<20)
	for index := range large {
		large[index] = byte(index * 7)
	}
	contents := map[string][]byte{"binary": binary, "empty": {}, "one-byte": {0x0a}, "large": large}
	for name, content := range contents {
		t.Run(name, func(t *testing.T) {
			scenario := scenario(t)
			scenario.Files = []cucmfake.File{{Service: serviceCM, Name: "f.gz", AbsolutePath: "/f.gz", ModifiedDate: "d", Content: content}}
			stream, err := fakeClient(t, cucmfake.New(t, scenario)).GetOneFile(ctx, publisherNode, "/f.gz")
			if err != nil {
				t.Fatal(err)
			}
			got, err := readAll(t, stream)
			if err != nil || string(got) != string(content) {
				t.Fatalf("got %d bytes, err %v; want the %d bytes of the file", len(got), err, len(content))
			}
		})
	}
}

func TestGetOneFile_MissingFile_IsErrFileGone(t *testing.T) {
	// Catches: a fault that names the missing file but is mapped to a protocol error, so that a
	// removed file is retried ten times instead of being marked lost at once.
	fake := cucmfake.New(t, scenario(t))
	_, err := fakeClient(t, fake).GetOneFile(ctx, publisherNode, "/no/such/file.gz")
	onlyKind(t, err, cucm.ErrFileGone)
}

func TestErrors_StatusAndFaultMapping_PerOperation(t *testing.T) {
	// Catches: a wrong reaction for a status: a login error taken for a protocol error (the account
	// is hammered), a throttle taken for a file attempt (files get lost because the node is busy),
	// a plain server fault taken for a throttle, a hidden retry (one request must arrive), and a node
	// that is still starting (404 page, initializer faults) taken for a file attempt, so a restart of
	// up to 15 minutes would use up the attempts of every file on that node.
	const quota = "Exceeded allowed rate for Real-Time information. Allowed rate for Real-Time information is 20 requests/minute"
	cases := []struct {
		name    string
		failure cucmfake.Failure
		want    error
	}{
		{"401", cucmfake.Failure{Status: http.StatusUnauthorized}, cucm.ErrAuth},
		{"403", cucmfake.Failure{Status: http.StatusForbidden}, cucm.ErrAuth},
		{"401-with-fault-text", cucmfake.Failure{Status: http.StatusUnauthorized, SOAPFault: "bad password for " + testUser}, cucm.ErrAuth},
		{"503", cucmfake.Failure{Status: http.StatusServiceUnavailable}, cucm.ErrThrottled},
		{"503-with-fault", cucmfake.Failure{Status: http.StatusServiceUnavailable, SOAPFault: "Internal error 42"}, cucm.ErrThrottled},
		{"500-allowed-rate-fault", cucmfake.Failure{SOAPFault: quota}, cucm.ErrThrottled},
		{"500-too-many-requests-any-case", cucmfake.Failure{SOAPFault: "TOO MANY REQUESTS"}, cucm.ErrThrottled},
		{"500-throttling-fault", cucmfake.Failure{SOAPFault: "Throttling in effect"}, cucm.ErrThrottled},
		{"500-empty-body", cucmfake.Failure{}, cucm.ErrUnavailable},
		{"502", cucmfake.Failure{Status: http.StatusBadGateway}, cucm.ErrUnavailable},
		{"504", cucmfake.Failure{Status: http.StatusGatewayTimeout}, cucm.ErrUnavailable},
		{"500-unknown-fault-counts-an-attempt", cucmfake.Failure{SOAPFault: "Internal error 42"}, cucm.ErrProtocol},
		{"400", cucmfake.Failure{Status: http.StatusBadRequest}, cucm.ErrProtocol},
		// A starting node answers 404 for minutes: no file attempt, the node backs off.
		{"404-empty-body", cucmfake.Failure{Status: http.StatusNotFound}, cucm.ErrUnavailable},
		{"404-html-page-of-a-starting-node", cucmfake.Failure{Status: http.StatusNotFound, HTMLPage: true}, cucm.ErrUnavailable},
		{"404-with-unknown-fault-counts-an-attempt", cucmfake.Failure{Status: http.StatusNotFound, SOAPFault: "Internal error 42"}, cucm.ErrProtocol},
		{"400-html-page-counts-an-attempt", cucmfake.Failure{Status: http.StatusBadRequest, HTMLPage: true}, cucm.ErrProtocol},
		{"500-initializer-error-fault", cucmfake.Failure{SOAPFault: "java.lang.ExceptionInInitializerError"}, cucm.ErrUnavailable},
		{"500-logcollectionservice-102-fault", cucmfake.Failure{SOAPFault: "Error: logcollectionservice -102"}, cucm.ErrUnavailable},
		{"500-logcollectionservice-other-code-counts-an-attempt", cucmfake.Failure{SOAPFault: "Error: logcollectionservice -103"}, cucm.ErrProtocol},
	}
	for _, op := range operations() {
		for _, c := range cases {
			t.Run(op.name+"/"+c.name, func(t *testing.T) {
				fake := cucmfake.New(t, scenario(t))
				fake.FailNext(op.name, c.failure)
				err := op.call(fakeClient(t, fake))
				onlyKind(t, err, c.want)
				if requests := fake.Requests(op.name); requests != 1 {
					t.Fatalf("%d requests arrived, want exactly 1 (no hidden retry)", requests)
				}
			})
		}
	}
}

func TestErrors_WrongCredentials_AreErrAuthForEveryOperationAndSendOneRequest(t *testing.T) {
	// Catches: a rejected login that is retried inside the client, or mapped to another error.
	for _, op := range operations() {
		t.Run(op.name, func(t *testing.T) {
			fake := cucmfake.New(t, scenario(t))
			options := fake.Options()
			options.Password = "wrong-password-Qq77"
			err := op.call(newClient(t, options, testLimits()))
			onlyKind(t, err, cucm.ErrAuth)
			if strings.Contains(err.Error(), "wrong-password-Qq77") {
				t.Fatalf("the error leaks the password: %v", err)
			}
			if requests := fake.Requests(op.name); requests != 1 {
				t.Fatalf("%d requests arrived, want 1", requests)
			}
		})
	}
}

func TestGetOneFile_Fault_IsErrFileGoneOnlyIfItNamesThePath(t *testing.T) {
	// Catches: ErrFileGone for any "not found" text, which would mark a file lost for good because
	// of an unrelated fault, and a path comparison that is case sensitive or lost for the
	// documented wording variants.
	const path = "/var/log/active/cm/trace/sdl/SDL001_100_000001.txt.gz"
	cases := []struct {
		name  string
		fault string
		want  error
	}{
		{"not-found-naming-the-path", "file not found: " + path, cucm.ErrFileGone},
		{"does-not-exist-naming-the-path", "The file " + path + " does not exist", cucm.ErrFileGone},
		{"no-such-file-naming-the-path", "no such file: " + path, cucm.ErrFileGone},
		{"upper-case-text-and-path", "FILE NOT FOUND " + strings.ToUpper(path), cucm.ErrFileGone},
		{"not-found-without-a-name", "file not found", cucm.ErrProtocol},
		{"not-found-naming-another-file", "file not found: /var/log/active/other/b.gz", cucm.ErrProtocol},
		{"names-the-path-but-says-something-else", "internal error while reading " + path, cucm.ErrProtocol},
		{"names-the-path-with-a-throttle", "too many requests for " + path, cucm.ErrThrottled},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fake := cucmfake.New(t, scenario(t))
			fake.FailNext("GetOneFile", cucmfake.Failure{SOAPFault: c.fault})
			_, err := fakeClient(t, fake).GetOneFile(ctx, publisherNode, path)
			onlyKind(t, err, c.want)
		})
	}
}

func TestErrors_FileGoneFaultOnAnotherOperation_IsNeverErrFileGone(t *testing.T) {
	// Catches: ErrFileGone from a listing call, which has no file to lose.
	fake := cucmfake.New(t, scenario(t))
	fake.FailNext("selectLogFiles", cucmfake.Failure{SOAPFault: "file not found: " + sdlOnePath})
	_, err := fakeClient(t, fake).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
	onlyKind(t, err, cucm.ErrProtocol)
}

func TestErrors_LongFaultText_IsCutAtTwoHundredRunes(t *testing.T) {
	// Catches: an unbounded fault text in errors and logs, and a cut inside a multi-byte rune.
	fake := cucmfake.New(t, scenario(t))
	fake.FailNext("GetClusterInfoList", cucmfake.Failure{SOAPFault: strings.Repeat("ä", 500)})
	_, err := fakeClient(t, fake).ListNodes(ctx, "")
	onlyKind(t, err, cucm.ErrProtocol)
	if got := strings.Count(err.Error(), "ä"); got != 200 {
		t.Fatalf("error holds %d runes of the fault, want 200: %v", got, err)
	}
}

func TestErrors_ConnectionRefused_IsErrUnavailable(t *testing.T) {
	// Catches: a network failure mapped to a file attempt or to a login error.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	for _, op := range operations() {
		t.Run(op.name, func(t *testing.T) {
			client := newClient(t, cucmfake.ClusterOptions{Port: port, Insecure: true}, testLimits())
			onlyKind(t, op.call(client), cucm.ErrUnavailable)
		})
	}
}

func TestErrors_CancelledContext_IsTheContextErrorNotErrUnavailable(t *testing.T) {
	// Catches: a shutdown that counts as a node failure, which would penalise a healthy node and
	// log an error for every stopped download.
	fake := cucmfake.New(t, scenario(t))
	client := fakeClient(t, fake)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err := client.ListNodes(cancelled, "")
	if !errors.Is(err, context.Canceled) || errors.Is(err, cucm.ErrUnavailable) {
		t.Fatalf("err = %v, want context.Canceled only", err)
	}
	_, err = client.GetOneFile(cancelled, publisherNode, sdlOnePath)
	if !errors.Is(err, context.Canceled) || errors.Is(err, cucm.ErrUnavailable) {
		t.Fatalf("GetOneFile err = %v, want context.Canceled only", err)
	}
}

func TestNewClient_InvalidConfiguration_IsRefused(t *testing.T) {
	// Catches: a client that starts with a missing publisher, version, port, login, limit or CA
	// bundle and fails only on the first request, or one that verifies nothing without a bundle.
	fake := cucmfake.New(t, scenario(t))
	good := cucmfake.LoadCluster(t, fake.Options())
	limitCases := map[string]func(*cucm.Limits){
		"connect-timeout":    func(l *cucm.Limits) { l.ConnectTimeout = 0 },
		"header-timeout":     func(l *cucm.Limits) { l.HeaderTimeout = 0 },
		"request-timeout":    func(l *cucm.Limits) { l.RequestTimeout = -time.Second },
		"stall-timeout":      func(l *cucm.Limits) { l.StallTimeout = 0 },
		"download-timeout":   func(l *cucm.Limits) { l.DownloadTimeout = 0 },
		"max-response-bytes": func(l *cucm.Limits) { l.MaxResponseBytes = 0 },
	}
	for name, mutate := range limitCases {
		t.Run("limit-"+name, func(t *testing.T) {
			limits := testLimits()
			mutate(&limits)
			if _, err := cucm.NewClient(good, good.Credentials, limits); err == nil {
				t.Fatal("NewClient accepted a non-positive limit")
			}
		})
	}
	clusterCases := map[string]func(*config.Cluster){
		"no-publisher":       func(c *config.Cluster) { c.Publisher = "" },
		"port-zero":          func(c *config.Cluster) { c.SOAPPort = 0 },
		"port-65536":         func(c *config.Cluster) { c.SOAPPort = 65536 },
		"no-ca-and-verified": func(c *config.Cluster) { c.RootCAs = nil; c.InsecureSkipVerify = false },
	}
	for name, mutate := range clusterCases {
		t.Run(name, func(t *testing.T) {
			cluster := good
			mutate(&cluster)
			if _, err := cucm.NewClient(cluster, cluster.Credentials, testLimits()); err == nil {
				t.Fatal("NewClient accepted an unusable cluster")
			}
		})
	}
	t.Run("no-username", func(t *testing.T) {
		if _, err := cucm.NewClient(good, config.Credentials{}, testLimits()); err == nil {
			t.Fatal("NewClient accepted an empty login")
		}
	})
	t.Run("port-65535-is-accepted", func(t *testing.T) {
		cluster := good
		cluster.SOAPPort = 65535
		if _, err := cucm.NewClient(cluster, cluster.Credentials, testLimits()); err != nil {
			t.Fatalf("NewClient refused the highest port: %v", err)
		}
	})
}

func TestTLS_ServerCertificateNotInTheBundle_IsRefusedBeforeAnyRequest(t *testing.T) {
	// Catches: TLS verification that is off by default, so that credentials reach any impostor.
	fake := cucmfake.New(t, scenario(t))
	options := fake.Options()
	options.CAPEM = foreignCAPEM(t)
	for _, op := range operations() {
		t.Run(op.name, func(t *testing.T) {
			err := op.call(newClient(t, options, testLimits()))
			onlyKind(t, err, cucm.ErrUnavailable)
			if !strings.Contains(err.Error(), "certificate") {
				t.Fatalf("the error does not say why: %v", err)
			}
		})
	}
	if total := fake.Requests("GetClusterInfoList") + fake.Requests("GetOneFile") + fake.Requests("selectLogFiles") +
		fake.Requests("listNodeServiceLogs"); total != 0 {
		t.Fatalf("%d requests with credentials reached a server that failed verification", total)
	}
}

func TestTLS_HostNameMustMatchTheCertificate_UnlessVerificationIsOff(t *testing.T) {
	// Catches: a client that checks the chain but not the name (an impostor with any valid
	// certificate), and an insecure_skip_verify that does not skip. The node localhost resolves
	// from the hosts file only. The test certificate holds 127.0.0.1 but not localhost.
	fake := cucmfake.New(t, scenario(t))
	t.Run("verified-name-mismatch-is-refused", func(t *testing.T) {
		options := fake.Options()
		options.Overrides = map[string]string{"n1": "localhost"}
		_, err := newClient(t, options, testLimits()).ListServiceLogs(ctx, "n1", nil)
		onlyKind(t, err, cucm.ErrUnavailable)
		if fake.Requests("listNodeServiceLogs") != 0 {
			t.Fatal("a request reached the server although the name did not match")
		}
	})
	t.Run("insecure-skips-the-check", func(t *testing.T) {
		options := fake.Options()
		options.Overrides = map[string]string{"n1": "localhost"}
		options.Insecure = true
		if _, err := newClient(t, options, testLimits()).ListServiceLogs(ctx, "n1", nil); err != nil {
			t.Fatalf("with insecure_skip_verify the call must work: %v", err)
		}
	})
}

func TestTLS_InsecureSkipVerify_WorksWithoutCABundleAndWithAWrongOne(t *testing.T) {
	// Catches: insecure_skip_verify that still needs a matching bundle, and an unverified client
	// that cannot be built without one.
	fake := cucmfake.New(t, scenario(t))
	foreign := foreignCAPEM(t)
	for name, caPEM := range map[string][]byte{"no-bundle": nil, "wrong-bundle": foreign} {
		t.Run(name, func(t *testing.T) {
			options := fake.Options()
			options.CAPEM = caPEM
			options.Insecure = true
			nodes, err := newClient(t, options, testLimits()).ListNodes(ctx, "")
			if err != nil || len(nodes) != 2 {
				t.Fatalf("ListNodes = %v, %v", nodes, err)
			}
		})
	}
}

func TestRedirects_AreNeverFollowedSoCredentialsStayWithTheirHost(t *testing.T) {
	// Catches: a followed redirect that carries the Authorization header to another host. The
	// client skips verification here on purpose, so that a followed redirect would arrive and be
	// counted.
	target := cucmfake.New(t, scenario(t))
	for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			redirector := newProbeServer(t, func(w http.ResponseWriter, r *http.Request, _ int, _ []byte) {
				http.Redirect(w, r, target.URL()+r.URL.Path, status)
			})
			options := redirector.options()
			options.Insecure = true
			client := newClient(t, options, testLimits())
			for _, op := range operations() {
				onlyKind(t, op.call(client), cucm.ErrProtocol)
			}
			for _, name := range []string{"GetClusterInfoList", "listNodeServiceLogs", "selectLogFiles", "GetOneFile"} {
				if got := target.Requests(name); got != 0 {
					t.Fatalf("the redirect target received %d %s requests", got, name)
				}
			}
		})
	}
}

func TestSession_CookieAndKeepAliveAreReusedAndBasicAuthGoesWithEveryRequest(t *testing.T) {
	// Catches: a session cookie that is dropped (a new login per request), basic
	// authentication that is sent only on the first request, and a body that is not drained, which
	// would open a new connection for every call.
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, call int, _ []byte) {
		if call == 1 {
			http.SetCookie(w, &http.Cookie{Name: "JSESSIONID", Value: "abc123", Path: "/"})
		}
		writeXML(w, http.StatusOK, nodeAnswer())
	})
	client := server.client(t, testLimits())
	for range 3 {
		if _, err := client.ListNodes(ctx, ""); err != nil {
			t.Fatal(err)
		}
	}
	token := "Basic " + base64.StdEncoding.EncodeToString([]byte(testUser+":"+testPassword))
	requests := server.seen()
	if len(requests) != 3 {
		t.Fatalf("%d requests, want 3", len(requests))
	}
	for index, request := range requests {
		wantCookie := "JSESSIONID=abc123"
		if index == 0 {
			wantCookie = ""
		}
		if request.Cookie != wantCookie || request.Authorize != token {
			t.Fatalf("request %d: cookie %q auth %q; want cookie %q and %q", index+1, request.Cookie, request.Authorize, wantCookie, token)
		}
	}
	if connections := server.connections.Load(); connections != 1 {
		t.Fatalf("%d connections for 3 sequential calls, want 1", connections)
	}
}

func TestResponseLimit_ExactlyTheLimitPasses_OneByteMoreIsErrTooLarge(t *testing.T) {
	// Catches: an off-by-one at MaxResponseBytes (n-1, n, n+1), no limit at all, and a limit that
	// reads the whole oversized body first. The padding sits after the root element.
	const limit = 2000
	for _, c := range []struct {
		name   string
		length int
		ok     bool
	}{{"limit-minus-one", limit - 1, true}, {"limit", limit, true}, {"limit-plus-one", limit + 1, false}} {
		t.Run(c.name, func(t *testing.T) {
			body := nodeAnswer()
			body += strings.Repeat(" ", c.length-len(body))
			server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
				writeXML(w, http.StatusOK, body)
			})
			limits := testLimits()
			limits.MaxResponseBytes = limit
			nodes, err := server.client(t, limits).ListNodes(ctx, "")
			if c.ok {
				if err != nil || len(nodes) != 1 {
					t.Fatalf("ListNodes = %v, %v; want one node", nodes, err)
				}
				return
			}
			onlyKind(t, err, cucm.ErrTooLarge)
		})
	}
}

func TestResponseLimit_EndlessBody_StopsAtTheLimit(t *testing.T) {
	// Catches: a client that buffers an endless chunked answer until memory is gone. The server
	// stops when the client hangs up, which proves the client stopped reading.
	hungUp := make(chan struct{})
	server := newProbeServer(t, func(w http.ResponseWriter, r *http.Request, _ int, _ []byte) {
		w.Header().Set("Content-Type", "text/xml")
		chunk := []byte(strings.Repeat("x", 4096))
		for {
			if _, err := w.Write(chunk); err != nil {
				close(hungUp)
				return
			}
			flush(w)
			if r.Context().Err() != nil {
				close(hungUp)
				return
			}
		}
	})
	limits := testLimits()
	limits.MaxResponseBytes = 10_000
	_, err := server.client(t, limits).ListNodes(ctx, "")
	onlyKind(t, err, cucm.ErrTooLarge)
	select {
	case <-hungUp:
	case <-time.After(10 * time.Second):
		t.Fatal("the server was still writing: the client did not stop reading")
	}
}

func TestResponseLimit_DoesNotApplyToTheFileOfGetOneFile(t *testing.T) {
	// Catches: the 64 MB limit of the listings applied to downloads, which would make every large
	// log file fail with ErrTooLarge.
	scenario := scenario(t)
	scenario.Files = []cucmfake.File{{Service: serviceCM, Name: "big.gz", AbsolutePath: "/big.gz", ModifiedDate: "d", Content: make([]byte, 50_000)}}
	options := cucmfake.New(t, scenario).Options()
	limits := testLimits()
	limits.MaxResponseBytes = 2000
	stream, err := newClient(t, options, limits).GetOneFile(ctx, publisherNode, "/big.gz")
	if err != nil {
		t.Fatal(err)
	}
	data, err := readAll(t, stream)
	if err != nil || len(data) != 50_000 {
		t.Fatalf("read %d bytes, err %v; want 50000", len(data), err)
	}
}

func TestMalformedAnswers_AreErrProtocol(t *testing.T) {
	// Catches: a damaged answer that is read as an empty success (a listing that silently shows no
	// files), and a node name or file entry that is accepted although it cannot be used.
	cases := []struct {
		name string
		body string
		call func(c *cucm.Client) error
	}{
		{"truncated-xml", nodeAnswer()[:90], listNodes},
		{"listing-is-not-xml", "<html>login page</html> not xml &", selectFiles},
		{"node-name-with-slash", clusterAnswer(`<Node HostName ="a/b" FQDN ="" />`), listNodes},
		{"node-name-empty", clusterAnswer(`<Node HostName =" " FQDN ="" />`), listNodes},
		{"file-size-not-a-number", fileAnswer("<name>a</name><absolutepath>/a</absolutepath><filesize>abc</filesize>"), selectFiles},
		{"file-size-negative", fileAnswer("<name>a</name><absolutepath>/a</absolutepath><filesize>-1</filesize>"), selectFiles},
		{"file-size-missing", fileAnswer("<name>a</name><absolutepath>/a</absolutepath>"), selectFiles},
		{"file-path-empty", fileAnswer("<name>a</name><absolutepath> </absolutepath><filesize>1</filesize>"), selectFiles},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
				writeXML(w, http.StatusOK, c.body)
			})
			onlyKind(t, c.call(server.client(t, testLimits())), cucm.ErrProtocol)
		})
	}
}

func listNodes(c *cucm.Client) error { _, err := c.ListNodes(ctx, ""); return err }
func selectFiles(c *cucm.Client) error {
	_, err := c.SelectLogFiles(ctx, publisherNode, serviceCM, nil)
	return err
}

func fileAnswer(fields string) string {
	return soapOpen + "<File>" + fields + "</File>" + soapClose
}

func TestSelectLogFiles_ZeroSizeFile_IsAccepted(t *testing.T) {
	// Catches: a boundary error that refuses an empty file (size 0 is valid, -1 is not).
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		writeXML(w, http.StatusOK, fileAnswer("<name>a</name><absolutepath>/a</absolutepath><filesize>0</filesize><modifiedDate> d </modifiedDate>"))
	})
	got, err := server.client(t, testLimits()).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
	want := []cucm.RemoteFile{{Name: "a", AbsolutePath: "/a", ModifiedDate: "d", Size: 0}}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("got %+v, %v; want %+v", got, err, want)
	}
}

func TestRequests_SendTheDocumentedShapeAndNeverTheLogin(t *testing.T) {
	// Catches: a wrong path or SOAPAction for an operation (the node answers 404 on a real system
	// and the fake cannot tell), a window in the wrong format or zone, a body that holds the real
	// login in the SFTP fields, and a value that is not escaped.
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		writeXML(w, http.StatusOK, soapOpen+`<x/>`+soapClose)
	})
	client := server.client(t, testLimits())
	window := &cucm.TimeWindow{
		From: time.Date(2026, 11, 6, 14, 5, 59, 0, time.FixedZone("CET", 3600)), // 13:05 UTC
		To:   time.Date(2026, 11, 7, 0, 0, 0, 0, time.UTC),
	}
	_, _ = client.ListNodes(ctx, "")
	_, _ = client.ListServiceLogs(ctx, publisherNode, nil)
	_, _ = client.SelectLogFiles(ctx, publisherNode, `A</ns:item><evil/>&`, window)
	_, _ = client.SelectLogFiles(ctx, publisherNode, serviceCM, nil)
	_, _ = client.GetOneFile(ctx, publisherNode, `/a&b/<c>.gz`)
	requests := server.seen()
	if len(requests) != 5 {
		t.Fatalf("%d requests, want 5", len(requests))
	}
	wantShapes := []struct{ path, action string }{
		{"/ast/ASTIsapi.dll", ``},
		{"/logcollectionservice2/services/LogCollectionPortTypeService", `"http://schemas.cisco.com/ast/soap/action/#LogCollectionPort#listNodeServiceLogs"`},
		{"/logcollectionservice2/services/LogCollectionPortTypeService", `"http://schemas.cisco.com/ast/soap/action/#LogCollectionPort#SelectLogFiles"`},
		{"/logcollectionservice2/services/LogCollectionPortTypeService", `"http://schemas.cisco.com/ast/soap/action/#LogCollectionPort#SelectLogFiles"`},
		{"/logcollectionservice/services/DimeGetFileService", `"http://schemas.cisco.com/ast/soap/action/#DimeGetFileServicePort#GetOneFile"`},
	}
	for index, want := range wantShapes {
		got := requests[index]
		wantMethod, wantType := http.MethodPost, "text/xml; charset=utf-8"
		if index == 0 {
			wantMethod, wantType = http.MethodGet, ""
		}
		if got.Method != wantMethod || got.Path != want.path || got.SOAPAction != want.action || got.ContentType != wantType {
			t.Fatalf("request %d = %s %s action %s type %s; want %s %s %s", index+1, got.Method, got.Path, got.SOAPAction, got.ContentType, wantMethod, want.path, want.action)
		}
		if containsSecret(got.Body) {
			t.Fatalf("request %d body holds the login: %s", index+1, got.Body)
		}
	}
	windowed := requests[2].Body
	for _, fragment := range []string{
		"<ns:FromDate>11/06/26 01:05 PM</ns:FromDate>", "<ns:ToDate>11/07/26 12:00 AM</ns:ToDate>",
		"<ns:RelText>None</ns:RelText><ns:RelTime>0</ns:RelTime>", "<ns:ZipInfo>false</ns:ZipInfo>",
		"<ns:JobType>DownloadtoClient</ns:JobType>", "<ns:Frequency>OnDemand</ns:Frequency>",
		"<ns:TimeZone>Client: (GMT+0:0)Greenwich Mean Time-Europe/London</ns:TimeZone>",
		"<ns:item>A&lt;/ns:item&gt;&lt;evil/&gt;&amp;</ns:item>",
	} {
		if !strings.Contains(windowed, fragment) {
			t.Errorf("windowed selectLogFiles body lacks %s\n%s", fragment, windowed)
		}
	}
	if strings.Contains(windowed, "<evil/>") {
		t.Errorf("the service name was not escaped: %s", windowed)
	}
	if full := requests[3].Body; !strings.Contains(full, "<ns:ToDate></ns:ToDate><ns:FromDate></ns:FromDate>") {
		t.Errorf("a nil window must send empty dates: %s", full)
	}
	if file := requests[4].Body; !strings.Contains(file, "<ns:FileName>/a&amp;b/&lt;c&gt;.gz</ns:FileName>") {
		t.Errorf("the path was not escaped: %s", file)
	}
}

func TestRequests_NodeOutsideTheDomain_SendsNothing(t *testing.T) {
	// Catches: a request, and with it the credentials, going to a host that the Publisher's answer
	// named but that lies outside the cluster domain.
	fake := cucmfake.New(t, scenario(t))
	client := fakeClient(t, fake)
	for _, node := range []string{"evil.example.com", "203.0.113.9", "a/b", ""} {
		calls := []func() error{
			func() error { _, err := client.SelectLogFiles(ctx, node, serviceCM, nil); return err },
			func() error { _, err := client.GetOneFile(ctx, node, sdlOnePath); return err },
		}
		if node != "" { // an empty via is the Publisher for listNodeServiceLogs, not a refused node
			calls = append(calls, func() error { _, err := client.ListServiceLogs(ctx, node, nil); return err })
		}
		for _, call := range calls {
			onlyKind(t, call(), cucm.ErrProtocol)
		}
	}
	for _, name := range []string{"listNodeServiceLogs", "selectLogFiles", "GetOneFile"} {
		if got := fake.Requests(name); got != 0 {
			t.Fatalf("%d %s requests were sent to a refused node", got, name)
		}
	}
}

func TestRequests_NodeOverride_SendsTheRequestToTheOverrideHost(t *testing.T) {
	// Catches: an override that is ignored by the transport, so that the node's own name is
	// resolved instead of the address the operator configured.
	fake := cucmfake.New(t, scenario(t))
	options := fake.Options()
	options.Overrides = map[string]string{"cucm9.elsewhere.example": "127.0.0.1"}
	files, err := newClient(t, options, testLimits()).SelectLogFiles(ctx, "cucm9.elsewhere.example", serviceCM, nil)
	if err != nil || len(files) != 2 {
		t.Fatalf("SelectLogFiles = %v, %v", files, err)
	}
}

func TestListNodes_AnswerWithoutAnyNode_IsErrProtocol(t *testing.T) {
	// Catches: a 200 answer that holds no node (plain text, an empty return, or only the pseudo
	// node) read as "the cluster has no nodes". The supervisor stores that list as the topology and
	// stops every node worker. A cluster always has its Publisher, so this is not what is expected.
	cases := map[string]string{
		"plain-text":   "this is not xml",
		"empty-return": clusterAnswer(""),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
				writeXML(w, http.StatusOK, body)
			})
			nodes, err := server.client(t, testLimits()).ListNodes(ctx, "")
			if err == nil {
				t.Fatalf("ListNodes returned %v and no error", nodes)
			}
			onlyKind(t, err, cucm.ErrProtocol)
		})
	}
}

func TestDefaultLimits_FollowAD15(t *testing.T) {
	// Catches: a changed default: connect and TLS 10 s, headers 60 s, a call 2 minutes, a
	// stall 60 s, a download 30 minutes, listings 64 MB.
	want := cucm.Limits{
		ConnectTimeout: 10 * time.Second, HeaderTimeout: 60 * time.Second, RequestTimeout: 2 * time.Minute,
		StallTimeout: 60 * time.Second, DownloadTimeout: 30 * time.Minute, MaxResponseBytes: 64 << 20,
		ASTInterval: time.Second,
	}
	if got := cucm.DefaultLimits(); got != want {
		t.Fatalf("DefaultLimits = %+v, want %+v", got, want)
	}
}

func TestErrors_BodyBreaksMidAnswer_IsErrUnavailable(t *testing.T) {
	// Catches: a half answer that is parsed as a complete one (a listing that silently lacks
	// files), and a broken body reported as a protocol or size error.
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		w.Header().Set("Content-Type", "text/xml")
		w.Header().Set("Content-Length", "100000")
		_, _ = io.WriteString(w, soapOpen+"<processNode><name>cucm1</name>")
		flush(w)
		panic(http.ErrAbortHandler)
	})
	_, err := server.client(t, testLimits()).ListNodes(ctx, "")
	onlyKind(t, err, cucm.ErrUnavailable)
}

func TestListServiceLogs_AnswerWithoutNodeName_IsFiledUnderTheRequestedNode(t *testing.T) {
	// Catches: an answer without a node name that is dropped or filed under an empty name.
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		writeXML(w, http.StatusOK, soapOpen+`<r><listNodeServiceLogsReturn><ServiceLog><item> Cisco CallManager </item><item>Cisco Tomcat</item></ServiceLog></listNodeServiceLogsReturn></r>`+soapClose)
	})
	got, err := server.client(t, testLimits()).ListServiceLogs(ctx, publisherNode, []cucm.Node{{Name: publisherNode}})
	if err != nil || len(got.Nodes) != 1 || !slices.Equal(got.Nodes[publisherNode], []string{"Cisco CallManager", "Cisco Tomcat"}) {
		t.Fatalf("ListServiceLogs = %v, %v", got, err)
	}
}

func TestListServiceLogs_BrokenAnswer_IsErrProtocol(t *testing.T) {
	// Catches: a damaged service list that is taken for an empty one.
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		writeXML(w, http.StatusOK, soapOpen+`<listNodeServiceLogsReturn><name>a</nam>`)
	})
	_, err := server.client(t, testLimits()).ListServiceLogs(ctx, publisherNode, nil)
	onlyKind(t, err, cucm.ErrProtocol)
}
