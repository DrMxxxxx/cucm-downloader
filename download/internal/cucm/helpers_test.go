package cucm_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

// The login of the fake server. Both are synthetic markers that must never appear in an error.
const (
	testUser     = "axl-user"
	testPassword = "S3cret-pw-Zq81" // synthetic test value, allowlisted in .gitleaks.toml
)

var ctx = context.Background()

// Paths of the synthetic files. The path of the third one holds characters that need XML escaping.
const (
	sdlOnePath    = "/var/log/active/cm/trace/sdl/SDL001_100_000001.txt.gz"
	sdlTwoPath    = "/var/log/active/cm/trace/sdl/SDL001_100_000002.txt.gz"
	tomcatPath    = "/var/log/active/tomcat/logs/catalina.out"
	oddPath       = `/var/log/active/a&b/<x>"y'.txt.gz`
	serviceCM     = "Cisco CallManager"
	serviceTomcat = "Cisco Tomcat"
)

func gzipped(t testing.TB, content string) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	if _, err := writer.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

// tomcatModified is the time the fake filters the tomcat file by: 14:00 GMT, inside the window of the
// window tests (2026-11-06 13:05 to 2026-11-07 00:00 GMT). The raw ModifiedDate text is not parsed.
var tomcatModified = time.Date(2026, 11, 6, 14, 0, 0, 0, time.UTC)

func scenario(t testing.TB) cucmfake.Scenario {
	return cucmfake.Scenario{
		Username:    testUser,
		Password:    testPassword,
		Nodes:       []cucmfake.Node{{Name: "cucm1", Usage: "Publisher"}, {Name: "cucm2", Usage: "Subscriber"}},
		ServiceLogs: []string{serviceCM, serviceTomcat},
		Files: []cucmfake.File{
			{Service: serviceCM, Name: "SDL001_100_000001.txt.gz", AbsolutePath: sdlOnePath,
				ModifiedDate: "Fri Nov 06 12:00:01 CET 2026", Content: gzipped(t, "first\n")},
			{Service: serviceCM, Name: "SDL001_100_000002.txt.gz", AbsolutePath: sdlTwoPath,
				ModifiedDate: "not a date at all", Content: gzipped(t, "second\n")},
			{Service: serviceTomcat, Name: "catalina.out", AbsolutePath: tomcatPath,
				ModifiedDate: "Fri Nov 06 11:00:00 CET 2026", Modified: tomcatModified, Content: []byte("plain tomcat text\n")},
		},
	}
}

// publisherNode is the node name that equals the Publisher value, so that every address check lets
// it through and the request goes to the local server.
const publisherNode = "127.0.0.1"

// testLimits are short enough to keep timeouts testable and long enough never to fire by accident.
func testLimits() cucm.Limits {
	return cucm.Limits{
		ConnectTimeout:   5 * time.Second,
		HeaderTimeout:    5 * time.Second,
		RequestTimeout:   5 * time.Second,
		StallTimeout:     5 * time.Second,
		DownloadTimeout:  time.Minute,
		MaxResponseBytes: 1 << 20,
		ASTInterval:      time.Millisecond,
	}
}

// newClient builds a client through config.Load and NewClient for a local server.
func newClient(t testing.TB, options cucmfake.ClusterOptions, limits cucm.Limits) *cucm.Client {
	t.Helper()
	cluster := cucmfake.LoadCluster(t, options)
	client, err := cucm.NewClient(cluster, cluster.Credentials, limits)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client
}

func fakeClient(t testing.TB, fake *cucmfake.Server) *cucm.Client {
	t.Helper()
	return newClient(t, fake.Options(), testLimits())
}

// recorded is what a probe server saw of one request.
type recorded struct {
	Method      string
	Path        string
	SOAPAction  string
	ContentType string
	Authorize   string
	Cookie      string
	Remote      string
	Body        string
}

// probeServer is a TLS server with a scripted handler. It records every request and counts the
// connections that were opened.
type probeServer struct {
	*httptest.Server
	mu          sync.Mutex
	requests    []recorded
	connections atomic.Int32
	release     chan struct{}
}

// newProbeServer starts a server whose handler h receives the request and its body. Handlers that
// wait end when the client hangs up or when the test is over.
func newProbeServer(t testing.TB, h func(w http.ResponseWriter, r *http.Request, call int, body []byte)) *probeServer {
	t.Helper()
	probe := &probeServer{release: make(chan struct{})}
	probe.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		probe.mu.Lock()
		probe.requests = append(probe.requests, recorded{
			Method: r.Method, Path: r.URL.Path, SOAPAction: r.Header.Get("SOAPAction"),
			ContentType: r.Header.Get("Content-Type"), Authorize: r.Header.Get("Authorization"),
			Cookie: r.Header.Get("Cookie"), Remote: r.RemoteAddr, Body: string(body),
		})
		call := len(probe.requests)
		probe.mu.Unlock()
		h(w, r, call, body)
	}))
	probe.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			probe.connections.Add(1)
		}
	}
	probe.StartTLS()
	t.Cleanup(probe.Close)
	t.Cleanup(func() { close(probe.release) })
	return probe
}

func (p *probeServer) seen() []recorded {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]recorded(nil), p.requests...)
}

func (p *probeServer) options() cucmfake.ClusterOptions {
	parsed, err := url.Parse(p.URL)
	if err != nil {
		panic(err)
	}
	_, port, err := net.SplitHostPort(parsed.Host)
	if err != nil {
		panic(err)
	}
	number, err := strconv.Atoi(port)
	if err != nil {
		panic(err)
	}
	return cucmfake.ClusterOptions{
		Port:     number,
		CAPEM:    pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: p.Certificate().Raw}),
		Username: testUser, Password: testPassword,
	}
}

func (p *probeServer) client(t testing.TB, limits cucm.Limits) *cucm.Client {
	t.Helper()
	return newClient(t, p.options(), limits)
}

const (
	soapOpen  = `<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"><soapenv:Body>`
	soapClose = `</soapenv:Body></soapenv:Envelope>`
	oneNode   = `<Node HostName ="cucm1" FQDN ="cucm1.example.test"  Role ="CUCM Voice/Video" productTypeId ="1" ` +
		`DNSResolved ="true" ASTAlive ="true" />`
)

func writeXML(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "text/xml; charset=utf-8")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// clusterAnswer is a GetClusterInfoList answer that holds the given Node elements.
func clusterAnswer(nodes string) string {
	return `<GetClusterInformationListReply ErrorCode="0"><NodeList>` + nodes + `</NodeList></GetClusterInformationListReply>`
}

// nodeAnswer is a valid GetClusterInfoList answer with one node.
func nodeAnswer() string { return clusterAnswer(oneNode) }

// multipartType is the content type of a hand-written file answer.
const (
	boundary      = "TESTBOUNDARY"
	multipartType = `multipart/related; boundary=` + boundary
	envelopePart  = "--" + boundary + "\r\nContent-Type: application/xop+xml\r\n\r\n<envelope/>\r\n"
	filePartHead  = "--" + boundary + "\r\nContent-Type: application/octet-stream\r\nContent-Transfer-Encoding: binary\r\n\r\n"
	filePartEnd   = "\r\n--" + boundary + "--\r\n"
)

func flush(w http.ResponseWriter) {
	_ = http.NewResponseController(w).Flush()
}

// readAll drains a file stream and closes it.
func readAll(t testing.TB, stream io.ReadCloser) ([]byte, error) {
	t.Helper()
	data, err := io.ReadAll(stream)
	_ = stream.Close()
	return data, err
}

func containsSecret(text string) bool {
	return strings.Contains(text, testPassword) || strings.Contains(text, testUser) ||
		strings.Contains(text, "YXhsLXVzZXI6") // base64 of "axl-user:"
}

// foreignCAPEM returns a synthetic self-signed certificate that no test server uses. All httptest
// servers share one built-in certificate, so a second server cannot play the impostor.
func foreignCAPEM(t testing.TB) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(7), Subject: pkix.Name{CommonName: "foreign.example.test"},
		NotBefore: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), NotAfter: time.Date(2036, 1, 1, 0, 0, 0, 0, time.UTC),
		IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}
