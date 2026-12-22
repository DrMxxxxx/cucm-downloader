// Package cucm holds the protocol adapters for the AST interface, the Log Collection service and
// GetOneFile. It touches neither disk nor database. The request and response shapes are verified
// against a CUCM 15.0.1 test system: the Log Collection answers and faults are multipart/related
// (XOP), the GetOneFile answer is multipart/related from Axis1 and its fault is plain XML, and the
// download of a closed .gz file works. Not verified are the throttle fault texts and the GetOneFile
// content type for files that are not .txt.
package cucm

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/netip"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
)

const (
	pathLogCollection = "/logcollectionservice2/services/LogCollectionPortTypeService"
	pathFileService   = "/logcollectionservice/services/DimeGetFileService"

	sxmlNamespace    = "http://schemas.cisco.com/ast/soap"
	sxmlActionFormat = "http://schemas.cisco.com/ast/soap/action/#%s#%s"
	portTypeLog      = "LogCollectionPort"
	portTypeFile     = "DimeGetFileServicePort"

	contentTypeXML  = "text/xml; charset=utf-8"
	maxFaultBytes   = 64 << 10
	idleConnTimeout = 90 * time.Second
	maxIdlePerHost  = 8
	maxPort         = 65535
)

// Client talks to the nodes of one cluster. It is safe for concurrent use.
type Client struct {
	publisher string
	port      int
	dnsSuffix string
	overrides map[string]string
	cred      Credentials
	limits    Limits
	http      *http.Client
	pacer     *pacer

	// fqdns holds the FQDNs of the last successful ListNodes by lower-case node name.
	fqdnsMu sync.RWMutex
	fqdns   map[string]string
}

// NewClient builds a client for one cluster. Every request carries basic authentication, and the
// session cookie is reused. Redirects are never followed, so credentials stay with the host
// they were meant for.
//
// c is the cluster configuration, whose NodeOverrides keys are lower case, as config.Load returns
// them. Unless c.InsecureSkipVerify is set, c.RootCAs must hold the
// trusted certificates. cred is the login, and lim holds the timeouts.
//
// It returns the client, or an error for an unusable configuration.
func NewClient(c config.Cluster, cred Credentials, lim Limits) (*Client, error) {
	switch {
	case c.Publisher == "":
		return nil, errors.New("cucm: the publisher is required")
	case c.SOAPPort < 1 || c.SOAPPort > maxPort:
		return nil, errors.New("cucm: the SOAP port is out of range")
	case !c.InsecureSkipVerify && c.RootCAs == nil:
		return nil, errors.New("cucm: certificate verification needs a CA bundle")
	case cred.Username() == "":
		return nil, errors.New("cucm: the user name is required")
	case !lim.valid():
		return nil, errors.New("cucm: all limits must be positive")
	}
	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, fmt.Errorf("cucm: %w", err)
	}
	dialer := &net.Dialer{Timeout: lim.ConnectTimeout}
	transport := &http.Transport{
		DialContext: dialer.DialContext,
		TLSClientConfig: &tls.Config{
			RootCAs:            c.RootCAs,
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: c.InsecureSkipVerify, //nolint:gosec // per-cluster opt-out of TLS verification, for test systems only
		},
		TLSHandshakeTimeout:   lim.ConnectTimeout,
		ResponseHeaderTimeout: lim.HeaderTimeout,
		IdleConnTimeout:       idleConnTimeout,
		MaxIdleConnsPerHost:   maxIdlePerHost,
	}
	return &Client{
		publisher: c.Publisher,
		port:      c.SOAPPort,
		dnsSuffix: c.DNSSuffix,
		overrides: c.NodeOverrides,
		cred:      cred,
		limits:    lim,
		pacer:     newPacer(lim.ASTInterval),
		http: &http.Client{
			Transport: transport,
			Jar:       jar,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// ListNodes asks one node of the cluster for the node list through AST GetClusterInfoList. On
// success it remembers the FQDNs of the nodes for address.
//
// via is the node to ask. "" means the Publisher, otherwise the node of that name.
//
// It returns the nodes in the order of the answer.
func (c *Client) ListNodes(ctx context.Context, via string) ([]Node, error) {
	host, err := c.hostOf(via)
	if err != nil {
		return nil, err
	}
	var nodes []Node
	err = c.ast(ctx, host, operationClusterInfo, queryClusterInfo, func(body io.Reader) (err error) {
		nodes, err = parseClusterNodes(body, c.publisher)
		return err
	})
	if err != nil {
		return nil, err
	}
	c.rememberFQDNs(nodes)
	return nodes, nil
}

// ListServiceStates asks one node for the service states of the cluster through AST
// getServiceInfoRequest. Only a Host that answers with ReturnCode 0 holds current data.
//
// via is the node to ask, as in ListNodes. nodes are the nodes the answer is matched to.
//
// It returns the states by node name.
func (c *Client) ListServiceStates(ctx context.Context, via string, nodes []Node) (ServiceStates, error) {
	host, err := c.hostOf(via)
	if err != nil {
		return ServiceStates{}, err
	}
	var states ServiceStates
	err = c.ast(ctx, host, operationServiceInfo, queryServiceInfo, func(body io.Reader) (err error) {
		states, err = parseServiceStates(body, nodes)
		return err
	})
	if err != nil {
		return ServiceStates{}, err
	}
	return states, nil
}

// hostOf is the host a request goes to: the Publisher for "", otherwise the node of that name.
func (c *Client) hostOf(via string) (string, error) {
	if via == "" {
		return c.publisher, nil
	}
	return c.address(via)
}

func (c *Client) rememberFQDNs(nodes []Node) {
	fqdns := make(map[string]string, len(nodes))
	for _, node := range nodes {
		if node.FQDN != "" {
			fqdns[strings.ToLower(node.Name)] = node.FQDN
		}
	}
	c.fqdnsMu.Lock()
	defer c.fqdnsMu.Unlock()
	c.fqdns = fqdns
}

func (c *Client) knownFQDN(node string) (string, bool) {
	c.fqdnsMu.RLock()
	defer c.fqdnsMu.RUnlock()
	fqdn, found := c.fqdns[strings.ToLower(node)]
	return fqdn, found
}

// ListServiceLogs asks one host which services have log files. The Publisher answers with one
// block per node of the cluster, and a Subscriber only with empty lists.
//
// via is the host to ask, as in ListNodes. nodes are the nodes the blocks of the answer are matched to.
//
// It returns the services by node name.
func (c *Client) ListServiceLogs(ctx context.Context, via string, nodes []Node) (ServiceLogs, error) {
	host, err := c.hostOf(via)
	if err != nil {
		return ServiceLogs{}, err
	}
	body := render(opListNodeServiceLogs.name, requestData{Namespace: sxmlNamespace})
	asked := via
	if asked == "" {
		asked = c.publisher
	}
	var logs ServiceLogs
	err = c.soap(ctx, opListNodeServiceLogs, host, pathLogCollection, body, func(answer io.Reader) (err error) {
		logs, err = parseServiceLogs(answer, asked, nodes)
		return err
	})
	if err != nil {
		return ServiceLogs{}, err
	}
	return logs, nil
}

// SelectLogFiles lists the log files of one service on one node.
//
// node and service select what to list. A nil window requests a full listing without date filter.
// It returns the listed files.
func (c *Client) SelectLogFiles(ctx context.Context, node, service string, w *TimeWindow) ([]RemoteFile, error) {
	host, err := c.address(node)
	if err != nil {
		return nil, err
	}
	from, to := formatWindow(w)
	body := render(opSelectLogFiles.name, requestData{
		Namespace: sxmlNamespace, Service: service, TimeZone: timeZoneText, Port: placeholderPort,
		From: from, To: to, Login: placeholderLogin, Folder: placeholderFolder,
	})
	var files []RemoteFile
	err = c.soap(ctx, opSelectLogFiles, host, pathLogCollection, body, func(answer io.Reader) (err error) {
		files, err = parseFiles(answer)
		return err
	})
	if err != nil {
		return nil, err
	}
	return files, nil
}

// address returns the host to contact for a node, which is where the credentials go. A node name
// comes from the Publisher's answer and is not trusted. In this order:
//  1. an entry of node_overrides wins, found by the lower-case node name;
//  2. a name equal to the Publisher value is used as it is, which covers a node whose name is its IP;
//  3. if the domain is known, an FQDN that the last node list reported is used when it lies
//     inside the domain, and refused otherwise;
//  4. without a known FQDN, a short name gets the domain, or stays as it is if there is none;
//  5. a dotted name or an IP must lie inside the domain, or no request is sent.
//
// The domain is dns_suffix, or else the Publisher's domain. It is never derived from an IP address.
func (c *Client) address(node string) (string, error) {
	if override, found := c.overrides[strings.ToLower(node)]; found {
		return override, nil
	}
	if strings.EqualFold(node, c.publisher) {
		return c.publisher, nil
	}
	if !names.Valid(node) {
		return "", fail(ErrProtocol, "address", "the node name is not a valid host name")
	}
	domain := c.domain()
	if fqdn, known := c.knownFQDN(node); known && domain != "" {
		if inDomain(fqdn, domain) {
			return fqdn, nil
		}
		return "", outsideDomain(node)
	}
	isIP := isIPAddress(node)
	if !isIP && !strings.Contains(node, ".") {
		if domain == "" {
			return node, nil
		}
		return node + "." + domain, nil
	}
	if !isIP && inDomain(node, domain) {
		return node, nil
	}
	return "", outsideDomain(node)
}

// inDomain tells whether name ends in "." and domain, ignoring case. Nothing is inside an unknown domain.
func inDomain(name, domain string) bool {
	return domain != "" && strings.HasSuffix(strings.ToLower(name), "."+strings.ToLower(domain))
}

func outsideDomain(node string) error {
	return fail(ErrProtocol, "address", "node "+node+" lies outside the cluster domain, or the domain "+
		"is unknown, and has no entry in node_overrides, so no request is sent. Add the node to node_overrides")
}

func isIPAddress(host string) bool {
	_, err := netip.ParseAddr(host)
	return err == nil
}

// domain is the domain that node names must belong to: dns_suffix, or the Publisher's own domain. A
// Publisher given as an IP address, or without a dot, has none.
func (c *Client) domain() string {
	if c.dnsSuffix != "" {
		return c.dnsSuffix
	}
	if isIPAddress(c.publisher) {
		return ""
	}
	_, rest, found := strings.Cut(c.publisher, ".")
	if !found {
		return ""
	}
	return rest
}

// endpoint is the one place that fixes the scheme: every request goes out over https. query may be "".
func (c *Client) endpoint(host, path, query string) string {
	target := url.URL{
		Scheme: "https", Host: net.JoinHostPort(host, strconv.Itoa(c.port)), Path: path, RawQuery: query,
	}
	return target.String()
}

// newRequest builds a request to target that carries the basic authentication of the client. body may
// be nil. The error is the raw one of net/http, which the callers classify.
func (c *Client) newRequest(ctx context.Context, method, target string, body io.Reader) (*http.Request, error) {
	request, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return nil, err
	}
	request.SetBasicAuth(c.cred.Username(), c.cred.Password())
	return request, nil
}

// do sends request. A network error becomes ErrUnavailable, and a cancelled parent context stays a
// context error (see networkError).
func (c *Client) do(parent context.Context, operation string, request *http.Request) (*http.Response, error) {
	response, err := c.http.Do(request)
	if err != nil {
		return nil, networkError(parent, operation, err)
	}
	return response, nil
}

// send posts one SOAP envelope to path of host. ctx is the context of the request and parent the one
// of the caller, whose cancellation networkError tells from a network failure.
func (c *Client) send(ctx, parent context.Context, op soapOperation, host, path string, body []byte) (*http.Response, error) {
	request, err := c.newRequest(ctx, http.MethodPost, c.endpoint(host, path, ""), bytes.NewReader(body))
	if err != nil {
		return nil, fail(ErrProtocol, op.name, "cannot build the request")
	}
	request.Header.Set("Content-Type", contentTypeXML)
	request.Header.Set("SOAPAction", `"`+op.soapAction()+`"`)
	return c.do(parent, op.name, request)
}

// networkError keeps the cause but drops the URL, which would repeat the host.
func networkError(parent context.Context, operation string, err error) error {
	if parentErr := parent.Err(); parentErr != nil {
		return fmt.Errorf("cucm: %s: %w", operation, parentErr)
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		err = urlErr.Err
	}
	return fail(ErrUnavailable, operation, err.Error())
}

// soap runs one call with the request timeout and streams the body of a successful answer through
// the envelope reader to decode.
//
// decode reads the SOAP envelope and returns a plain error. An error of the envelope or of decode
// becomes ErrProtocol, unless the transfer itself failed (see readAnswer).
func (c *Client) soap(parent context.Context, op soapOperation, host, path string, body []byte, decode func(io.Reader) error) error {
	operation := op.name
	ctx, cancel := context.WithTimeout(parent, c.limits.RequestTimeout)
	defer cancel()
	response, err := c.send(ctx, parent, op, host, path, body)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return statusError(operation, response, "")
	}
	answer := newLimitedBody(response.Body, c.limits.MaxResponseBytes)
	return readAnswer(parent, operation, answer, func(reader io.Reader) error {
		envelope, err := envelopeReader(response.Header.Get("Content-Type"), reader)
		if err == nil {
			err = decode(envelope)
		}
		if err != nil {
			return failCause(ErrProtocol, operation, err)
		}
		return nil
	})
}

// limitedBody delivers at most limit bytes of a response body. The first byte beyond the limit
// ends the read with ErrTooLarge, and the first other read error is remembered, so that the verdict
// does not depend on what a parser made of the error.
type limitedBody struct {
	source io.Reader
	limit  int64
	read   int64
	err    error
}

func newLimitedBody(body io.Reader, limit int64) *limitedBody {
	// One byte more than the limit is enough to tell that the body is too large.
	return &limitedBody{source: io.LimitReader(body, limit+1), limit: limit}
}

func (b *limitedBody) Read(p []byte) (int, error) {
	if b.err != nil {
		return 0, b.err
	}
	n, err := b.source.Read(p)
	b.read += int64(n)
	if b.read > b.limit {
		b.err = ErrTooLarge
		return n - int(b.read-b.limit), b.err
	}
	if err != nil && !errors.Is(err, io.EOF) {
		b.err = err
	}
	return n, err
}

// drain reads the rest of the body, so that the whole transfer is checked against the limit and
// the timeout, as when the body was read first. It returns the remembered error of the body, if
// any.
func (b *limitedBody) drain() error {
	_, _ = io.Copy(io.Discard, b)
	return b.err
}

// readAnswer lets process read the body, then drains it. A failed transfer wins over the verdict of
// process, because a parser sees a cut-off body as a syntax error. process must return classified
// errors.
func readAnswer(parent context.Context, operation string, body *limitedBody, process func(io.Reader) error) error {
	processErr := process(body)
	if err := body.drain(); err != nil {
		return bodyError(parent, operation, err)
	}
	return processErr
}

func bodyError(parent context.Context, operation string, err error) error {
	if errors.Is(err, ErrTooLarge) {
		return fail(ErrTooLarge, operation, "the response exceeds its limit")
	}
	return networkError(parent, operation, err)
}

// statusError maps a response with a status other than 200 to an error. It does not close the body.
// subject is the file the call asked for, or "". A fault only means that the file is gone if it names
// the file, because ErrFileGone is irreversible.
func statusError(operation string, response *http.Response, subject string) error {
	// A body that cannot be read only costs the fault detail.
	data, _ := io.ReadAll(io.LimitReader(response.Body, maxFaultBytes))
	// The Log Collection service wraps its faults in multipart. If that fails, the raw bytes are tried.
	if envelope, err := soapEnvelope(response.Header.Get("Content-Type"), data); err == nil {
		data = envelope
	}
	fault := parseFault(data)
	code := strconv.Itoa(response.StatusCode)
	// The order is the precedence, and each case may only rely on the ones above it:
	//  1. 401 and 403 are definitive, whatever the body says;
	//  2. the not-authorized fault means a missing role, even behind a 500;
	//  3. throttling comes before the gone check;
	//  4. a gone fault comes before the generic 404;
	//  5. a 404 without fault, and the not-ready faults, mean a node that is still starting;
	//  6. 502 and 504 are transient;
	//  7. any other fault is a protocol error, and only then does a bare 5xx count as unavailable.
	switch {
	case response.StatusCode == http.StatusUnauthorized:
		return fail(ErrAuth, operation, "status "+code+", "+loginHint)
	case response.StatusCode == http.StatusForbidden:
		return fail(ErrAuth, operation, "status "+code+", "+forbiddenHint(operation))
	case isNotAuthorizedFault(fault):
		return fail(ErrAuth, operation, notAuthorizedDetail(fault))
	case response.StatusCode == http.StatusServiceUnavailable || isThrottleFault(fault):
		return fail(ErrThrottled, operation, "status "+code)
	case operation == templateGetOneFile && isGoneFault(fault, subject):
		return fail(ErrFileGone, operation, fault)
	case response.StatusCode == http.StatusNotFound && fault == "":
		// A starting node answers 404 with an HTML page until its services are deployed.
		return fail(ErrUnavailable, operation, "status "+code+", service not ready")
	case isNotReadyFault(fault):
		return fail(ErrUnavailable, operation, "fault: "+fault)
	case response.StatusCode == http.StatusBadGateway || response.StatusCode == http.StatusGatewayTimeout:
		return fail(ErrUnavailable, operation, "status "+code)
	case fault != "":
		return fail(ErrProtocol, operation, "fault: "+fault)
	case response.StatusCode >= http.StatusInternalServerError:
		return fail(ErrUnavailable, operation, "status "+code)
	default:
		return fail(ErrProtocol, operation, "status "+code)
	}
}

// The gone-fault words include the wording seen on CUCM 15.0.1 ("FileName <path> do not exist"). The
// throttle words are guesses from Cisco documentation. The not-ready words are the faults a CUCM 15.0.1
// Subscriber answered in the first minutes after its Publisher stopped. A wrong guess only
// changes the reaction: an unknown fault counts as a file attempt.
var (
	throttleFaultWords = []string{"exceeded allowed rate", "throttl", "too many requests"}
	goneFaultWords     = []string{"not found", "does not exist", "do not exist", "no such file"}
	notReadyFaultWords = []string{"exceptionininitializererror", "logcollectionservice -102"}
)

// notAuthorizedPhrase is the wording seen on CUCM 15.0.1 when the user lacks a role: "<userid> is not
// authorized to access logcollectionservice2". The login itself worked.
const notAuthorizedPhrase = "is not authorized to access"

// maxServiceRunes bounds the service word of that fault, so that an odd fault cannot put a long word
// into a log line.
const maxServiceRunes = 64

func isNotAuthorizedFault(fault string) bool {
	return strings.Contains(strings.ToLower(fault), notAuthorizedPhrase)
}

// The roles a CUCM 15.0.1 user needs. Measured on a test system: AST without roleAST
// answers HTTP 403, and the log collection API without roleLogCollection answers the
// not-authorized fault. A 403 of the log collection API was not seen there, so forbiddenHint names
// both roles for it.
const (
	roleAST           = "Standard CCM Admin Users"
	roleLogCollection = "Standard SERVICEABILITY"
	serviceLogs       = "logcollectionservice2"
	loginHint         = "user name or password rejected"
	rolesHint         = "check the roles of the CUCM user"
	needsRole         = "the CUCM user needs the role"
	needsRoles        = "the CUCM user needs the roles"
	notAuthorized     = "not authorized to access"
)

// forbiddenHint names the role a 403 points to. AST needs roleAST. For the log collection API both
// roles are named, see above.
func forbiddenHint(operation string) string {
	if isASTOperation(operation) {
		return needsRole + " " + roleAST
	}
	return needsRoles + " " + roleAST + " and " + roleLogCollection
}

// notAuthorizedDetail names the service of the fault and the role that is missing, or points to the
// roles of the CUCM user for a service without a known role. The user id in front of the phrase is
// left out.
func notAuthorizedDetail(fault string) string {
	// The lower case text is used throughout, because lower casing can change the byte length.
	_, after, _ := strings.Cut(strings.ToLower(fault), notAuthorizedPhrase)
	service := faultService(after)
	if service == "" {
		return notAuthorized + ", " + rolesHint
	}
	hint := rolesHint
	if service == serviceLogs {
		hint = needsRole + " " + roleLogCollection
	}
	return notAuthorized + " " + service + ", " + hint
}

// faultService returns the service of the fault: the first word after the phrase, without trailing
// punctuation and cut to maxServiceRunes. It is empty when there is no such word.
func faultService(after string) string {
	words := strings.Fields(after)
	if len(words) == 0 {
		return ""
	}
	service := strings.TrimRight(words[0], ".,;:!?'\"")
	if runes := []rune(service); len(runes) > maxServiceRunes {
		service = string(runes[:maxServiceRunes])
	}
	return service
}

func isThrottleFault(fault string) bool { return containsAny(fault, throttleFaultWords) }

func isNotReadyFault(fault string) bool { return containsAny(fault, notReadyFaultWords) }

// isGoneFault is true only for a fault that says the file is missing and names the file or its path.
func isGoneFault(fault, subject string) bool {
	if subject == "" || !containsAny(fault, goneFaultWords) {
		return false
	}
	lower := strings.ToLower(fault)
	return strings.Contains(lower, strings.ToLower(subject)) ||
		strings.Contains(lower, strings.ToLower(path.Base(subject)))
}

func containsAny(text string, words []string) bool {
	lower := strings.ToLower(text)
	for _, word := range words {
		if strings.Contains(lower, word) {
			return true
		}
	}
	return false
}
