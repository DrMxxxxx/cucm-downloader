// Package cucmfake is a fake CUCM server for tests. All its data is synthetic.
//
// One Server simulates one node. The response shapes are those of a CUCM 15.0.1 test system:
// Axis2 answers and faults of the Log Collection service in multipart/related, Axis1 multipart
// for GetOneFile, plain XML for the GetOneFile fault, and ISO-8859-1 XML for the AST interface.
// The fake rejects a wrong order of the selectLogFiles criteria as the real service does. Not
// verified are the throttle faults and the file type of extensions other than .txt.
//
// selectLogFiles filters by the FromDate and ToDate criteria, which are read as GMT with minute
// resolution. A file is listed if its Modified time lies in the window with both bounds inclusive,
// each bound being the start of its minute, so a file modified 30 seconds after the To minute is
// not listed. This is the narrowest plausible reading: a client that passes against it also passes
// against a wider real filter. Without both dates the listing is complete. A request with only one
// date, or with a date that does not parse, is answered with a fault and fails the test. A File
// whose Modified is zero lies outside every window. The real boundary, the real handling of
// malformed dates and whether the real filter uses the modification time are not verified.
package cucmfake

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	pathLogCollection = "/logcollectionservice2/services/LogCollectionPortTypeService"
	pathFileService   = "/logcollectionservice/services/DimeGetFileService"
	pathAST           = "/ast/ASTIsapi.dll"

	queryClusterInfo = "GetClusterInfoList"
	queryServiceInfo = "GetPreCannedInfo&Items=getServiceInfoRequest"

	opClusterInfo         = "GetClusterInfoList"
	opServiceInfo         = "getServiceInfoRequest"
	opListNodeServiceLogs = "listNodeServiceLogs"
	opSelectLogFiles      = "selectLogFiles"
	opGetOneFile          = "GetOneFile"

	authRealm      = `Basic realm="cucmfake"`
	certificatePEM = "CERTIFICATE"

	// dateLayout is the format of the FromDate and ToDate criteria. It is kept apart from the client's
	// own layout so that the fake checks the client independently.
	dateLayout = "01/02/06 03:04 PM"
	// invalidDatePrefix starts the text of the fault for a missing or unparsable date.
	invalidDatePrefix = "cucmfake: invalid selectLogFiles date: "
)

// criteriaOrder is the order of the selectLogFiles criteria that the real service accepts.
var criteriaOrder = []string{
	"ServiceLogs", "SystemLogs", "SearchStr", "Frequency", "JobType", "ToDate", "FromDate", "TimeZone",
	"RelText", "RelTime", "Port", "IPAddress", "UserName", "Password", "ZipInfo", "RemoteFolder",
}

// operationsByPath says which operations each URL serves.
var operationsByPath = map[string][]string{
	pathLogCollection: {opListNodeServiceLogs, opSelectLogFiles},
	pathFileService:   {opGetOneFile},
}

// Node is one node of the cluster. Name is the short host name and FQDN the name AST reports for it,
// which may be empty. Usage is Publisher or Subscriber, and AST does not report it. The SXML
// service list names every node by its FQDN, or by Name if the FQDN is empty.
type Node struct {
	Name  string
	Usage string
	FQDN  string
}

// Service is one service of a Host in the AST service answer. Status is the raw ServiceStatus.
type Service struct {
	Name   string
	Status int
}

// Host is one Host entry of the AST service answer. A Host with a ReturnCode other than 0 is
// rendered without Services, as AST does when it has no data for a node.
type Host struct {
	Name       string
	ReturnCode int
	Services   []Service
}

// File is a log file on the fake node. ModifiedDate is passed through as raw text and never parsed.
// Modified is the time the FromDate/ToDate filter compares; zero lies outside every window.
type File struct {
	Service      string
	Name         string
	AbsolutePath string
	ModifiedDate string
	Modified     time.Time
	Content      []byte
}

// Scenario is the initial content of a Server. ServiceLogs is what the listNodeServiceLogs answer
// lists for every node. EmptyServiceLists makes the answer list no service, as a CUCM Subscriber
// of the test system does; the Publisher answers with the services.
type Scenario struct {
	Username    string
	Password    string
	Nodes       []Node
	Hosts       []Host
	ServiceLogs []string
	// EmptyServiceLists makes every block of the listNodeServiceLogs answer carry a nil service list.
	EmptyServiceLists bool
	// LogCollectionDenied makes every listNodeServiceLogs and selectLogFiles call answer with the
	// fault of a user without the role Standard SERVICEABILITY. AST and GetOneFile are not affected.
	LogCollectionDenied bool
	Files               []File
}

// Failure is a scripted reply. Status 0 means HTTP 500, and an empty SOAPFault means an empty body.
// HTMLPage sends a Cisco HTML error page instead, as a starting CUCM node answers with HTTP 404.
// ASTReturnCode, if not 0 and used for an AST operation, makes the reply an AST answer with that
// code and HTTP 200, whatever Status says.
type Failure struct {
	Status        int
	SOAPFault     string
	HTMLPage      bool
	ASTReturnCode int
}

// Server simulates one CUCM node over TLS. It is safe for concurrent use.
type Server struct {
	t      testing.TB
	server *httptest.Server

	mu       sync.Mutex
	scenario Scenario
	failures map[string][]Failure
	requests map[string]int
}

// New starts a fake node and stops it through t.Cleanup.
//
// t receives the log of the server, and s is its initial content, which is copied.
//
// It returns the running server.
func New(t testing.TB, s Scenario) *Server {
	t.Helper()
	return start(t, s, "")
}

// NewAt is like New but listens on address, given as "host:port", instead of a free port on
// 127.0.0.1. A second node can so have its own host on the same port. A failure to listen fails
// the test.
func NewAt(t testing.TB, s Scenario, address string) *Server {
	t.Helper()
	return start(t, s, address)
}

// start runs a fake node on address, or on a free local port if address is empty.
func start(t testing.TB, s Scenario, address string) *Server {
	t.Helper()
	fake := &Server{
		t:        t,
		scenario: copyScenario(s),
		failures: make(map[string][]Failure),
		requests: make(map[string]int),
	}
	fake.server = httptest.NewUnstartedServer(http.HandlerFunc(fake.handle))
	if address != "" {
		// The unstarted server already listens on a free port; release it before the replacement.
		_ = fake.server.Listener.Close()
		listener, err := net.Listen("tcp", address)
		if err != nil {
			t.Fatalf("cucmfake: listen on %q: %v", address, err)
		}
		fake.server.Listener = listener
	}
	fake.server.StartTLS()
	t.Cleanup(fake.server.Close)
	return fake
}

func copyScenario(s Scenario) Scenario {
	s.Nodes = slices.Clone(s.Nodes)
	s.Hosts = slices.Clone(s.Hosts)
	for index := range s.Hosts {
		s.Hosts[index].Services = slices.Clone(s.Hosts[index].Services)
	}
	s.ServiceLogs = slices.Clone(s.ServiceLogs)
	s.Files = slices.Clone(s.Files)
	for index := range s.Files {
		s.Files[index].Content = slices.Clone(s.Files[index].Content)
	}
	return s
}

// URL returns the base URL of the server.
func (s *Server) URL() string {
	return s.server.URL
}

// Client returns an HTTP client that trusts the server's certificate.
func (s *Server) Client() *http.Client {
	return s.server.Client()
}

// CACertPEM returns the server's certificate in PEM form, for clients that build their own pool.
func (s *Server) CACertPEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: certificatePEM, Bytes: s.server.Certificate().Raw})
}

// ReplaceFile stores f under its absolute path, replacing a file of that path. Giving the same path
// new content or a new date simulates a reused file name.
func (s *Server) ReplaceFile(f File) {
	f.Content = slices.Clone(f.Content)
	s.mu.Lock()
	defer s.mu.Unlock()
	index := s.fileIndex(f.AbsolutePath)
	if index < 0 {
		s.scenario.Files = append(s.scenario.Files, f)
		return
	}
	s.scenario.Files[index] = f
}

// Rotate simulates a numbered log rotation with renames, as CUCM does for vos-audit.log: every file
// activePath.N becomes activePath.(N+1) and keeps its service, date and content, files beyond keep
// are dropped, the file at activePath becomes activePath.1, and active becomes the new file at
// activePath.
//
// activePath is the path of the active file, keep the number of rotated files that remain, and
// active the new active file, whose AbsolutePath must equal activePath. A keep below 1 or another
// path fails the test.
func (s *Server) Rotate(activePath string, keep int, active File) {
	s.t.Helper()
	if keep < 1 {
		s.t.Fatalf("cucmfake: Rotate keep %d is below 1", keep)
	}
	if active.AbsolutePath != activePath {
		s.t.Fatalf("cucmfake: Rotate active path %q differs from %q", active.AbsolutePath, activePath)
	}
	active.Content = slices.Clone(active.Content)
	prefix := activePath + "."
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := s.scenario.Files[:0]
	for _, file := range s.scenario.Files {
		switch number, rotated := rotationNumber(file.AbsolutePath, prefix); {
		case file.AbsolutePath == activePath:
			file = renumbered(file, prefix, 1)
		case rotated && number >= keep:
			continue
		case rotated:
			file = renumbered(file, prefix, number+1)
		}
		kept = append(kept, file)
	}
	s.scenario.Files = append(kept, active)
}

// Append adds bytes to the end of a file and so changes its size, as a log that keeps growing does.
// The listed modifiedDate and Modified stay as they are, because the fake has no clock; the size
// changes with the content, which is a new version for the listing.
//
// absolutePath names the file, and data is what is added. A path without a file fails the test.
func (s *Server) Append(absolutePath string, data []byte) {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	index := s.fileIndex(absolutePath)
	if index < 0 {
		s.t.Fatalf("cucmfake: Append: no file at %q", absolutePath)
	}
	s.scenario.Files[index].Content = append(slices.Clone(s.scenario.Files[index].Content), data...)
}

// CloseActive simulates the close of an active file, as CUCM does for a call log: the file at
// activePath is dropped, and a new file at closedPath serves its content gzipped. It keeps the
// service, modifiedDate and Modified of the active file, and its name is the last element of
// closedPath.
//
// activePath names the active file and closedPath the closed one. A path without a file fails the
// test.
func (s *Server) CloseActive(activePath, closedPath string) {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	index := s.fileIndex(activePath)
	if index < 0 {
		s.t.Fatalf("cucmfake: CloseActive: no file at %q", activePath)
	}
	active := s.scenario.Files[index]
	var packed bytes.Buffer
	writer := gzip.NewWriter(&packed)
	if _, err := writer.Write(active.Content); err != nil {
		s.t.Fatalf("cucmfake: CloseActive: %v", err)
	}
	if err := writer.Close(); err != nil {
		s.t.Fatalf("cucmfake: CloseActive: %v", err)
	}
	closed := File{
		Service:      active.Service,
		Name:         closedPath[strings.LastIndex(closedPath, "/")+1:],
		AbsolutePath: closedPath,
		ModifiedDate: active.ModifiedDate,
		Modified:     active.Modified,
		Content:      packed.Bytes(),
	}
	s.scenario.Files = append(slices.Delete(s.scenario.Files, index, index+1), closed)
}

// rotationNumber returns the number of a path of the form prefix plus digits.
func rotationNumber(absolutePath, prefix string) (int, bool) {
	digits, found := strings.CutPrefix(absolutePath, prefix)
	if !found || digits == "" || strings.Trim(digits, "0123456789") != "" {
		return 0, false
	}
	number, err := strconv.Atoi(digits)
	return number, err == nil
}

// renumbered returns file moved to prefix plus number, with its name changed to match.
func renumbered(file File, prefix string, number int) File {
	file.AbsolutePath = prefix + strconv.Itoa(number)
	file.Name = file.AbsolutePath[strings.LastIndex(file.AbsolutePath, "/")+1:]
	return file
}

// fileIndex must be called with mu held.
func (s *Server) fileIndex(absolutePath string) int {
	return slices.IndexFunc(s.scenario.Files, func(f File) bool {
		return f.AbsolutePath == absolutePath
	})
}

// FailNext makes the next request of an operation fail. Each call covers exactly one request, and
// several calls queue up.
//
// op is the operation name, such as GetOneFile, and f the reply to send.
func (s *Server) FailNext(op string, f Failure) {
	if f.Status == 0 {
		f.Status = http.StatusInternalServerError
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failures[op] = append(s.failures[op], f)
}

// Requests returns how many requests of an operation arrived, including failed and rejected ones.
func (s *Server) Requests(op string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests[op]
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		s.t.Logf("cucmfake: reading a request: %v", err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	op := operationOf(r, body)
	if op != "" {
		s.count(op)
	}
	if !s.authorized(r) {
		w.Header().Set("WWW-Authenticate", authRealm)
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if op == "" && r.URL.Path == pathAST {
		s.writeAST(w, http.StatusOK, unknownASTItem)
		return
	}
	if op == "" {
		s.writeFault(w, http.StatusInternalServerError, op, faultData{Code: faultCodeServer, Text: "unknown operation", Detail: faultDetailEmpty})
		return
	}
	if failure, found := s.takeFailure(op); found {
		s.writeFailure(w, op, failure)
		return
	}
	s.serve(w, op, body)
}

func operationOf(r *http.Request, body []byte) string {
	if r.URL.Path == pathAST {
		return astOperation(r)
	}
	op := soapOperation(body)
	if r.Method != http.MethodPost || !slices.Contains(operationsByPath[r.URL.Path], op) {
		return ""
	}
	return op
}

func (s *Server) count(op string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests[op]++
}

func (s *Server) authorized(r *http.Request) bool {
	username, password, found := r.BasicAuth()
	return found && username == s.scenario.Username && password == s.scenario.Password
}

func (s *Server) takeFailure(op string) (Failure, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	queue := s.failures[op]
	if len(queue) == 0 {
		return Failure{}, false
	}
	s.failures[op] = queue[1:]
	return queue[0], true
}

func (s *Server) serve(w http.ResponseWriter, op string, body []byte) {
	if s.scenario.LogCollectionDenied && isAxis2(op) {
		text := fmt.Sprintf(notAuthorizedFormat, s.scenario.Username)
		s.writeFault(w, http.StatusInternalServerError, op, faultData{Code: faultCodeServer, Text: text, Detail: faultDetailEmpty})
		return
	}
	switch op {
	case opClusterInfo:
		s.writeASTTemplate(w, opClusterInfo, s.nodesCopy())
	case opServiceInfo:
		s.writeASTTemplate(w, opServiceInfo, s.hostsCopy())
	case opListNodeServiceLogs:
		s.writeEnvelope(w, http.StatusOK, opListNodeServiceLogs, s.serviceLogs(), true)
	case opSelectLogFiles:
		s.serveSelection(w, body)
	case opGetOneFile:
		s.serveFile(w, body)
	}
}

// serveSelection answers selectLogFiles, or with the Axis2 fault for a wrong order of the criteria.
func (s *Server) serveSelection(w http.ResponseWriter, body []byte) {
	if name := firstUnexpectedElement(criteriaChildren(body), criteriaOrder); name != "" {
		fault := faultData{Code: faultCodeServer, Text: unexpectedSubelement + name, Detail: faultDetailEmpty}
		s.writeFault(w, http.StatusInternalServerError, opSelectLogFiles, fault)
		return
	}
	window, err := windowOf(body)
	if err != nil {
		// Errorf, not Fatalf: this runs in a server goroutine.
		s.t.Errorf("cucmfake: %v", err)
		fault := faultData{Code: faultCodeServer, Text: invalidDatePrefix + err.Error(), Detail: faultDetailEmpty}
		s.writeFault(w, http.StatusInternalServerError, opSelectLogFiles, fault)
		return
	}
	services := elementTexts(body, "ServiceLogs", "item")
	s.writeEnvelope(w, http.StatusOK, opSelectLogFiles, s.filesOf(services, window), true)
}

// timeWindow is the FromDate/ToDate range of a request. Filtered is false if the request has no
// dates.
type timeWindow struct {
	Filtered bool
	From, To time.Time
}

// contains reports whether modified lies in the window, both bounds inclusive.
func (w timeWindow) contains(modified time.Time) bool {
	if !w.Filtered {
		return true
	}
	return !modified.IsZero() && !modified.Before(w.From) && !modified.After(w.To)
}

// windowOf reads the FromDate and ToDate criteria of a selectLogFiles request as GMT.
func windowOf(body []byte) (timeWindow, error) {
	from := elementTexts(body, "FileSelectionCriteria", "FromDate")
	to := elementTexts(body, "FileSelectionCriteria", "ToDate")
	fromText, toText := strings.Join(from, ""), strings.Join(to, "")
	if fromText == "" && toText == "" {
		return timeWindow{}, nil
	}
	if fromText == "" || toText == "" {
		return timeWindow{}, fmt.Errorf("FromDate %q and ToDate %q must be both set or both empty", fromText, toText)
	}
	fromTime, err := time.ParseInLocation(dateLayout, fromText, time.UTC)
	if err != nil {
		return timeWindow{}, fmt.Errorf("FromDate: %w", err)
	}
	toTime, err := time.ParseInLocation(dateLayout, toText, time.UTC)
	if err != nil {
		return timeWindow{}, fmt.Errorf("ToDate: %w", err)
	}
	return timeWindow{Filtered: true, From: fromTime, To: toTime}, nil
}

func (s *Server) nodesCopy() []Node {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.scenario.Nodes)
}

func (s *Server) hostsCopy() []Host {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.scenario.Hosts)
}

// serviceLogBlock is one listNodeServiceLogsReturn of the answer.
type serviceLogBlock struct {
	Name     string
	Services []string
}

// serviceLogs returns one block per node, named by its FQDN if it has one. The services are shared
// by all blocks and are none at all if the scenario has empty lists.
func (s *Server) serviceLogs() []serviceLogBlock {
	s.mu.Lock()
	defer s.mu.Unlock()
	blocks := make([]serviceLogBlock, len(s.scenario.Nodes))
	for index, node := range s.scenario.Nodes {
		blocks[index].Name = cmp.Or(node.FQDN, node.Name)
		if !s.scenario.EmptyServiceLists {
			blocks[index].Services = s.scenario.ServiceLogs
		}
	}
	return blocks
}

func (s *Server) filesOf(services []string, window timeWindow) []File {
	s.mu.Lock()
	defer s.mu.Unlock()
	var files []File
	for _, file := range s.scenario.Files {
		if slices.Contains(services, file.Service) && window.contains(file.Modified) {
			files = append(files, file)
		}
	}
	return files
}

func (s *Server) serveFile(w http.ResponseWriter, body []byte) {
	names := elementTexts(body, "", "FileName")
	file, found := s.fileFor(names)
	if !found {
		// The fault names the file, as a client must be able to tell a missing file from other faults.
		fault := faultData{
			Code: faultCodeGeneral, Text: fmt.Sprintf(missingFileFormat, strings.Join(names, ",")), Detail: faultDetailAxis1,
		}
		s.writeFault(w, http.StatusInternalServerError, opGetOneFile, fault)
		return
	}
	s.writeAttachment(w, file)
}

func (s *Server) fileFor(paths []string) (File, bool) {
	if len(paths) == 0 {
		return File{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	index := s.fileIndex(paths[0])
	if index < 0 {
		return File{}, false
	}
	return s.scenario.Files[index], true
}
