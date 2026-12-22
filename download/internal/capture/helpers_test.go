package capture_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/capture"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// All data is synthetic. The window of the run tests is 2026-11-18 09:00:00 to 12:00:00 UTC, and the
// capture is made at 2026-11-19 10:15:00 UTC, which gives the id capture-20261119T101500Z-c1.
const (
	clusterName = "c1"
	serviceCM   = "Cisco CallManager"
	serviceCTI  = "Cisco CTIManager"
	captureID   = "capture-20261119T101500Z-c1"
	sdlRoot     = "/var/log/active/cm/trace/ccm/sdl/"
	bigLimit    = int64(1) << 30
	contentCap  = int64(1) << 20
)

var (
	captureTime = time.Date(2026, 11, 19, 10, 15, 0, 0, time.UTC)
	windowFrom  = time.Date(2026, 11, 18, 9, 0, 0, 0, time.UTC)
	windowTo    = time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	quiet       = slog.New(slog.NewTextHandler(io.Discard, nil))
)

func request() capture.Request {
	return capture.Request{Cluster: clusterName, From: windowFrom, To: windowTo}
}

// clock returns a time of 2026-11-18 from "HH:MM:SS.mmm".
func clock(text string) time.Time {
	parsed, err := time.Parse("2006-01-02 15:04:05.000", "2026-11-18 "+text)
	if err != nil {
		panic(err)
	}
	return parsed
}

// digits turns "09:59:00.000" into "095900000", the time part of a stamp.
func digits(text string) string {
	return strings.NewReplacer(":", "", ".", "").Replace(text)
}

// headed returns the content of an SDL file: a valid file head for 2026/11/18 at the given UTC
// time, then one record.
func headed(at, record string) []byte {
	return []byte("10000001.000 |" + at + " |FileHead |UTC:+00:00,Date: 2026/11/18, AppName: CCM\n" + record + "\n")
}

func gz(t testing.TB, content []byte) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	if _, err := writer.Write(content); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

// storedSDL returns the row of an SDL file that sits in the buffer and its content. The head of the
// content is at the UTC time at, so the stored name and the path in the capture are known by hand:
// logs/c1/n1/CiscoCallManager/2026-11-18/SDL001_100_<seq>~h20261118T<time>+0000.txt.
func storedSDL(id int64, seq, at string, seen time.Time) (state.FileRecord, []byte) {
	content := headed(at, "record "+seq)
	name := "SDL001_100_" + seq + ".txt.gz"
	return state.FileRecord{
		ID: id, Service: serviceCM, Name: name, Status: state.StatusStored,
		RelPath:    "logs/c1/n1/CiscoCallManager/2026-11-18/SDL001_100_" + seq + "~h20261118T" + digits(at) + "+0000.txt",
		StoredSize: int64(len(content)), FirstSeenAt: seen,
		Key: state.FileKey{
			Cluster: clusterName, Node: "n1", RemotePath: sdlRoot + name,
			RemoteModified: "mod-" + seq, RemoteSize: 99,
		},
	}, content
}

// fetchedSDL returns the row of an SDL file that the Agent has deleted, and the compressed bytes
// CUCM would send for it. The row has no stored file any more.
func fetchedSDL(t testing.TB, id int64, seq string, content []byte, seen time.Time) (state.FileRecord, []byte) {
	t.Helper()
	packed := gz(t, content)
	name := "SDL001_100_" + seq + ".txt.gz"
	return state.FileRecord{
		ID: id, Service: serviceCM, Name: name, Status: state.StatusIngested, FirstSeenAt: seen,
		Key: state.FileKey{
			Cluster: clusterName, Node: "n1", RemotePath: sdlRoot + name,
			RemoteModified: "mod-" + seq, RemoteSize: int64(len(packed)),
		},
	}, packed
}

// fakeStore returns the rows whose first-seen time lies in the requested range, as the real store
// does, and remembers the request.
type fakeStore struct {
	rows []state.FileRecord
	err  error

	calls    int
	cluster  string
	node     string
	services []string
	from, to time.Time
}

func (s *fakeStore) FilesFirstSeen(_ context.Context, cluster, node string, services []string, from, to time.Time) ([]state.FileRecord, error) {
	s.calls++
	s.cluster, s.node, s.services, s.from, s.to = cluster, node, slices.Clone(services), from, to
	if s.err != nil {
		return nil, s.err
	}
	var out []state.FileRecord
	for _, row := range s.rows {
		inRange := !row.FirstSeenAt.Before(from) && !row.FirstSeenAt.After(to)
		if inRange && (node == "" || row.Key.Node == node) && slices.Contains(services, row.Service) {
			out = append(out, row)
		}
	}
	return out, nil
}

// body is a source that records whether it was closed.
type body struct {
	io.Reader
	closes *int
}

func (b body) Close() error {
	*b.closes++
	return nil
}

// fakeBuffer is the buffer. A path that is not in files is missing.
type fakeBuffer struct {
	mu      sync.Mutex
	files   map[string][]byte
	openErr map[string]error
	readers map[string]func() io.Reader
	onOpen  func(rel string)
	opened  []string
	closed  int
}

func newBuffer() *fakeBuffer {
	return &fakeBuffer{files: map[string][]byte{}, openErr: map[string]error{}, readers: map[string]func() io.Reader{}}
}

func (b *fakeBuffer) Open(rel string) (io.ReadCloser, error) {
	b.mu.Lock()
	b.opened = append(b.opened, rel)
	hook := b.onOpen
	b.mu.Unlock()
	if hook != nil {
		hook(rel)
	}
	if err, ok := b.openErr[rel]; ok {
		return nil, err
	}
	if reader, ok := b.readers[rel]; ok {
		return body{Reader: reader(), closes: &b.closed}, nil
	}
	data, ok := b.files[rel]
	if !ok {
		return nil, fmt.Errorf("spool: open %s: %w", rel, fs.ErrNotExist)
	}
	return body{Reader: bytes.NewReader(data), closes: &b.closed}, nil
}

func (b *fakeBuffer) openedPaths() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.opened)
}

// fakeRemote is CUCM. Keys are "node|service" for listings and "node|path" for files.
type fakeRemote struct {
	mu         sync.Mutex
	listings   map[string][]cucm.RemoteFile
	listErr    map[string]error
	content    map[string][]byte
	getErr     map[string]error
	beforeList func(ctx context.Context, node, service string) error
	beforeGet  func(ctx context.Context, node, path string) error

	nodeCalls []string
	lists     []listCall
	gets      []string
	closed    int
}

type listCall struct {
	node, service string
	window        *cucm.TimeWindow
}

func newRemote() *fakeRemote {
	return &fakeRemote{
		listings: map[string][]cucm.RemoteFile{}, listErr: map[string]error{},
		content: map[string][]byte{}, getErr: map[string]error{},
	}
}

// offer makes CUCM list and serve the file of a row with the given compressed bytes.
func (r *fakeRemote) offer(row state.FileRecord, packed []byte) {
	listKey := row.Key.Node + "|" + row.Service
	r.listings[listKey] = append(r.listings[listKey], cucm.RemoteFile{
		Name: row.Name, AbsolutePath: row.Key.RemotePath, ModifiedDate: row.Key.RemoteModified, Size: row.Key.RemoteSize,
	})
	r.content[row.Key.Node+"|"+row.Key.RemotePath] = packed
}

func (r *fakeRemote) ListNodes(_ context.Context, via string) ([]cucm.Node, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nodeCalls = append(r.nodeCalls, via)
	return nil, nil
}

func (r *fakeRemote) SelectLogFiles(ctx context.Context, node, service string, window *cucm.TimeWindow) ([]cucm.RemoteFile, error) {
	r.mu.Lock()
	r.lists = append(r.lists, listCall{node: node, service: service, window: window})
	hook := r.beforeList
	r.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, node, service); err != nil {
			return nil, err
		}
	}
	if err, ok := r.listErr[node+"|"+service]; ok {
		return nil, err
	}
	return slices.Clone(r.listings[node+"|"+service]), nil
}

func (r *fakeRemote) GetOneFile(ctx context.Context, node, absolutePath string) (io.ReadCloser, error) {
	r.mu.Lock()
	r.gets = append(r.gets, node+"|"+absolutePath)
	hook := r.beforeGet
	r.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, node, absolutePath); err != nil {
			return nil, err
		}
	}
	if err, ok := r.getErr[node+"|"+absolutePath]; ok {
		return nil, err
	}
	data, ok := r.content[node+"|"+absolutePath]
	if !ok {
		return nil, fmt.Errorf("%w: %s", cucm.ErrFileGone, absolutePath)
	}
	return body{Reader: bytes.NewReader(data), closes: &r.closed}, nil
}

func (r *fakeRemote) getCalls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.gets)
}

// rig is one capture run with fakes and a fresh archive folder.
type rig struct {
	store   *fakeStore
	remote  *fakeRemote
	buffer  *fakeBuffer
	deps    capture.Deps
	archive string
}

func newRig(t *testing.T, rows ...state.FileRecord) *rig {
	t.Helper()
	r := &rig{store: &fakeStore{rows: rows}, remote: newRemote(), buffer: newBuffer()}
	r.archive = filepath.Join(t.TempDir(), "archive")
	r.deps = capture.Deps{
		Store: r.store, Remote: r.remote, Buffer: r.buffer, ArchiveDir: r.archive,
		MaxBytes: bigLimit, MaxContentBytes: contentCap,
		Now: func() time.Time { return captureTime }, Log: quiet,
	}
	return r
}

// stock puts the content of a stored row into the fake buffer.
func (r *rig) stock(row state.FileRecord, content []byte) {
	r.buffer.files[row.RelPath] = content
}

// entries lists the names in a folder, sorted.
func entries(t testing.TB, dir string) []string {
	t.Helper()
	list, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir %s: %v", dir, err)
	}
	var names []string
	for _, entry := range list {
		names = append(names, entry.Name())
	}
	slices.Sort(names)
	return names
}

// tree lists the files below dir as slash paths, sorted, and their content.
func tree(t testing.TB, dir string) (paths []string, contents map[string]string) {
	t.Helper()
	contents = map[string]string{}
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		relative, relErr := filepath.Rel(dir, path)
		if relErr != nil {
			return relErr
		}
		data, readErr := os.ReadFile(path)
		contents[filepath.ToSlash(relative)] = string(data)
		paths = append(paths, filepath.ToSlash(relative))
		return readErr
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	slices.Sort(paths)
	return paths, contents
}

// manifestOf reads capture.json of a finished capture.
type manifestFile struct {
	ID      string            `json:"id"`
	Cluster string            `json:"cluster"`
	Node    string            `json:"node"`
	From    string            `json:"from"`
	To      string            `json:"to"`
	Created string            `json:"created"`
	Copied  int               `json:"copied"`
	Fetched int               `json:"fetched"`
	Bytes   int64             `json:"bytes"`
	Missing []capture.Missing `json:"missing"`
}

func readManifest(t testing.TB, dir string) (manifestFile, string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "capture.json"))
	if err != nil {
		t.Fatalf("capture.json: %v", err)
	}
	var m manifestFile
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("capture.json is not JSON: %v", err)
	}
	return m, string(data)
}

// onlyLock is what an archive holds after a run that created no capture.
var onlyLock = []string{".lock"}
