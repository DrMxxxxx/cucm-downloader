package logsync_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logcapture"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"

	_ "modernc.org/sqlite" // the read-only connection of row()
)

// All Syncer tests run inside a synctest bubble. Inside it time.Now, time.Sleep, timers and tickers
// use a fake clock that moves only when every goroutine of the test waits, so the tests need no
// real sleeping, and a goroutine that is left behind makes the bubble fail with a deadlock.

var ctx = context.Background()

const (
	cluster1 = "c1"
	svcCM    = "Cisco CallManager"
	svcTC    = "Cisco Tomcat"
)

// gz returns the gzip bytes of a text.
func gz(content string) []byte {
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	_, _ = writer.Write([]byte(content))
	_ = writer.Close()
	return buffer.Bytes()
}

// gate is the logsync.Gate of a test.
type gate struct{ open atomic.Bool }

func (g *gate) DownloadsAllowed() bool { return g.open.Load() }

// remoteFile is a file of the fake node: the listed entry and the content a download delivers.
type remoteFile struct {
	entry    cucm.RemoteFile
	service  string
	content  []byte
	text     string // the decoded text of a file made by add, which is what the buffer stores
	onlyFull bool   // listed only without a time window, to test the reconcile
	blocked  chan struct{}
	failRead error  // the stream breaks with this error after half the content
	getErr   error  // GetOneFile fails with this error
	panicOn  string // the node on which GetOneFile panics
}

type getCall struct {
	Node, Path string
	At         time.Time
}

type listCall struct {
	Node, Service string
	Window        *cucm.TimeWindow
	At            time.Time
}

// fakeRemote is the CUCM client of the Syncer tests. It records every call, the number of downloads
// running at once, and lets a test block, fail or crash single files.
type fakeRemote struct {
	mu          sync.Mutex
	files       map[string]*remoteFile // by absolute path
	order       []string
	gets        []getCall
	lists       []listCall
	serviceCall int // calls of SelectLogFiles, the request the auth guard lets through first
	listErr     func(call int) error
	serviceErr  error
	servicePan  bool
	running     int
	maxRunning  int
	perNode     map[string]int
	maxPerNode  map[string]int
	hold        chan struct{} // SelectLogFiles waits for it when set
	listBlock   chan struct{} // SelectLogFiles waits for the context to end when set
	inFlight    int
	maxInFlight int
}

func newRemote() *fakeRemote {
	return &fakeRemote{files: map[string]*remoteFile{}, perNode: map[string]int{}, maxPerNode: map[string]int{}}
}

// add puts a closed file on the node. The listed size is the size of the gzip bytes.
func (f *fakeRemote) add(service, name, path, modified, text string) *remoteFile {
	return f.addFile(service, name, path, modified, gz(text), text)
}

func (f *fakeRemote) addBytes(service, name, path, modified string, content []byte) *remoteFile {
	return f.addFile(service, name, path, modified, content, "")
}

func (f *fakeRemote) addFile(service, name, path, modified string, content []byte, text string) *remoteFile {
	f.mu.Lock()
	defer f.mu.Unlock()
	file := &remoteFile{
		service: service, content: content, text: text,
		entry: cucm.RemoteFile{Name: name, AbsolutePath: path, ModifiedDate: modified, Size: int64(len(content))},
	}
	if _, known := f.files[path]; !known {
		f.order = append(f.order, path)
	}
	f.files[path] = file
	return file
}

func (f *fakeRemote) remove(path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.files, path)
	f.order = slices.DeleteFunc(f.order, func(p string) bool { return p == path })
}

func (f *fakeRemote) SelectLogFiles(ctx context.Context, node, service string, w *cucm.TimeWindow) ([]cucm.RemoteFile, error) {
	f.mu.Lock()
	f.serviceCall++
	f.inFlight++
	f.maxInFlight = max(f.maxInFlight, f.inFlight)
	block, hold, fault, panicking := f.listBlock, f.hold, f.serviceErr, f.servicePan
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.inFlight--
		f.mu.Unlock()
	}()
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if panicking {
		panic("remote exploded in SelectLogFiles")
	}
	if fault != nil {
		return nil, fault
	}
	if block != nil {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var window *cucm.TimeWindow
	if w != nil {
		copied := *w
		window = &copied
	}
	f.lists = append(f.lists, listCall{Node: node, Service: service, Window: window, At: time.Now()})
	if f.listErr != nil {
		if err := f.listErr(len(f.lists)); err != nil {
			return nil, err
		}
	}
	var out []cucm.RemoteFile
	for _, path := range f.order {
		file := f.files[path]
		if file.service == service && (w == nil || !file.onlyFull) {
			out = append(out, file.entry)
		}
	}
	return out, nil
}

// bodyStream is the body of a download. Close ends the "running" count.
type bodyStream struct {
	io.Reader
	once  sync.Once
	close func()
}

func (s *bodyStream) Close() error {
	s.once.Do(s.close)
	return nil
}

// brokenReader delivers n bytes and then fails.
type brokenReader struct {
	data []byte
	err  error
}

func (b *brokenReader) Read(p []byte) (int, error) {
	if len(b.data) == 0 {
		return 0, b.err
	}
	n := copy(p, b.data)
	b.data = b.data[n:]
	return n, nil
}

func (f *fakeRemote) GetOneFile(ctx context.Context, node, path string) (io.ReadCloser, error) {
	f.mu.Lock()
	f.gets = append(f.gets, getCall{Node: node, Path: path, At: time.Now()})
	var file *remoteFile
	if original := f.files[path]; original != nil {
		snapshot := *original
		file = &snapshot
	}
	f.running++
	f.perNode[node]++
	f.maxRunning = max(f.maxRunning, f.running)
	f.maxPerNode[node] = max(f.maxPerNode[node], f.perNode[node])
	f.mu.Unlock()
	finish := func() {
		f.mu.Lock()
		f.running--
		f.perNode[node]--
		f.mu.Unlock()
	}
	handedOut := false
	defer func() {
		if !handedOut {
			finish()
		}
	}()
	if file == nil {
		return nil, fmt.Errorf("%w: %s", cucm.ErrFileGone, path)
	}
	if file.panicOn == node {
		panic("remote exploded in GetOneFile")
	}
	if file.blocked != nil {
		select {
		case <-file.blocked:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if file.getErr != nil {
		return nil, file.getErr
	}
	var reader io.Reader = bytes.NewReader(file.content)
	if file.failRead != nil {
		reader = &brokenReader{data: file.content[:len(file.content)/2], err: file.failRead}
	}
	handedOut = true
	return &bodyStream{Reader: reader, close: finish}, nil
}

func (f *fakeRemote) getCalls(path string) []getCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []getCall
	for _, call := range f.gets {
		if call.Path == path {
			out = append(out, call)
		}
	}
	return out
}

func (f *fakeRemote) totalGets() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.gets)
}

func (f *fakeRemote) maxConcurrent() (total int, node map[string]int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxRunning, maps(f.maxPerNode)
}

func maps(in map[string]int) map[string]int {
	out := make(map[string]int, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func (f *fakeRemote) listCalls() []listCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.lists)
}

func (f *fakeRemote) allGetCalls() []getCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.gets)
}

// rig is the real state store and spool, a fake node, and the dependencies of a Syncer.
type rig struct {
	t      *testing.T
	store  *state.Store
	dbPath string
	data   string
	spool  *spool.Spool
	remote *fakeRemote
	logs   *logcapture.Capture
	gate   *gate
	total  *logsync.Semaphore
	conf   config.Cluster

	coarseStarts int       // the workers that startCoarse started
	coarseStart  time.Time // the fake instant of the first one
}

// newRig must run inside a bubble.
func newRig(t *testing.T, mutate func(*config.Cluster)) *rig {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "state.db")
	store, err := state.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{cluster1, "c2"} {
		nodes := []state.NodeInfo{{Name: "n1", Usage: "Publisher"}, {Name: "n2", Usage: "Subscriber"}, {Name: "n3", Usage: "Subscriber"}}
		if err := store.ReplaceNodes(ctx, name, nodes, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	data := filepath.Join(dir, "data")
	if err := os.Mkdir(data, 0o755); err != nil {
		t.Fatal(err)
	}
	files, err := spool.New(data)
	if err != nil {
		t.Fatal(err)
	}
	conf := config.Cluster{
		Name: cluster1, Enabled: true, Publisher: "p",
		BufferMaxAge: 30 * time.Minute, MaxLookback: 168 * time.Hour, ReconcileInterval: 15 * time.Minute,
		SDLDeadline: 10 * time.Minute,
		Limits:      config.ClusterLimits{MaxBulkPerNode: 2, MaxBulkPerCluster: 4},
		Services: []config.Service{
			{Name: svcCM, ListInterval: 60 * time.Second, Priority: 1, Exclude: []string{"*.gzo"}, LiveInclude: []string{"calllogs_*"}},
		},
	}
	if mutate != nil {
		mutate(&conf)
	}
	r := &rig{t: t, store: store, dbPath: dbPath, data: data, spool: files, remote: newRemote(),
		logs: logcapture.New(), gate: &gate{}, total: logsync.NewSemaphore(32), conf: conf}
	r.gate.open.Store(true)
	return r
}

func (r *rig) close() {
	if err := r.store.Close(); err != nil {
		r.t.Errorf("closing the store: %v", err)
	}
}

func (r *rig) deps() logsync.Deps {
	return logsync.Deps{
		Remote: r.remote, Store: r.store, Files: r.spool, Gate: r.gate,
		TotalSlots: r.total, Now: time.Now, Log: r.logs.Logger(),
	}
}

const maxContent = 1 << 20

func (r *rig) syncer(mutate func(*logsync.Deps)) *logsync.Syncer {
	deps := r.deps()
	if mutate != nil {
		mutate(&deps)
	}
	return logsync.NewSyncer(r.conf, maxContent, deps)
}

// worker is a running RunNode.
type worker struct {
	cancel  context.CancelFunc
	done    chan error
	stopped bool
}

// live are the workers of the running test. inBubble stops those that a failed test left behind.
var live []*worker

// wait returns the result of a worker that ends by itself.
func (w *worker) wait() error {
	w.stopped = true
	return <-w.done
}

func (w *worker) stop(t *testing.T) error {
	t.Helper()
	w.cancel()
	w.stopped = true
	return <-w.done
}

func start(syncer *logsync.Syncer, node string) *worker {
	workerCtx, cancel := context.WithCancel(ctx)
	w := &worker{cancel: cancel, done: make(chan error, 1)}
	live = append(live, w)
	go func() { w.done <- syncer.RunNode(workerCtx, cucm.Node{Name: node, Usage: "Subscriber"}) }()
	return w
}

// coarsePoll is the poll interval of a worker that startCoarse starts. A test that does not depend
// on the one-second production default uses it, so that an idle worker does not spin through
// thousands of empty rounds under the race detector.
const coarsePoll = 5 * time.Second

// startCoarse is start for a syncer whose workers poll every coarsePoll. mutate may change the
// dependencies, but not the poll interval. The worker acts only on the grid start + k*coarsePoll,
// so a test is eligible only if every remote call of the node lies on that grid. A t.Cleanup
// enforces it: exactly one coarse worker was started (a restart or a second node moves the grid),
// and every listing and download the fake remote recorded lies a multiple of coarsePoll after the
// start (a delayed answer or an earlier worker with another poll would not). A test that fails the
// guard keeps the one-second start.
func (r *rig) startCoarse(node string, mutate func(*logsync.Deps)) *worker {
	r.t.Helper()
	r.coarseStarts++
	if r.coarseStarts == 1 {
		r.coarseStart = time.Now()
		r.t.Cleanup(r.checkCoarseGrid)
	}
	return start(r.syncer(func(deps *logsync.Deps) {
		if mutate != nil {
			mutate(deps)
		}
		deps.PollInterval = coarsePoll
	}), node)
}

// checkCoarseGrid is the guard of startCoarse.
func (r *rig) checkCoarseGrid() {
	r.t.Helper()
	if r.coarseStarts != 1 {
		r.t.Errorf("coarse grid: %d coarse workers started, want exactly 1", r.coarseStarts)
	}
	// One report per kind: the first off-grid call and the number of the others.
	offGrid := func(kind string, calls int, at func(int) (string, time.Time)) {
		first, others := "", 0
		for index := 0; index < calls; index++ {
			target, when := at(index)
			offset := when.Sub(r.coarseStart)
			if offset%coarsePoll == 0 {
				continue
			}
			if first == "" {
				first = fmt.Sprintf("%s of %s at %s after the start", kind, target, offset)
			} else {
				others++
			}
		}
		if first != "" {
			r.t.Errorf("coarse grid: %s is not a multiple of %s (and %d more off-grid calls)", first, coarsePoll, others)
		}
	}
	lists := r.remote.listCalls()
	offGrid("listing", len(lists), func(i int) (string, time.Time) {
		return lists[i].Node + " " + lists[i].Service, lists[i].At
	})
	gets := r.remote.allGetCalls()
	offGrid("download", len(gets), func(i int) (string, time.Time) {
		return gets[i].Node + " " + gets[i].Path, gets[i].At
	})
}

// settle lets the fake clock run for d and waits until every goroutine is idle.
func settle(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

// row is what the database holds of one file version.
type row struct {
	Status     string
	Attempts   int
	LostReason string
	RelPath    string
	Count      int
}

func (r *rig) rows(path string) []row {
	r.t.Helper()
	target := url.URL{Scheme: "file", Path: r.dbPath, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", target.String())
	if err != nil {
		r.t.Fatal(err)
	}
	defer db.Close()
	cursor, err := db.Query(`SELECT status, attempts, COALESCE(lost_reason, ''), COALESCE(rel_path, '')
		FROM files WHERE remote_path = ? ORDER BY id`, path)
	if err != nil {
		r.t.Fatal(err)
	}
	defer cursor.Close()
	var out []row
	for cursor.Next() {
		var item row
		if err := cursor.Scan(&item.Status, &item.Attempts, &item.LostReason, &item.RelPath); err != nil {
			r.t.Fatal(err)
		}
		out = append(out, item)
	}
	return out
}

// only returns the single row of a path or fails.
func (r *rig) only(path string) row {
	r.t.Helper()
	rows := r.rows(path)
	if len(rows) != 1 {
		r.t.Fatalf("%s has %d rows, want 1: %+v", path, len(rows), rows)
	}
	return rows[0]
}

func (r *rig) countStatus(status string) int {
	r.t.Helper()
	for _, c := range r.report().Clusters {
		if c.Cluster == cluster1 {
			switch status {
			case "pending":
				return int(c.Pending)
			case "failed":
				return int(c.Failed)
			case "stored":
				return int(c.Stored)
			case "lost":
				return int(c.Lost)
			}
		}
	}
	return 0
}

func (r *rig) report() state.Report {
	r.t.Helper()
	report, err := r.store.Report(ctx, time.Now())
	if err != nil {
		r.t.Fatal(err)
	}
	return report
}

// filesOnDisk lists the regular files below logs/ and .tmp/.
func (r *rig) filesOnDisk() []string {
	r.t.Helper()
	var found []string
	for _, area := range []string{"logs", ".tmp"} {
		_ = filepath.WalkDir(filepath.Join(r.data, area), func(path string, entry os.DirEntry, err error) error {
			if err == nil && entry.Type().IsRegular() {
				relative, _ := filepath.Rel(r.data, path)
				found = append(found, filepath.ToSlash(relative))
			}
			return nil
		})
	}
	slices.Sort(found)
	return found
}

// inBubble runs one test in its own fake-time bubble with a fresh rig.
func inBubble(t *testing.T, mutate func(*config.Cluster), body func(t *testing.T, r *rig)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, mutate)
		defer r.close()
		defer stopLeftovers()
		body(t, r)
	})
}

func sdlName(number int) string { return fmt.Sprintf("SDL001_100_%06d.txt.gz", number) }
func sdlPath(number int) string { return "/trace/sdl/" + sdlName(number) }

// addSDL adds SDL file number n with a distinct modified text.
func (r *rig) addSDL(number int) *remoteFile {
	return r.remote.add(svcCM, sdlName(number), sdlPath(number), fmt.Sprintf("d%d", number), fmt.Sprintf("content %d\n", number))
}

// update changes a file of the node while no download reads it.
func (f *fakeRemote) update(path string, change func(*remoteFile)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f.files[path])
}

func (f *fakeRemote) runningNow() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.running
}

func (f *fakeRemote) serviceCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.serviceCall
}

func (f *fakeRemote) setHold(hold chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hold = hold
}

func (f *fakeRemote) setServiceFault(err error, panicking bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.serviceErr, f.servicePan = err, panicking
}

func (f *fakeRemote) maxServiceInFlight() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxInFlight
}

func (r *rig) syncerMax(maxContentBytes int64, mutate func(*logsync.Deps)) *logsync.Syncer {
	deps := r.deps()
	if mutate != nil {
		mutate(&deps)
	}
	return logsync.NewSyncer(r.conf, maxContentBytes, deps)
}

// startRecovering is start for a worker that may panic. The panic text becomes the error.
func startRecovering(syncer *logsync.Syncer, node string) *worker {
	workerCtx, cancel := context.WithCancel(ctx)
	w := &worker{cancel: cancel, done: make(chan error, 1)}
	live = append(live, w)
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				w.done <- fmt.Errorf("panic: %v", recovered)
			}
		}()
		w.done <- syncer.RunNode(workerCtx, cucm.Node{Name: node, Usage: "Subscriber"})
	}()
	return w
}

// stopLeftovers cancels and waits for the workers that a test did not stop, so that a failing test
// reports its own failure instead of a deadlock of the bubble.
func stopLeftovers() {
	for _, w := range live {
		w.cancel()
		if !w.stopped {
			<-w.done
		}
	}
	live = nil
}

func (f *fakeRemote) setListBlock(block chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listBlock = block
}
