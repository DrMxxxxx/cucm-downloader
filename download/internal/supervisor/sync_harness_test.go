package supervisor_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logcapture"
	"github.com/drmxxxxx/cucm-downloader/download/internal/retention"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
	"github.com/drmxxxxx/cucm-downloader/download/internal/supervisor"
)

// The tests of the download side run in a synctest bubble: time.Now, timers and tickers use a fake
// clock that moves only when every goroutine waits. They need no real sleeping, and a goroutine
// that Run leaves behind makes the bubble fail with a deadlock.

var epoch = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

const (
	clusterA = "c1"
	clusterB = "c2"
	serviceN = "Cisco CallManager"
)

func gzBytes(text string) []byte {
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	_, _ = writer.Write([]byte(text))
	_ = writer.Close()
	return buffer.Bytes()
}

// svFile is a file of a fake cluster.
type svFile struct {
	entry   cucm.RemoteFile
	content []byte
	blocked chan struct{}
}

// svRemote is the CUCM client of one cluster. It records calls with the fake time.
type svRemote struct {
	mu            sync.Mutex
	nodes         []cucm.Node
	files         map[string]*svFile
	nodeCalls     []time.Duration
	selectCalls   map[string]int
	selectTimes   map[string][]time.Duration
	serviceCalls  map[string][]time.Duration
	gets          int
	running       int
	nodesFault    func(call int) error // an error to return, or nil
	nodesPanic    bool
	serviceFault  func(node string) error
	servicePanic  func(node string) bool
	selectFault   func(node string) error
	selectPanic   func(node string) bool
	listNodesHold chan struct{}
}

func newSvRemote(nodes ...string) *svRemote {
	r := &svRemote{files: map[string]*svFile{}, selectCalls: map[string]int{}, selectTimes: map[string][]time.Duration{}, serviceCalls: map[string][]time.Duration{}}
	for _, name := range nodes {
		r.nodes = append(r.nodes, cucm.Node{Name: name, Usage: "Subscriber"})
	}
	return r
}

func (r *svRemote) addFile(name, text string) *svFile {
	content := gzBytes(text)
	file := &svFile{content: content, entry: cucm.RemoteFile{
		Name: name, AbsolutePath: "/trace/" + name, ModifiedDate: "d-" + name, Size: int64(len(content)),
	}}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.files["/trace/"+name] = file
	return file
}

func (r *svRemote) setNodes(names ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nodes = nil
	for _, name := range names {
		r.nodes = append(r.nodes, cucm.Node{Name: name, Usage: "Subscriber"})
	}
}

// errNoFallback is what a node other than the Publisher answers, so that these tests see the
// Publisher's calls only.
var errNoFallback = errors.New("this node does not answer")

func (r *svRemote) ListNodes(ctx context.Context, via string) ([]cucm.Node, error) {
	if via != "" {
		return nil, errNoFallback
	}
	r.mu.Lock()
	r.nodeCalls = append(r.nodeCalls, time.Since(epoch))
	call := len(r.nodeCalls)
	fault, panicking, hold := r.nodesFault, r.nodesPanic, r.listNodesHold
	nodes := slices.Clone(r.nodes)
	r.mu.Unlock()
	if hold != nil {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if panicking {
		panic("ListNodes exploded")
	}
	if fault != nil {
		if err := fault(call); err != nil {
			return nil, err
		}
	}
	return nodes, nil
}

// ListServiceStates answers current data without any service for every node.
func (r *svRemote) ListServiceStates(_ context.Context, _ string, nodes []cucm.Node) (cucm.ServiceStates, error) {
	states := cucm.ServiceStates{Hosts: make(map[string]cucm.HostServices, len(nodes))}
	for _, node := range nodes {
		states.Hosts[node.Name] = cucm.HostServices{Services: map[string]int{}}
	}
	return states, nil
}

func (r *svRemote) ListServiceLogs(_ context.Context, via string, nodes []cucm.Node) (cucm.ServiceLogs, error) {
	r.mu.Lock()
	r.serviceCalls[via] = append(r.serviceCalls[via], time.Since(epoch))
	fault, panicking := r.serviceFault, r.servicePanic
	r.mu.Unlock()
	if panicking != nil && panicking(via) {
		panic("ListServiceLogs exploded")
	}
	if fault != nil {
		if err := fault(via); err != nil {
			return cucm.ServiceLogs{}, err
		}
	}
	logs := cucm.ServiceLogs{Nodes: make(map[string][]string, len(nodes))}
	for _, node := range nodes {
		logs.Nodes[node.Name] = []string{serviceN}
	}
	return logs, nil
}

func (r *svRemote) SelectLogFiles(_ context.Context, node, _ string, _ *cucm.TimeWindow) ([]cucm.RemoteFile, error) {
	r.mu.Lock()
	r.selectCalls[node]++
	fault := r.selectFault
	r.selectTimes[node] = append(r.selectTimes[node], time.Since(epoch))
	panicking := r.selectPanic
	var out []cucm.RemoteFile
	for _, path := range slices.Sorted(mapKeys(r.files)) {
		out = append(out, r.files[path].entry)
	}
	r.mu.Unlock()
	if panicking != nil && panicking(node) {
		panic("SelectLogFiles exploded")
	}
	if fault != nil {
		if err := fault(node); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func mapKeys(files map[string]*svFile) func(yield func(string) bool) {
	return func(yield func(string) bool) {
		for key := range files {
			if !yield(key) {
				return
			}
		}
	}
}

type svStream struct {
	io.Reader
	once   sync.Once
	finish func()
}

func (s *svStream) Close() error { s.once.Do(s.finish); return nil }

func (r *svRemote) GetOneFile(ctx context.Context, _ string, path string) (io.ReadCloser, error) {
	r.mu.Lock()
	r.gets++
	r.running++
	file := r.files[path]
	r.mu.Unlock()
	finish := func() {
		r.mu.Lock()
		r.running--
		r.mu.Unlock()
	}
	if file == nil {
		finish()
		return nil, fmt.Errorf("%w: %s", cucm.ErrFileGone, path)
	}
	if file.blocked != nil {
		select {
		case <-file.blocked:
		case <-ctx.Done():
			finish()
			return nil, ctx.Err()
		}
	}
	return &svStream{Reader: bytes.NewReader(file.content), finish: finish}, nil
}

func (r *svRemote) getCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gets
}

func (r *svRemote) runningNow() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.running
}

func (r *svRemote) listNodeTimes() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.nodeCalls)
}

func (r *svRemote) selectCount(node string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.selectCalls[node]
}

func (r *svRemote) selectAt(node string) []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.selectTimes[node])
}

func (r *svRemote) serviceTimes(node string) []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.serviceCalls[node])
}

func (r *svRemote) setNodesFault(fault func(call int) error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nodesFault = fault
}

// blockingSweeper holds the first Sweep until release is closed.
type blockingSweeper struct {
	release chan struct{}
}

func (s *blockingSweeper) Sweep(ctx context.Context, _ time.Time) (retention.Result, error) {
	select {
	case <-s.release:
	case <-ctx.Done():
	}
	return retention.Result{}, nil
}

func (s *blockingSweeper) EvictOldest(context.Context, time.Time, uint64) (retention.Result, error) {
	return retention.Result{}, nil
}

// svRig is the real store and spool with fake clusters.
type svRig struct {
	t       *testing.T
	store   *state.Store
	spool   *spool.Spool
	data    string
	logs    *logcapture.Capture
	jsonOut *bytes.Buffer
	guard   *fakeGuard
	sweeper supervisor.Sweeper
	remotes map[string]*svRemote
	configs map[string]config.Cluster
	order   []string
	runs    []*running
}

func newSvRig(t *testing.T) *svRig {
	t.Helper()
	dir := t.TempDir()
	store, err := state.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(dir, "data")
	if err := os.Mkdir(data, 0o755); err != nil {
		t.Fatal(err)
	}
	files, err := spool.New(data)
	if err != nil {
		t.Fatal(err)
	}
	r := &svRig{
		t: t, store: store, spool: files, data: data, logs: logcapture.New(),
		guard: &fakeGuard{}, sweeper: &fakeSweeper{}, remotes: map[string]*svRemote{}, configs: map[string]config.Cluster{},
	}
	t.Cleanup(r.close)
	t.Cleanup(r.stopRuns) // runs first: the runs use the store
	return r
}

func (r *svRig) close() {
	if err := r.store.Close(); err != nil {
		r.t.Errorf("closing the store: %v", err)
	}
}

// addCluster registers a fake cluster with the given nodes.
func (r *svRig) addCluster(name string, mutate func(*config.Cluster), nodes ...string) *svRemote {
	conf := config.Cluster{
		Name: name, Enabled: true, Publisher: "p",
		BufferMaxAge: 30 * time.Minute, MaxLookback: 168 * time.Hour, ReconcileInterval: 15 * time.Minute,
		SDLDeadline: 10 * time.Minute,
		Limits:      config.ClusterLimits{MaxBulkPerNode: 2, MaxBulkPerCluster: 4},
		Services:    []config.Service{{Name: serviceN, ListInterval: time.Minute, Priority: 1}},
	}
	if mutate != nil {
		mutate(&conf)
	}
	remote := newSvRemote(nodes...)
	r.remotes[name] = remote
	r.configs[name] = conf
	r.order = append(r.order, name)
	return remote
}

func (r *svRig) deps() supervisor.Deps {
	syncDeps := &supervisor.SyncDeps{
		Store: r.store, Files: r.spool,
		MaxBulkTotal: 8, MaxContentBytes: 1 << 20,
	}
	for _, name := range r.order {
		syncDeps.Clusters = append(syncDeps.Clusters, supervisor.ClusterDeps{Config: r.configs[name], Remote: r.remotes[name]})
	}
	logger := r.logs.Logger()
	if r.jsonOut != nil {
		logger = slog.New(slog.NewJSONHandler(r.jsonOut, nil))
	}
	return supervisor.Deps{
		Store: r.store, Guard: r.guard, Sweeper: r.sweeper, PauseBelow: 100,
		Now: time.Now, Log: logger, Sync: syncDeps,
	}
}

// running is a started supervisor.Run.
type running struct {
	cancel  context.CancelFunc
	done    chan error
	stopped bool
}

func (r *svRig) run(mutate func(*supervisor.Deps)) *running {
	deps := r.deps()
	if mutate != nil {
		mutate(&deps)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	run := &running{cancel: cancel, done: make(chan error, 1)}
	r.runs = append(r.runs, run)
	go func() { run.done <- supervisor.Run(runCtx, deps) }()
	return run
}

func (run *running) stop(t *testing.T) {
	t.Helper()
	run.cancel()
	run.stopped = true
	if err := <-run.done; err != nil {
		t.Fatalf("Run = %v, want nil on cancellation", err)
	}
}

// stopRuns ends every run the test left going.
func (r *svRig) stopRuns() {
	for _, run := range r.runs {
		run.cancel()
		if !run.stopped {
			<-run.done
		}
	}
	r.runs = nil
}

func settle(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

func inBubble(t *testing.T, body func(t *testing.T, r *svRig)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		r := newSvRig(t)
		body(t, r)
	})
}

// rowStatus returns the status counts of a cluster.
func (r *svRig) clusterReport(name string) state.ClusterReport {
	r.t.Helper()
	report, err := r.store.Report(context.Background(), time.Now())
	if err != nil {
		r.t.Fatal(err)
	}
	for _, c := range report.Clusters {
		if c.Cluster == name {
			return c
		}
	}
	return state.ClusterReport{}
}

func decodeLines(t *testing.T, buffer *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(buffer.Bytes()), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var decoded map[string]any
		if err := json.Unmarshal(line, &decoded); err != nil {
			t.Fatalf("a log line is not JSON: %v: %s", err, line)
		}
		out = append(out, decoded)
	}
	return out
}
