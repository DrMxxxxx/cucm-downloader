package main

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
	"github.com/drmxxxxx/cucm-downloader/download/internal/diskguard"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
	"github.com/drmxxxxx/cucm-downloader/download/internal/supervisor"
)

// The end-to-end test runs the real service, wired as runService wires it, against two fake CUCM
// nodes (a Publisher and a Subscriber) over TLS on loopback. Only the clock of the service is
// replaced: its readings decide which listing window is asked for and which day folder a file is
// stored in. The service itself polls in real time, so the test waits with a bounded poll.

const (
	e2eCluster    = "c1"
	e2ePublisher  = "cucm1"
	e2eSubscriber = "cucm2"
	// The Subscriber needs its own address on the SOAP port of the cluster, because node_overrides
	// holds a host only. 127.0.0.2 is a loopback address on Linux.
	e2ePublisherHost  = "127.0.0.1"
	e2eSubscriberHost = "127.0.0.2"

	e2eCallManager = "Cisco CallManager"
	e2eTomcat      = "Cisco Tomcat"
	e2eSDLRoot     = "/var/log/active/cm/trace/ccm/sdl/"
	e2eTomcatRoot  = "/var/log/active/tomcat/logs/"

	e2ePollEvery = 10 * time.Millisecond
	e2eDeadline  = 30 * time.Second
	e2eLogTail   = 3000

	e2eStoreDay = "2026-11-06"
	e2eFileMode = 0o640

	// The smallest disk thresholds the configuration allows, in GB. A machine with less than 1 GB
	// free in its temporary directory pauses the downloads, and the poll then reports the timeout.
	e2eWarnBelowGB  = 2
	e2ePauseBelowGB = 1
)

// e2eStart is the clock reading of the first run: 2026-11-06 12:00:00 GMT.
var e2eStart = time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)

// e2eClock is the clock of the service. It is safe for concurrent use, because the workers read it.
type e2eClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *e2eClock) read() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *e2eClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

// e2eLog is a log buffer that the service and the test may use at the same time.
type e2eLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *e2eLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *e2eLog) tail() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	text := l.buf.String()
	if len(text) > e2eLogTail {
		text = "..." + text[len(text)-e2eLogTail:]
	}
	return text
}

// e2eWait polls cond every 10 ms. After 30 s it fails the test and names what is missing and the
// end of the service log. A sleep would only guess the time the service needs.
func e2eWait(t *testing.T, logs *e2eLog, what string, cond func() bool) {
	t.Helper()
	deadline := time.NewTimer(e2eDeadline)
	defer deadline.Stop()
	ticker := time.NewTicker(e2ePollEvery)
	defer ticker.Stop()
	for !cond() {
		select {
		case <-deadline.C:
			t.Fatalf("after %s still missing: %s\nend of the service log:\n%s", e2eDeadline, what, logs.tail())
		case <-ticker.C:
		}
	}
}

// e2eFile is a file on a fake node and what the buffer must hold for it.
type e2eFile struct {
	node      string
	service   string
	listed    string // the name CUCM lists, for example SDL001_100_000001.txt.gz
	root      string
	modified  time.Time
	content   string // what the buffer holds: the decompressed content for a .gz file
	storedRel string // the path below the data dir, from docs/design/buffer-contract.md section 1
}

func (f e2eFile) absolutePath() string { return f.root + f.listed }

// remote returns the file as the fake serves it. A name that ends in .gz is served gzipped.
func (f e2eFile) remote(t *testing.T) cucmfake.File {
	t.Helper()
	body := []byte(f.content)
	if strings.HasSuffix(f.listed, ".gz") {
		body = gzipText(t, f.content)
	}
	return cucmfake.File{
		Service: f.service, Name: f.listed, AbsolutePath: f.absolutePath(),
		ModifiedDate: f.modified.Format("Mon Jan 02 15:04:05 MST 2006"), Modified: f.modified, Content: body,
	}
}

// e2eStored returns the file as the contract names it: logs/<cluster>/<node>/<service>/<day>/<name>.
// The service folder is the service name without its spaces, and the name is the listed name
// without its final .gz. The files hold no file head, so they get no stamp.
func e2eStored(node, service, listed, content string) e2eFile {
	root := e2eSDLRoot
	if service == e2eTomcat {
		root = e2eTomcatRoot
	}
	name := strings.TrimSuffix(listed, ".gz")
	folder := strings.ReplaceAll(service, " ", "")
	return e2eFile{
		node: node, service: service, listed: listed, root: root, content: content,
		storedRel: strings.Join([]string{"logs", e2eCluster, node, folder, e2eStoreDay, name}, "/"),
	}
}

// e2eWorld holds the two fake nodes, the directories and the clock of one test.
type e2eWorld struct {
	t          *testing.T
	dir        string
	configPath string
	dataDir    string
	clock      *e2eClock
	logs       *e2eLog
	fakes      map[string]*cucmfake.Server // by node name
}

// newE2EWorld starts both fake nodes and writes the configuration. extraKeys
// is added to the cluster section of the YAML.
func newE2EWorld(t *testing.T, extraKeys string) *e2eWorld {
	t.Helper()
	w := &e2eWorld{t: t, dir: t.TempDir(), clock: &e2eClock{now: e2eStart}, logs: &e2eLog{}, fakes: map[string]*cucmfake.Server{}}
	w.dataDir = filepath.Join(w.dir, "data")
	stateDir := filepath.Join(w.dir, "state")
	for _, dir := range []string{w.dataDir, stateDir} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	publisher := cucmfake.New(t, w.scenario())
	port := publisher.Port()
	w.fakes[e2ePublisher] = publisher
	w.fakes[e2eSubscriber] = cucmfake.NewAt(t, w.scenario(), e2eSubscriberHost+":"+strconv.Itoa(port))
	w.configPath = w.writeConfig(stateDir, port, extraKeys)
	return w
}

// scenario is what both nodes answer for the cluster: the node list and the started services. The
// files are added per node by addFiles, so that a node serves only its own.
func (w *e2eWorld) scenario() cucmfake.Scenario {
	s := cucmfake.Scenario{
		Username: "axl-user", Password: loginPassword,
		Nodes: []cucmfake.Node{
			{Name: e2ePublisher, Usage: "Publisher", FQDN: e2ePublisherHost},
			{Name: e2eSubscriber, Usage: "Subscriber"},
		},
		ServiceLogs: []string{e2eCallManager, e2eTomcat},
	}
	for _, node := range []string{e2ePublisher, e2eSubscriber} {
		s.Hosts = append(s.Hosts, cucmfake.Host{Name: node,
			Services: []cucmfake.Service{{Name: e2eCallManager, Status: 0}, {Name: e2eTomcat, Status: 0}}})
	}
	return s
}

func (w *e2eWorld) writeConfig(stateDir string, port int, extraKeys string) string {
	w.t.Helper()
	write := func(name, content string) string {
		path := filepath.Join(w.dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			w.t.Fatal(err)
		}
		return path
	}
	var yaml strings.Builder
	fmt.Fprintf(&yaml, "data_dir: %s\nstate_dir: %s\n", w.dataDir, stateDir)
	fmt.Fprintf(&yaml, "disk:\n  warn_below_free_gb: %d\n  pause_below_free_gb: %d\n", e2eWarnBelowGB, e2ePauseBelowGB)
	fmt.Fprintf(&yaml, "clusters:\n  - name: %s\n    enabled: true\n    publisher: %s\n    soap_port: %d\n", e2eCluster, e2ePublisherHost, port)
	fmt.Fprintf(&yaml, "    insecure_skip_verify: true\n    username_file: %s\n    password_file: %s\n",
		write("user", "axl-user\n"), write("password", loginPassword+"\n"))
	fmt.Fprintf(&yaml, "    node_overrides:\n      %s: %s\n      %s: %s\n", e2ePublisher, e2ePublisherHost, e2eSubscriber, e2eSubscriberHost)
	yaml.WriteString("    buffer_max_age: 48h\n")
	yaml.WriteString(extraKeys)
	fmt.Fprintf(&yaml, "    services:\n      - name: %s\n        list_interval: 60s\n        priority: 1\n", e2eCallManager)
	fmt.Fprintf(&yaml, "      - name: %s\n        list_interval: 60s\n        priority: 2\n", e2eTomcat)
	return write("config.yaml", yaml.String())
}

// addFiles puts files on their nodes.
func (w *e2eWorld) addFiles(files ...e2eFile) {
	w.t.Helper()
	for _, f := range files {
		w.fakes[f.node].ReplaceFile(f.remote(w.t))
	}
}

// e2eRun is one run of the service on the data and state directories of a world.
type e2eRun struct {
	w      *e2eWorld
	store  *state.Store
	cancel context.CancelFunc
	done   chan error
	// stopped is set when Run has returned, closed when the store is closed.
	stopped bool
	closed  bool
}

// startRun builds the service as runService does, with the clock of the world, and runs it.
func (w *e2eWorld) startRun(at time.Time) *e2eRun {
	w.t.Helper()
	w.clock.set(at)
	cfg, err := config.Load(w.configPath)
	if err != nil {
		w.t.Fatal(err)
	}
	files, err := spool.New(cfg.DataDir)
	if err != nil {
		w.t.Fatal(err)
	}
	if err := files.CleanTemp(); err != nil {
		w.t.Fatal(err)
	}
	store, err := state.Open(databasePath(cfg))
	if err != nil {
		w.t.Fatal(err)
	}
	log := slog.New(slog.NewJSONHandler(w.logs, nil))
	guard := diskguard.New(files.FreeBytes, diskThresholds(cfg), store, log)
	deps := maintenanceDeps(cfg, files, store, guard, log)
	deps.Now = w.clock.read
	if deps.Sync, err = syncDeps(cfg, files, store); err != nil {
		w.t.Fatal(err)
	}
	mirror := newMirror(cfg, files, store, log)
	deps.Live = mirror
	deps.Sync.Live = mirror
	runContext, cancel := context.WithCancel(context.Background())
	run := &e2eRun{w: w, store: store, cancel: cancel, done: make(chan error, 1)}
	go func() { run.done <- supervisor.Run(runContext, deps) }()
	w.t.Cleanup(run.shutDown)
	return run
}

// stop ends the service and waits until Run has returned. The store stays open for the checks;
// closeStore closes it before the next run opens it again.
func (r *e2eRun) stop() {
	r.w.t.Helper()
	r.cancel()
	var err error
	finished := false
	e2eWait(r.w.t, r.w.logs, "the service to stop after the cancel", func() bool {
		select {
		case err = <-r.done:
			finished = true
		default:
		}
		return finished
	})
	if err != nil {
		r.w.t.Fatalf("supervisor.Run = %v, want nil", err)
	}
	r.stopped = true
}

// shutDown is the cleanup for a test that ended early: it stops the service without failing.
func (r *e2eRun) shutDown() {
	r.cancel()
	if !r.stopped {
		select {
		case <-r.done:
		case <-time.After(e2eDeadline):
		}
	}
	r.closeStore()
}

func (r *e2eRun) closeStore() {
	if r.closed {
		return
	}
	r.closed = true
	if err := r.store.Close(); err != nil {
		r.w.t.Errorf("closing the state store: %v", err)
	}
}

// storedRows returns every row in status stored, by node and remote path.
func (r *e2eRun) storedRows() map[string]state.StoredFile {
	r.w.t.Helper()
	rows := map[string]state.StoredFile{}
	var after int64
	for {
		page, err := r.store.StoredPage(context.Background(), after, 100)
		if err != nil {
			r.w.t.Fatalf("reading the stored rows: %v", err)
		}
		for _, row := range page {
			rows[row.Key.Node+" "+row.Key.RemotePath] = row
			after = row.ID
		}
		if len(page) < 100 {
			return rows
		}
	}
}

// hasRows reports whether the files have a stored row each.
func (r *e2eRun) hasRows(files ...e2eFile) bool {
	rows := r.storedRows()
	for _, f := range files {
		if _, found := rows[f.node+" "+f.absolutePath()]; !found {
			return false
		}
	}
	return true
}

// listedUntil reports whether a node's listing of a service ended at the given clock reading.
func (r *e2eRun) listedUntil(node, service string, at time.Time) bool {
	r.w.t.Helper()
	listing, err := r.store.ListingState(context.Background(), e2eCluster, node, service)
	if err != nil {
		r.w.t.Fatalf("reading the listing state: %v", err)
	}
	return listing.WindowEnd.Equal(at)
}

// requests returns the number of requests of an operation to each node, in the order Publisher,
// Subscriber.
func (w *e2eWorld) requests(op string) [2]int {
	return [2]int{w.fakes[e2ePublisher].Requests(op), w.fakes[e2eSubscriber].Requests(op)}
}

// bufferFiles returns the regular files below logs/ by path relative to the data dir.
func (w *e2eWorld) bufferFiles() []string {
	w.t.Helper()
	var found []string
	root := filepath.Join(w.dataDir, "logs")
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type().IsRegular() {
			rel, relErr := filepath.Rel(w.dataDir, path)
			found = append(found, filepath.ToSlash(rel))
			return relErr
		}
		return nil
	})
	if err != nil {
		w.t.Fatalf("listing the buffer: %v", err)
	}
	slices.Sort(found)
	return found
}

// assertStored checks one file in the buffer: the content, the mode 0640 and the stored row, whose
// path and size must say the same.
func (r *e2eRun) assertStored(f e2eFile) {
	r.w.t.Helper()
	got, err := os.ReadFile(filepath.Join(r.w.dataDir, filepath.FromSlash(f.storedRel)))
	if err != nil {
		r.w.t.Errorf("%s: %v", f.storedRel, err)
		return
	}
	if string(got) != f.content {
		r.w.t.Errorf("%s holds %q, want %q", f.storedRel, got, f.content)
	}
	info, err := os.Stat(filepath.Join(r.w.dataDir, filepath.FromSlash(f.storedRel)))
	if err != nil {
		r.w.t.Fatal(err)
	}
	if info.Mode().Perm() != e2eFileMode {
		r.w.t.Errorf("%s has mode %o, want %o", f.storedRel, info.Mode().Perm(), e2eFileMode)
	}
	row, found := r.storedRows()[f.node+" "+f.absolutePath()]
	switch {
	case !found:
		r.w.t.Errorf("%s has no stored row for %s", f.storedRel, f.absolutePath())
	case row.RelPath != f.storedRel || row.Size != int64(len(f.content)) || row.Key.Cluster != e2eCluster:
		r.w.t.Errorf("row of %s = {cluster %q, rel %q, size %d}, want {%q, %q, %d}", f.absolutePath(),
			row.Key.Cluster, row.RelPath, row.Size, e2eCluster, f.storedRel, len(f.content))
	}
}

// assertBuffer checks that logs/ holds exactly the given files and the state exactly their rows.
func (r *e2eRun) assertBuffer(files ...e2eFile) {
	r.w.t.Helper()
	var want []string
	for _, f := range files {
		want = append(want, f.storedRel)
		r.assertStored(f)
	}
	slices.Sort(want)
	if got := r.w.bufferFiles(); !slices.Equal(got, want) {
		r.w.t.Errorf("files in logs/ = %q, want %q", got, want)
	}
	if rows := r.storedRows(); len(rows) != len(files) {
		r.w.t.Errorf("%d stored rows, want %d: %v", len(rows), len(files), rows)
	}
}

// e2eFirstRunFiles returns, for each node, the first run's files: a gzipped SDL file of CallManager and a
// plain Tomcat file, with content that differs by node so that a mix-up of nodes shows.
func e2eFirstRunFiles() (sdl, tomcat [2]e2eFile) {
	for index, node := range []string{e2ePublisher, e2eSubscriber} {
		sdl[index] = e2eStored(node, e2eCallManager, "SDL001_100_000001.txt.gz", node+" sdl line 1\n")
		sdl[index].modified = e2eStart.Add(-5 * time.Minute)
		tomcat[index] = e2eStored(node, e2eTomcat, "tomcat-status.log", node+" tomcat status\n")
		tomcat[index].modified = e2eStart.Add(-5 * time.Minute)
	}
	return sdl, tomcat
}

func TestEndToEnd_FullListingThenRestart_StoresEachFileOnceAndFetchesOnlyWhatIsInTheWindow(t *testing.T) {
	// Catches: a break anywhere on the way fake -> client -> syncer -> spool -> state (a wrong
	// path, node or day, a gzip file kept compressed, a mode other than 0640, a row missing or
	// with a wrong path); a restart that downloads a stored file again; a window that starts later
	// than 10 minutes before the end of the last listing (the edge file is lost); a window that
	// starts earlier (the outside file is fetched); and files of two nodes mixed up.
	sdl, tomcat := e2eFirstRunFiles()
	w := newE2EWorld(t, "")
	w.addFiles(sdl[0], sdl[1], tomcat[0], tomcat[1])

	// Run 1: the first listing is a full one and fetches the closed .gz file at once. A file of
	// class Other (the plain Tomcat file) is fetched only after it stayed the same in two listings.
	first := w.startRun(e2eStart)
	e2eWait(t, w.logs, "the SDL files of both nodes stored", func() bool { return first.hasRows(sdl[0], sdl[1]) })
	w.clock.set(e2eStart.Add(time.Minute)) // list_interval is 60s: the second listing is due
	e2eWait(t, w.logs, "the Tomcat files of both nodes stored", func() bool { return first.hasRows(tomcat[0], tomcat[1]) })
	first.stop()
	first.assertBuffer(sdl[0], sdl[1], tomcat[0], tomcat[1])
	if got := w.requests("GetOneFile"); got != [2]int{2, 2} {
		t.Fatalf("GetOneFile requests after run 1 = %v, want [2 2] (one SDL and one Tomcat file per node)", got)
	}
	first.closeStore()

	// Between the runs each node gets two new closed files. The last listing of run 1 ended at
	// 12:01, so a window of run 2 starts at 12:01 - 10 min = 11:51: edge (11:51:00) is inside
	// because From is inclusive, outside (11:50:00) is not.
	var edge, outside [2]e2eFile
	for index, node := range []string{e2ePublisher, e2eSubscriber} {
		edge[index] = e2eStored(node, e2eCallManager, "edge.log.gz", node+" edge\n")
		edge[index].modified = e2eStart.Add(-9 * time.Minute)
		outside[index] = e2eStored(node, e2eCallManager, "outside.log.gz", node+" outside\n")
		outside[index].modified = e2eStart.Add(-10 * time.Minute)
		w.addFiles(edge[index], outside[index])
	}

	// Run 2: a restart on the same directories, at 12:03, before the next full listing at 12:15.
	second := w.startRun(e2eStart.Add(3 * time.Minute))
	e2eWait(t, w.logs, "the edge files of both nodes stored", func() bool { return second.hasRows(edge[0], edge[1]) })
	// A second listing at 12:04 shows the plain file of run 1 twice since the restart: it is known
	// and must not be fetched again.
	w.clock.set(e2eStart.Add(4 * time.Minute))
	for _, node := range []string{e2ePublisher, e2eSubscriber} {
		for _, service := range []string{e2eCallManager, e2eTomcat} {
			e2eWait(t, w.logs, "the listing of "+node+" "+service+" at 12:04", func() bool {
				return second.listedUntil(node, service, e2eStart.Add(4*time.Minute))
			})
		}
	}
	second.stop()
	second.assertBuffer(sdl[0], sdl[1], tomcat[0], tomcat[1], edge[0], edge[1])
	if got := w.requests("GetOneFile"); got != [2]int{3, 3} {
		t.Fatalf("GetOneFile requests after run 2 = %v, want [3 3] (run 1's two files and only the edge file of each node)", got)
	}
}

func TestEndToEnd_RestartAfterALongPause_WindowStartsAtMaxLookbackNotAtTheOverlap(t *testing.T) {
	// Catches: a window that ignores max_lookback after a long stop and so fetches every file since
	// the last listing (the old file and the file just outside the cap), and a cap that cuts the
	// window too short (the file exactly at the cap is lost). Run 1 lists at 12:00, run 2 starts at
	// 15:00 with max_lookback 1h and a reconcile_interval of 24h that rules out a full listing, so
	// the window starts at max(12:00 - 10 min, 15:00 - 1h) = 14:00.
	sdl, tomcat := e2eFirstRunFiles()
	w := newE2EWorld(t, "    max_lookback: 1h\n    reconcile_interval: 24h\n")
	w.addFiles(sdl[0], sdl[1], tomcat[0], tomcat[1])

	first := w.startRun(e2eStart)
	e2eWait(t, w.logs, "the SDL files of both nodes stored", func() bool { return first.hasRows(sdl[0], sdl[1]) })
	for _, node := range []string{e2ePublisher, e2eSubscriber} {
		e2eWait(t, w.logs, "the listing of "+node+" "+e2eCallManager+" at 12:00", func() bool {
			return first.listedUntil(node, e2eCallManager, e2eStart)
		})
	}
	first.stop()
	first.closeStore()
	before := w.requests("GetOneFile")

	var atCap, belowCap, older [2]e2eFile
	for index, node := range []string{e2ePublisher, e2eSubscriber} {
		atCap[index] = e2eStored(node, e2eCallManager, "lb-edge.log.gz", node+" at the cap\n")
		atCap[index].modified = e2eStart.Add(2 * time.Hour)
		belowCap[index] = e2eStored(node, e2eCallManager, "lb-outside.log.gz", node+" below the cap\n")
		belowCap[index].modified = e2eStart.Add(2*time.Hour - time.Minute)
		older[index] = e2eStored(node, e2eCallManager, "lb-old.log.gz", node+" old\n")
		older[index].modified = e2eStart.Add(time.Hour)
		w.addFiles(atCap[index], belowCap[index], older[index])
	}

	second := w.startRun(e2eStart.Add(3 * time.Hour))
	e2eWait(t, w.logs, "the files at the cap of both nodes stored", func() bool { return second.hasRows(atCap[0], atCap[1]) })
	for _, node := range []string{e2ePublisher, e2eSubscriber} {
		e2eWait(t, w.logs, "the listing of "+node+" "+e2eCallManager+" at 15:00", func() bool {
			return second.listedUntil(node, e2eCallManager, e2eStart.Add(3*time.Hour))
		})
	}
	second.stop()
	after := w.requests("GetOneFile")
	if got := [2]int{after[0] - before[0], after[1] - before[1]}; got != [2]int{1, 1} {
		t.Fatalf("GetOneFile requests in run 2 = %v, want [1 1]: only the file at the cap", got)
	}
	second.assertStored(atCap[0])
	second.assertStored(atCap[1])
	want := []string{sdl[0].storedRel, sdl[1].storedRel, atCap[0].storedRel, atCap[1].storedRel}
	slices.Sort(want)
	if got := w.bufferFiles(); !slices.Equal(got, want) {
		t.Errorf("files in logs/ = %q, want %q", got, want)
	}
}
