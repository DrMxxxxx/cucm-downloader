package logsync

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	// defaultPollInterval is how often an idle node worker looks for work.
	defaultPollInterval = time.Second
	// listingRetry is the wait before a failed listing is repeated.
	listingRetry = 30 * time.Second
	// listingRetryMax caps the growing wait after repeated listing failures.
	listingRetryMax = 10 * time.Minute
	// fileRetryBase and fileRetryMax bound the growing wait before a file whose download failed for
	// a reason outside the file is tried again. fileRetryForget drops the memory of a file that was
	// not tried for this long.
	fileRetryBase   = 30 * time.Second
	fileRetryMax    = 10 * time.Minute
	fileRetryForget = time.Hour
	// fileStuckAfter is the time a file may stay deferred without success before it is reported once
	// at error level. It still counts no attempt, because the cause lies outside the file.
	fileStuckAfter = 24 * time.Hour
	// windowOverlap makes each window start before the end of the previous one.
	windowOverlap = 10 * time.Minute
	// throttleLimitDuration is how long a node is held to one download after a throttle or timeout,
	// and transientHold is the pause of all its downloads after such a signal.
	throttleLimitDuration = 5 * time.Minute
	transientHold         = 30 * time.Second
	throttledNodeLimit    = 1
)

// Remote is the part of the CUCM client the syncer needs.
type Remote interface {
	SelectLogFiles(ctx context.Context, node, service string, w *cucm.TimeWindow) ([]cucm.RemoteFile, error)
	GetOneFile(ctx context.Context, node, absolutePath string) (io.ReadCloser, error)
}

// Store is the part of the state store the syncer needs.
type Store interface {
	Discover(ctx context.Context, files []state.DiscoveredFile, full bool, now time.Time) (state.DiscoverResult, error)
	NextTasks(ctx context.Context, cluster, node string, limit int, now time.Time) ([]state.Task, error)
	MarkStored(ctx context.Context, key state.FileKey, info state.StoredInfo, now time.Time) error
	MarkEmpty(ctx context.Context, key state.FileKey, now time.Time) error
	RecordsOtherContent(ctx context.Context, relPath, sha256 string) (bool, error)
	MarkFailed(ctx context.Context, key state.FileKey, cause error, now time.Time) (state.Status, error)
	MarkLost(ctx context.Context, key state.FileKey, reason string, now time.Time) error
	ListingState(ctx context.Context, cluster, node, service string) (state.Listing, error)
	RecordListing(ctx context.Context, cluster, node, service string, l state.Listing) error
	LoadSDL(ctx context.Context, cluster, node string) (state.SDLState, error)
	SaveSDL(ctx context.Context, cluster, node string, sdl state.SDLState) error
	RecordNodeStatus(ctx context.Context, cluster, node string, reachable bool, cause error, now time.Time) error
	RecordDownload(ctx context.Context, cluster, node string, size int64, elapsed time.Duration) error
	DiscoverLive(ctx context.Context, cluster, node, service string, files []state.LiveListed, full bool, now time.Time, selected func(remotePath string) bool) (state.LiveDiscovery, error)
	DueLive(ctx context.Context, cluster, node string) ([]state.LiveEntry, error)
	RouteSuccessor(ctx context.Context, key state.FileKey, activePath string, full bool, now time.Time) (state.Route, error)
}

// Files is the part of the spool the syncer needs.
type Files interface {
	Put(ref spool.FileRef, src io.Reader, o spool.PutOptions) (spool.Stored, error)
}

// Gate says whether downloads may run. It must be false while the disk is paused and until the
// data volume has been verified.
type Gate interface {
	DownloadsAllowed() bool
}

// Semaphore limits concurrent downloads. It is safe for concurrent use.
type Semaphore struct {
	slots chan struct{}
}

// NewSemaphore returns a semaphore with n slots, n must be at least 1.
func NewSemaphore(n int) *Semaphore {
	return &Semaphore{slots: make(chan struct{}, n)}
}

// TryAcquire takes a slot if one is free and reports whether it did.
func (s *Semaphore) TryAcquire() bool {
	select {
	case s.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

// Release returns a slot taken with TryAcquire.
func (s *Semaphore) Release() { <-s.slots }

// Deps holds what a Syncer works with. Remote, Store, Files, Gate, TotalSlots, Now and Log
// must not be nil. PollInterval is optional, and zero means one second. Live is optional: without
// it the live mode is off, active files are not mirrored and closed call logs are stored as any
// closed file.
type Deps struct {
	Remote       Remote
	Store        Store
	Files        Files
	Gate         Gate
	TotalSlots   *Semaphore
	Now          func() time.Time
	Log          *slog.Logger
	PollInterval time.Duration
	Live         LiveMirror
}

// Syncer lists and downloads the files of one cluster. It is safe for concurrent use by several
// node workers.
type Syncer struct {
	cluster         config.Cluster
	maxContentBytes int64
	deps            Deps
	clusterSlots    *Semaphore
	auth            *authGuard

	mu     sync.Mutex
	active map[string]*atomic.Int64
	// skipped holds the services that are not listed, by node name.
	skipped map[string]map[string]bool
}

// NewSyncer returns a syncer for one cluster.
//
// cluster is its configuration, maxContentBytes the limit of the unpacked size of one file, and d
// the dependencies.
func NewSyncer(cluster config.Cluster, maxContentBytes int64, d Deps) *Syncer {
	if d.PollInterval <= 0 {
		d.PollInterval = defaultPollInterval
	}
	guard := &authGuard{inner: d.Remote, first: make(chan struct{}, 1)}
	d.Remote = guard
	return &Syncer{
		auth:            guard,
		cluster:         cluster,
		maxContentBytes: maxContentBytes,
		deps:            d,
		clusterSlots:    NewSemaphore(cluster.Limits.MaxBulkPerCluster),
		active:          make(map[string]*atomic.Int64),
		skipped:         make(map[string]map[string]bool),
	}
}

// SkipServices replaces the set of services that are not listed on a node. A service that enters the
// set is no longer listed, and one that leaves it is listed again from its stored window. Both are
// logged once. Files that are already queued are still downloaded. A nil or empty list means that
// every service is listed.
//
// node is the node name, and services are the configured service names to skip.
func (s *Syncer) SkipServices(node string, services []string) {
	next := make(map[string]bool, len(services))
	for _, service := range services {
		next[service] = true
	}
	s.mu.Lock()
	previous := s.skipped[node]
	if len(next) == 0 {
		delete(s.skipped, node)
	} else {
		s.skipped[node] = next
	}
	s.mu.Unlock()
	for _, service := range slices.Sorted(maps.Keys(next)) {
		if !previous[service] {
			s.deps.Log.Info("service not activated on the node, not listed",
				"cluster", s.cluster.Name, "node", node, "service", service)
		}
	}
	for _, service := range slices.Sorted(maps.Keys(previous)) {
		if !next[service] {
			s.deps.Log.Info("service listed again", "cluster", s.cluster.Name, "node", node, "service", service)
		}
	}
}

func (s *Syncer) isSkipped(node, service string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.skipped[node][service]
}

// ResetAuth lifts the stop that a rejected login or a missing right caused. The supervisor calls it
// when the pause of the cluster is over. The next requests then go out one at a time until one
// succeeds.
func (s *Syncer) ResetAuth() { s.auth.reset() }

// ActiveDownloads returns the number of downloads running for a node.
func (s *Syncer) ActiveDownloads(node string) int {
	return int(s.counter(node).Load())
}

func (s *Syncer) counter(node string) *atomic.Int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active[node] == nil {
		s.active[node] = new(atomic.Int64)
	}
	return s.active[node]
}

// RunNode lists and downloads the files of one node until ctx is cancelled. A failure of the node
// stays inside the loop: it is logged, recorded and retried.
//
// ctx stops the worker, and node is the node to serve.
//
// It returns nil when ctx ends. It returns an error wrapping cucm.ErrAuth if the login is rejected,
// so that the caller can pause the cluster, and a database error that makes work impossible.
func (s *Syncer) RunNode(ctx context.Context, node cucm.Node) error {
	run := newNodeRun(s, node.Name)
	defer run.downloads.Wait()
	for {
		if err := run.step(ctx, s.deps.Now()); err != nil {
			if ctx.Err() != nil {
				// A request that ended with the context is the normal way to stop.
				return nil
			}
			return err
		}
		if err := run.wait(ctx); err != nil {
			return nil
		}
	}
}

// nodeRun is the state of one node worker.
type nodeRun struct {
	syncer *Syncer
	node   string
	wake   chan struct{}

	downloads sync.WaitGroup
	// running is the counter of the syncer for this node, so that it outlives a restart of the worker.
	running *atomic.Int64

	mu           sync.Mutex
	inflight     map[state.FileKey]bool
	nextListing  map[string]time.Time
	observed     map[string]map[string]Observation
	limitedUntil time.Time
	holdUntil    time.Time
	retry        map[state.FileKey]fileRetry
	failures     map[string]int
	sdl          *sdlRun
	lane         *liveLane
}

// fileRetry is the in-memory backoff of one file version after a failure that is not counted in the
// database.
type fileRetry struct {
	until    time.Time
	first    time.Time
	strikes  int
	reported bool
}

func newNodeRun(s *Syncer, node string) *nodeRun {
	return &nodeRun{
		syncer:      s,
		node:        node,
		running:     s.counter(node),
		wake:        make(chan struct{}, 1),
		inflight:    make(map[state.FileKey]bool),
		nextListing: make(map[string]time.Time),
		observed:    make(map[string]map[string]Observation),
		retry:       make(map[state.FileKey]fileRetry),
		failures:    make(map[string]int),
		lane:        newLiveLane(),
	}
}

// step does one round of work: the listings that are due, then downloads and the live lane.
func (n *nodeRun) step(ctx context.Context, now time.Time) error {
	if err := n.syncer.auth.stopped(); err != nil {
		return err
	}
	for index := range n.syncer.cluster.Services {
		service := n.syncer.cluster.Services[index]
		if n.syncer.isSkipped(n.node, service.Name) || !n.listingDue(service.Name, now) {
			continue
		}
		if err := n.list(ctx, service, now); err != nil {
			return err
		}
	}
	if err := n.syncer.auth.stopped(); err != nil {
		return err
	}
	if !n.syncer.deps.Gate.DownloadsAllowed() {
		return nil
	}
	if err := n.dispatch(ctx, now); err != nil {
		return err
	}
	return n.dispatchLive(ctx, now)
}

func (n *nodeRun) listingDue(service string, now time.Time) bool {
	return !now.Before(n.nextListing[service])
}

// wait sleeps until the next listing is due, a download ends, or the poll interval passes. It
// returns an error only when ctx is done.
func (n *nodeRun) wait(ctx context.Context) error {
	timer := time.NewTimer(n.syncer.deps.PollInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-n.wake:
		return nil
	case <-timer.C:
		return nil
	}
}

func (n *nodeRun) signal() {
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

// penalise limits the node to one download for a while and holds its downloads for a short time.
func (n *nodeRun) penalise(now time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.limitedUntil = now.Add(throttleLimitDuration)
	n.holdUntil = now.Add(transientHold)
}

// hold stops all downloads of the node for a short time, without limiting it afterwards.
func (n *nodeRun) hold(now time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.holdUntil = now.Add(transientHold)
}

// growingDelay returns the wait after the given number of earlier strikes: base for none, then
// doubled with every strike, never more than limit. It stops doubling once the next step would reach
// limit, so it cannot overflow. A limit below base gives limit.
func growingDelay(base, limit time.Duration, strikes int) time.Duration {
	delay := base
	for range strikes {
		// delay >= limit-delay is delay*2 >= limit without the overflow of the product.
		if delay >= limit-delay {
			return limit
		}
		delay *= 2
	}
	return min(delay, limit)
}

// deferFile keeps a file out of the dispatch for a growing time. The wait doubles with every
// strike, starts at fileRetryBase, stops growing at limit, and starts again after a success. A file
// that stays deferred for fileStuckAfter is reported once at error level, so that an operator sees it.
func (n *nodeRun) deferFile(key state.FileKey, now time.Time, limit time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	entry := n.retry[key]
	if entry.strikes == 0 {
		entry.first = now
	}
	entry.until = now.Add(growingDelay(fileRetryBase, limit, entry.strikes))
	entry.strikes++
	if !entry.reported && now.Sub(entry.first) >= fileStuckAfter {
		entry.reported = true
		n.syncer.deps.Log.Error("file deferred without success for a long time",
			"cluster", key.Cluster, "node", n.node, "path", key.RemotePath, "strikes", entry.strikes)
	}
	n.retry[key] = entry
}

func (n *nodeRun) clearFile(key state.FileKey) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.retry, key)
}

// isDeferred reports whether a file waits for its retry time.
func (n *nodeRun) isDeferred(key state.FileKey, now time.Time) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return now.Before(n.retry[key].until)
}

// deferredCount forgets files that were not tried for a long time and returns how many are left.
func (n *nodeRun) deferredCount(now time.Time) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	for key, entry := range n.retry {
		if now.Sub(entry.until) > fileRetryForget {
			delete(n.retry, key)
		}
	}
	return len(n.retry)
}

// downloadLimit is the number of downloads allowed at once, or 0 while the node is held.
func (n *nodeRun) downloadLimit(now time.Time) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case now.Before(n.holdUntil):
		return 0
	case now.Before(n.limitedUntil):
		return min(throttledNodeLimit, n.syncer.cluster.Limits.MaxBulkPerNode)
	default:
		return n.syncer.cluster.Limits.MaxBulkPerNode
	}
}

// authGuard stands between the syncer and the CUCM client. A rejected login or a missing right
// stops every further request of the cluster at once, so that repeated bad logins cannot lock the
// account. Until one request has succeeded, requests go out one at a time, so that a first bad
// login is seen before the next ones are sent.
type authGuard struct {
	inner  Remote
	first  chan struct{}
	proven atomic.Bool

	mu  sync.Mutex
	err error
}

func (g *authGuard) stopped() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.err
}

func (g *authGuard) reset() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.err = nil
	g.proven.Store(false)
}

func (g *authGuard) stop(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.err = err
}

// run makes one request unless the cluster is stopped, and records its outcome.
func (g *authGuard) run(ctx context.Context, call func() error) error {
	if !g.proven.Load() {
		select {
		case g.first <- struct{}{}:
			defer func() { <-g.first }()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := g.stopped(); err != nil {
		return err
	}
	err := call()
	switch {
	case err == nil:
		g.proven.Store(true)
	case errors.Is(err, cucm.ErrAuth):
		g.stop(err)
	}
	return err
}

// guardedCall makes one request through the guard and returns its result.
func guardedCall[T any](ctx context.Context, g *authGuard, call func() (T, error)) (T, error) {
	var result T
	err := g.run(ctx, func() error {
		var callErr error
		result, callErr = call()
		return callErr
	})
	return result, err
}

func (g *authGuard) SelectLogFiles(ctx context.Context, node, service string, w *cucm.TimeWindow) ([]cucm.RemoteFile, error) {
	return guardedCall(ctx, g, func() ([]cucm.RemoteFile, error) {
		return g.inner.SelectLogFiles(ctx, node, service, w)
	})
}

func (g *authGuard) GetOneFile(ctx context.Context, node, absolutePath string) (io.ReadCloser, error) {
	return guardedCall(ctx, g, func() (io.ReadCloser, error) {
		return g.inner.GetOneFile(ctx, node, absolutePath)
	})
}
