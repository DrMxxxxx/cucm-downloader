package logsync

import (
	"context"
	"errors"
	"io"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	liveKindRefresh = "refresh"
	// liveKindAbsorb appends the tail of a closed call log, seals the live file, and stores the closed
	// file in logs/.
	liveKindAbsorb = "absorb"
)

// LiveMirror is the part of the live mirror the live lane needs.
type LiveMirror interface {
	Refresh(ctx context.Context, job live.Job, fetch live.Fetch, now time.Time) (live.Outcome, error)
	Absorb(ctx context.Context, job live.Job, successor state.DiscoveredFile, fetch live.Fetch, store live.StoreClosed, now time.Time) (live.Outcome, error)
}

// liveKey identifies a live job: its kind and the remote path of the file it is about.
type liveKey struct {
	kind       string
	remotePath string
}

// liveJob is one job of the live lane of a node. It is held in memory and deduplicated by its key.
// A job with a successor absorbs a closed call log, the others refresh an active file.
type liveJob struct {
	key       liveKey
	job       live.Job
	successor *state.DiscoveredFile
	// retryAt is the next listing of the service when the job was started: a job that stays due
	// waits for it.
	retryAt time.Time
}

// liveLane is the state of the live lane of a node: one job at a time, deduplicated by remote path.
// It is guarded by nodeRun.mu.
type liveLane struct {
	queue   []liveJob
	queued  map[liveKey]bool
	running bool
	// wait holds the time before which a job that failed is not tried again.
	wait map[liveKey]time.Time
}

func newLiveLane() *liveLane {
	return &liveLane{queued: make(map[liveKey]bool), wait: make(map[liveKey]time.Time)}
}

// routeSuccessors decides for every successor candidate of a listing whether it is absorbed, known
// or stored in logs/, and returns the files for Discover: the planned ones and the
// candidates that go to logs/. Without a live mirror every candidate goes to logs/ as any closed
// file.
func (n *nodeRun) routeSuccessors(ctx context.Context, service config.Service, plan PlanResult, full bool, now time.Time) ([]state.DiscoveredFile, error) {
	discover := plan.Discover
	for _, successor := range plan.Successors {
		route := state.RouteClosed
		activePath := strings.TrimSuffix(successor.Key.RemotePath, names.ClosedSuffix) + names.ActiveSuffix
		if n.syncer.deps.Live != nil {
			var err error
			route, err = n.syncer.deps.Store.RouteSuccessor(ctx, successor.Key, activePath, full, now)
			if err != nil {
				return nil, err
			}
		}
		switch route {
		case state.RouteClosed:
			discover = append(discover, successor)
		case state.RouteAbsorb:
			n.enqueueLive(liveJob{
				key: liveKey{kind: liveKindAbsorb, remotePath: successor.Key.RemotePath}, successor: &successor,
				job: live.Job{Cluster: successor.Key.Cluster, Node: n.node, Service: service.Name, RemotePath: activePath},
			})
		}
	}
	return discover, nil
}

// recordLive records the active files of a listing and logs the ones that vanished. A
// service without live_include has none.
func (n *nodeRun) recordLive(ctx context.Context, service config.Service, plan PlanResult, full bool, now time.Time) error {
	if n.syncer.deps.Live == nil || len(service.LiveInclude) == 0 {
		return nil
	}
	listed := make([]state.LiveListed, len(plan.Live))
	for index, file := range plan.Live {
		listed[index] = state.LiveListed{RemotePath: file.AbsolutePath, Modified: file.ModifiedDate, Size: file.Size}
	}
	cluster := n.syncer.cluster.Name
	selected := func(remotePath string) bool { return liveSelects(service, remotePath) }
	result, err := n.syncer.deps.Store.DiscoverLive(ctx, cluster, n.node, service.Name, listed, full, now, selected)
	if err != nil {
		return err
	}
	for _, remotePath := range result.Vanished {
		n.syncer.deps.Log.Warn("live file vanished without successor",
			"cluster", cluster, "node", n.node, "service", service.Name, "remote_path", remotePath)
	}
	return nil
}

// enqueueLive adds a job unless one with the same key is queued or running.
func (n *nodeRun) enqueueLive(job liveJob) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.lane.queued[job.key] {
		return
	}
	n.lane.queued[job.key] = true
	n.lane.queue = append(n.lane.queue, job)
}

// dispatchLive starts the next job of the live lane if the lane is idle and the node is not held.
// The lane is outside the download limits, and a node hold stops it too.
func (n *nodeRun) dispatchLive(ctx context.Context, now time.Time) error {
	if n.syncer.deps.Live == nil || !n.liveIdle(now) {
		return nil
	}
	if err := n.refillLive(ctx, now); err != nil {
		return err
	}
	job, found := n.takeLive(now)
	if !found {
		return nil
	}
	n.downloads.Go(func() {
		defer n.finishLane(job)
		defer n.recoverJob("live job crashed", n.hold,
			"cluster", job.job.Cluster, "remote_path", job.job.RemotePath)
		n.runLive(ctx, job)
	})
	return nil
}

// liveIdle reports whether the lane may start a job: no job runs and the node is not held.
func (n *nodeRun) liveIdle(now time.Time) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return !n.lane.running && !now.Before(n.holdUntil)
}

// refillLive queues the refreshes that the state shows as due, so that a restart finds them again.
// A refresh that is queued already is not added twice.
func (n *nodeRun) refillLive(ctx context.Context, now time.Time) error {
	cluster := n.syncer.cluster.Name
	due, err := n.syncer.deps.Store.DueLive(ctx, cluster, n.node)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n.syncer.deps.Log.Error("due live files not read", "cluster", cluster, "node", n.node, "error", err)
		n.hold(now)
		return nil
	}
	for _, entry := range due {
		if !n.liveSelected(entry) {
			continue
		}
		n.enqueueLive(liveJob{
			key: liveKey{kind: liveKindRefresh, remotePath: entry.RemotePath},
			job: live.Job{
				Cluster: cluster, Node: n.node, Service: entry.Service, RemotePath: entry.RemotePath,
				ListedModified: entry.ListedModified, ListedSize: entry.ListedSize,
			},
		})
	}
	return nil
}

// liveSelects is the one rule that says whether a service still selects a remote path for the live
// mode: a live_include pattern matches its name.
func liveSelects(service config.Service, remotePath string) bool {
	return isLiveName(path.Base(remotePath), service)
}

// liveSelected reports whether the configuration still selects the file of a live entry: its service
// exists and liveSelects holds. If not (live mode was switched off for the service, or a pattern was
// removed), the entry is left alone:
// nothing is appended, sealed or absorbed, DiscoverLive does not count it as absent or vanished
// (recordLive passes liveSelects), its files only age out in the sweep, its row is purged by
// PurgeLive, and a closed form of the call log is stored in logs/ as any closed file.
func (n *nodeRun) liveSelected(entry state.LiveEntry) bool {
	services := n.syncer.cluster.Services
	index := slices.IndexFunc(services, func(s config.Service) bool { return s.Name == entry.Service })
	return index >= 0 && liveSelects(services[index], entry.RemotePath)
}

// takeLive removes the first job whose wait is over from the queue and marks the lane as running.
func (n *nodeRun) takeLive(now time.Time) (liveJob, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	// A wait that is over is the same as none, so it is dropped and the map holds only jobs that wait.
	for key, until := range n.lane.wait {
		if !now.Before(until) {
			delete(n.lane.wait, key)
		}
	}
	for index, job := range n.lane.queue {
		if now.Before(n.lane.wait[job.key]) {
			continue
		}
		n.lane.queue = append(n.lane.queue[:index], n.lane.queue[index+1:]...)
		n.lane.running = true
		// nextListing belongs to the node loop, which calls this, so it needs no lock of its own.
		job.retryAt = n.nextListing[job.job.Service]
		return job, true
	}
	return liveJob{}, false
}

// finishLane frees the lane and the key of a job, and wakes the node loop.
func (n *nodeRun) finishLane(job liveJob) {
	n.mu.Lock()
	n.lane.running = false
	delete(n.lane.queued, job.key)
	n.mu.Unlock()
	n.signal()
}

// runLive runs one job of the lane and reacts to its outcome.
func (n *nodeRun) runLive(ctx context.Context, job liveJob) {
	deps := n.syncer.deps
	now := deps.Now()
	source := job.job.RemotePath
	if job.successor != nil {
		source = job.successor.Key.RemotePath
	}
	fetch := func(ctx context.Context) (io.ReadCloser, error) {
		return deps.Remote.GetOneFile(ctx, n.node, source)
	}
	var outcome live.Outcome
	var err error
	if job.successor != nil {
		// The bulk lane must not fetch the closed file while the absorb stores it: the second store
		// would be reused and its MarkStored would fail. The guard covers the whole job.
		// A key that is in flight already belongs to a bulk download, which keeps its flag.
		if key := job.successor.Key; n.claimInflight(key) {
			defer n.setInflight(key, false)
		}
		outcome, err = deps.Live.Absorb(ctx, job.job, *job.successor, fetch, n.storeClosed(job, now), now)
	} else {
		outcome, err = deps.Live.Refresh(ctx, job.job, fetch, now)
	}
	n.afterLive(ctx, job, outcome, err, now)
}

// storeClosed returns the callback that stores the closed call log of an absorb in logs/. It runs the
// code of the bulk lane: putContent, then record, and failed or bookkeepingFailed on an error. The
// name is the listed name without .gz and the content is plain, which gives the stored name, the
// stamps, <dir> and the collision rules of the gzip path. If the store fails, the row stays pending
// and the bulk lane fetches the file again.
func (n *nodeRun) storeClosed(job liveJob, now time.Time) live.StoreClosed {
	return func(ctx context.Context, content io.Reader, size int64) {
		successor := *job.successor
		log := n.syncer.deps.Log.With("cluster", successor.Key.Cluster, "node", n.node, "file", successor.Name)
		task := state.Task{
			Key: successor.Key, Service: successor.Service, Name: strings.TrimSuffix(successor.Name, names.ClosedSuffix),
			Priority: successor.Priority,
		}
		stored, err := n.putContent(ctx, task, content, spool.EncodingPlain, size)
		if err != nil {
			n.failed(ctx, task, err, false, log)
			return
		}
		n.recordStored(ctx, task, stored, now, log)
	}
}

// afterLive reacts to the outcome of a live job. A node fault slows the node down as for a bulk
// download, and every job that stays due waits for the next listing of its service.
func (n *nodeRun) afterLive(ctx context.Context, job liveJob, outcome live.Outcome, err error, now time.Time) {
	log := n.syncer.deps.Log.With("cluster", job.job.Cluster, "node", n.node, "remote_path", job.job.RemotePath)
	switch {
	case ctx.Err() != nil:
		return
	case errors.Is(err, cucm.ErrAuth):
		// The guard has stopped the cluster, and the node loop returns the error.
		return
	case err != nil:
		n.penalise(now)
		log.Warn("live fetch interrupted, will be retried", "error", err)
	}
	if err != nil || outcome.Retry {
		n.waitForListing(job, now)
		return
	}
	log.Debug("live job done", "kind", liveKind(job), "appended", outcome.Appended,
		"started", outcome.Started, "sealed", outcome.Sealed, "dropped", outcome.Dropped)
}

func liveKind(job liveJob) string {
	if job.successor != nil {
		return liveKindAbsorb
	}
	return liveKindRefresh
}

// waitForListing keeps a job that stays due out of the lane until the next listing of its service.
func (n *nodeRun) waitForListing(job liveJob, now time.Time) {
	until := job.retryAt
	if !until.After(now) {
		until = now.Add(listingRetry)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.lane.wait[job.key] = until
}
