package supervisor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	// topologyInterval is the refresh period of the node list, and topologyRetry the wait
	// after a failed refresh.
	topologyInterval = 15 * time.Minute
	topologyRetry    = time.Minute
	// authPause is how long a cluster stops after a rejected login or a missing right, so that
	// repeated bad logins cannot lock the account.
	authPause = 15 * time.Minute
	// restartBackoff is the wait before a failed worker starts again.
	restartBackoff = time.Minute

	pauseReasonAccess = "access rejected"
)

// errEmptyTopology reports a node list without a node.
var errEmptyTopology = errors.New("the Publisher listed no node")

// Remote is the CUCM client of one cluster.
type Remote interface {
	logsync.Remote
	ListServiceLogs(ctx context.Context, via string, nodes []cucm.Node) (cucm.ServiceLogs, error)
	ListNodes(ctx context.Context, via string) ([]cucm.Node, error)
	ListServiceStates(ctx context.Context, via string, nodes []cucm.Node) (cucm.ServiceStates, error)
}

// SyncStore is the part of the state store the cluster workers need.
type SyncStore interface {
	logsync.Store
	ReplaceNodes(ctx context.Context, cluster string, nodes []state.NodeInfo, now time.Time) error
	RecordNodeServices(ctx context.Context, cluster, node string, services []state.ServiceState, cause error, now time.Time) error
	Nodes(ctx context.Context, cluster string) ([]state.NodeInfo, error)
	RecordTopologyFailure(ctx context.Context, cluster string, cause error) error
	SetClusterPause(ctx context.Context, cluster string, until time.Time, reason string) error
	ClusterPause(ctx context.Context, cluster string) (time.Time, error)
	Report(ctx context.Context, now time.Time) (state.Report, error)
}

// ClusterDeps is one enabled cluster with its CUCM client.
type ClusterDeps struct {
	Config config.Cluster
	Remote Remote
}

// SyncDeps holds what the download side needs. Store, Files and Clusters must not be nil, MaxBulkTotal must
// be at least 1 and MaxContentBytes positive.
type SyncDeps struct {
	Store           SyncStore
	Files           logsync.Files
	Clusters        []ClusterDeps
	MaxBulkTotal    int
	MaxContentBytes int64
	// Live is optional. Without it the live mode is off.
	Live logsync.LiveMirror
}

// DownloadsAllowed implements logsync.Gate. Downloads wait while the disk guard pauses and until a
// sweep has verified the data volume at least once.
func (s *Service) DownloadsAllowed() bool {
	return s.volumeVerified.Load() && !s.deps.Guard.Paused()
}

// startSync starts one worker tree per cluster and the metrics loop in group.
func (s *Service) startSync(ctx context.Context, group *sync.WaitGroup) {
	total := logsync.NewSemaphore(s.deps.Sync.MaxBulkTotal)
	syncers := make(map[string]*logsync.Syncer, len(s.deps.Sync.Clusters))
	for _, cluster := range s.deps.Sync.Clusters {
		syncer := logsync.NewSyncer(cluster.Config, s.deps.Sync.MaxContentBytes, logsync.Deps{
			Remote:     cluster.Remote,
			Store:      s.deps.Sync.Store,
			Files:      s.deps.Sync.Files,
			Gate:       s,
			Live:       s.deps.Sync.Live,
			TotalSlots: total,
			Now:        s.deps.Now,
			Log:        s.deps.Log,
		})
		syncers[cluster.Config.Name] = syncer
		runner := &clusterRunner{deps: s.deps, cluster: cluster, syncer: syncer}
		group.Go(func() {
			if err := guarded(s.deps.Log, func() error { runner.run(ctx); return nil }); err != nil {
				s.deps.Log.Error("cluster runner crashed", "cluster", runner.name(), "error", err)
			}
		})
	}
	group.Go(func() {
		s.repeat(ctx, metricsInterval, "metrics failed", func() error {
			return guarded(s.deps.Log, func() error { return s.emitMetrics(ctx, s.deps.Now(), syncers) })
		})
	})
}

// clusterRunner runs one cluster. A fault stays inside it: a panic or an error ends only this
// cluster's cycle, which then restarts after a backoff.
type clusterRunner struct {
	deps    Deps
	cluster ClusterDeps
	syncer  *logsync.Syncer
}

func (r *clusterRunner) name() string { return r.cluster.Config.Name }

func (r *clusterRunner) run(ctx context.Context) {
	if r.cluster.Config.InsecureSkipVerify {
		r.deps.Log.Warn("TLS verification is switched off for this cluster", "cluster", r.name())
	}
	for ctx.Err() == nil {
		err := guarded(r.deps.Log, func() error {
			r.waitOutPause(ctx)
			if ctx.Err() != nil {
				// The stored pause may still be active, so no request may go out.
				return nil
			}
			return r.cycle(ctx)
		})
		switch {
		case ctx.Err() != nil:
			return
		case errors.Is(err, cucm.ErrAuth):
			if crash := guarded(r.deps.Log, func() error { r.pause(ctx, err); return nil }); crash != nil {
				r.deps.Log.Error("cluster pause failed, restarting", "cluster", r.name(), "error", crash)
				sleep(ctx, restartBackoff)
			}
		default:
			r.deps.Log.Error("cluster worker failed, restarting", "cluster", r.name(), "error", err)
			sleep(ctx, restartBackoff)
		}
	}
}

// waitOutPause honours a pause that an earlier run recorded, so that a restart loop does not repeat
// a rejected login or a missing right before the pause is over.
func (r *clusterRunner) waitOutPause(ctx context.Context) {
	store := r.deps.Sync.Store
	until, err := store.ClusterPause(ctx, r.name())
	if err != nil {
		r.deps.Log.Error("pause state unreadable", "cluster", r.name(), "error", err)
		return
	}
	if until.IsZero() {
		return
	}
	remaining := until.Sub(r.deps.Now())
	if remaining <= 0 {
		r.clearPause(ctx)
		return
	}
	r.deps.Log.Warn("cluster still paused after an access rejection", "cluster", r.name(), "until", until)
	sleep(ctx, remaining)
	if ctx.Err() != nil {
		// Shutdown cut the wait short: the pause must outlive the process, or the next start logs in at once.
		return
	}
	r.clearPause(ctx)
}

func (r *clusterRunner) clearPause(ctx context.Context) {
	err := r.deps.Sync.Store.SetClusterPause(context.WithoutCancel(ctx), r.name(), time.Time{}, "")
	if err != nil {
		r.deps.Log.Error("pause not cleared", "cluster", r.name(), "error", err)
	}
}

// pause stops the cluster for authPause after a rejected login or a missing right and shows it in
// the status.
func (r *clusterRunner) pause(ctx context.Context, cause error) {
	store := r.deps.Sync.Store
	until := r.deps.Now().Add(authPause)
	r.deps.Log.Error("access rejected, cluster paused", "cluster", r.name(), "until", until, "error", cause)
	if err := store.SetClusterPause(ctx, r.name(), until, pauseReasonAccess); err != nil {
		r.deps.Log.Error("pause not recorded", "cluster", r.name(), "error", err)
	}
	sleep(ctx, authPause)
	if ctx.Err() != nil {
		// Shutdown cut the pause short: keep it stored and keep the auth stop in place.
		return
	}
	r.clearPause(ctx)
	r.syncer.ResetAuth()
}

// cycle keeps one worker per node and refreshes the node list. It returns when a worker reports a
// rejected login, a missing right or ctx ends.
func (r *clusterRunner) cycle(ctx context.Context) error {
	var workers sync.WaitGroup
	cycleCtx, cancel := context.WithCancel(ctx)
	defer workers.Wait()
	defer cancel()
	failures := make(chan error, 1)
	running := make(map[string]context.CancelFunc)
	for {
		nodes, wait, err := r.nodes(ctx)
		if errors.Is(err, cucm.ErrAuth) {
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
		started := r.startWorkers(cycleCtx, &workers, running, nodes, failures)
		if len(started) > 0 {
			if err := r.checkServiceLogs(cycleCtx, nodes, started); err != nil {
				return err
			}
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case err := <-failures:
			timer.Stop()
			return err
		case <-timer.C:
		}
	}
}

// nodes refreshes the node list and the service states and stores them. If no node answers, the
// stored list is used and the topology counts as stale. It returns the nodes and the wait until
// the next refresh. An error is only returned for a rejected login or a missing right. If ctx ends
// during the refresh, it returns no nodes and no error and records nothing.
func (r *clusterRunner) nodes(ctx context.Context) ([]cucm.Node, time.Duration, error) {
	store := r.deps.Sync.Store
	listed, via, err := r.listNodes(ctx)
	if ctx.Err() != nil {
		// A cancelled call is no topology failure; shutdown must not log or record one.
		return nil, 0, nil
	}
	if err == nil {
		infos := make([]state.NodeInfo, len(listed))
		for index, node := range listed {
			infos[index] = state.NodeInfo{Name: node.Name, Usage: node.Usage}
		}
		if err := store.ReplaceNodes(ctx, r.name(), infos, r.deps.Now()); err != nil {
			r.deps.Log.Error("topology not stored", "cluster", r.name(), "error", err)
		}
		if err := r.refreshServices(ctx, listed, via); err != nil {
			return nil, 0, err
		}
		return listed, topologyInterval, nil
	}
	if errors.Is(err, cucm.ErrAuth) {
		return nil, 0, err
	}
	r.deps.Log.Warn("node list not refreshed, using the stored one", "cluster", r.name(), "error", err)
	if recordErr := store.RecordTopologyFailure(ctx, r.name(), err); recordErr != nil {
		r.deps.Log.Error("topology failure not recorded", "cluster", r.name(), "error", recordErr)
	}
	return r.storedNodes(ctx), topologyRetry, nil
}

// listNodes asks the Publisher for the node list. If that fails for any reason except a rejected
// login or a cancelled context, it asks each stored node that is not the Publisher, one at a time,
// and takes the first answer. It returns the nodes and the node that answered, "" for the
// Publisher. On failure it returns the error of the Publisher.
func (r *clusterRunner) listNodes(ctx context.Context) ([]cucm.Node, string, error) {
	listed, err := r.askNodes(ctx, "")
	if err == nil || errors.Is(err, cucm.ErrAuth) || ctx.Err() != nil {
		return listed, "", err
	}
	for _, candidate := range r.storedNodes(ctx) {
		if candidate.Usage == cucm.UsagePublisher {
			continue
		}
		fallback, fallbackErr := r.askNodes(ctx, candidate.Name)
		switch {
		case fallbackErr == nil:
			r.deps.Log.Info("node list taken from another node", "cluster", r.name(), "node", candidate.Name)
			return fallback, candidate.Name, nil
		case errors.Is(fallbackErr, cucm.ErrAuth):
			return nil, "", fallbackErr
		case ctx.Err() != nil:
			return nil, "", err
		}
		r.deps.Log.Warn("node list not available from this node", "cluster", r.name(),
			"node", candidate.Name, "error", fallbackErr)
	}
	return nil, "", err
}

// askNodes asks one node for the node list. The stored topology is never replaced by an empty list,
// because that would stop every worker of the cluster.
func (r *clusterRunner) askNodes(ctx context.Context, via string) ([]cucm.Node, error) {
	listed, err := r.cluster.Remote.ListNodes(ctx, via)
	if err == nil && len(listed) == 0 {
		return nil, errEmptyTopology
	}
	return listed, err
}

// refreshServices asks the node that gave the node list for the service states, stores them for
// every listed node and hands the services to skip to the syncer. Without current data for a
// node, its stored states stay and every service is listed. Only a rejected login or a missing right
// is returned.
func (r *clusterRunner) refreshServices(ctx context.Context, listed []cucm.Node, via string) error {
	states, callErr := r.cluster.Remote.ListServiceStates(ctx, via, listed)
	if errors.Is(callErr, cucm.ErrAuth) {
		return callErr
	}
	if ctx.Err() != nil {
		return nil
	}
	if callErr != nil {
		r.deps.Log.Warn("service states not refreshed, every service is listed", "cluster", r.name(), "error", callErr)
	}
	for _, host := range states.Unmatched {
		r.deps.Log.Warn("AST host matches no node, its services are ignored", "cluster", r.name(), "host", host)
	}
	now := r.deps.Now()
	for _, node := range listed {
		var stored []state.ServiceState
		var skipped []string
		cause := noCurrentData(callErr, states, node.Name)
		if cause == nil {
			stored, skipped = nodeServiceStates(r.cluster.Config.Services, states.Hosts[node.Name])
		}
		err := r.deps.Sync.Store.RecordNodeServices(ctx, r.name(), node.Name, stored, cause, now)
		if err != nil {
			r.deps.Log.Error("service states not stored", "cluster", r.name(), "node", node.Name, "error", err)
		}
		r.syncer.SkipServices(node.Name, skipped)
	}
	return nil
}

func (r *clusterRunner) storedNodes(ctx context.Context) []cucm.Node {
	infos, err := r.deps.Sync.Store.Nodes(ctx, r.name())
	if err != nil {
		if ctx.Err() == nil {
			r.deps.Log.Error("stored topology unreadable", "cluster", r.name(), "error", err)
		}
		return nil
	}
	nodes := make([]cucm.Node, len(infos))
	for index, info := range infos {
		nodes[index] = cucm.Node{Name: info.Name, Usage: info.Usage}
	}
	return nodes
}

// startWorkers starts a worker for every new node and stops the workers of nodes that left the list.
// It returns the nodes it started.
func (r *clusterRunner) startWorkers(ctx context.Context, group *sync.WaitGroup, running map[string]context.CancelFunc, nodes []cucm.Node, failures chan<- error) []cucm.Node {
	var started []cucm.Node
	wanted := make(map[string]bool, len(nodes))
	for _, node := range nodes {
		wanted[node.Name] = true
		if _, alreadyRunning := running[node.Name]; alreadyRunning {
			continue
		}
		started = append(started, node)
		nodeCtx, cancel := context.WithCancel(ctx)
		running[node.Name] = cancel
		group.Go(func() {
			if err := r.superviseNode(nodeCtx, node); err != nil {
				select {
				case failures <- err:
				default:
				}
			}
		})
	}
	for name, cancel := range running {
		if !wanted[name] {
			cancel()
			delete(running, name)
		}
	}
	return started
}

// superviseNode runs a node worker and restarts it after a fault. Only a rejected login or a missing
// right is returned.
func (r *clusterRunner) superviseNode(ctx context.Context, node cucm.Node) error {
	for ctx.Err() == nil {
		err := guarded(r.deps.Log, func() error { return r.syncer.RunNode(ctx, node) })
		if err == nil || ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, cucm.ErrAuth) {
			return err
		}
		r.deps.Log.Error("node worker failed, restarting", "cluster", r.name(), "node", node.Name, "error", err)
		sleep(ctx, restartBackoff)
	}
	return nil
}

// guarded turns a panic into an error, so that a fault in one cluster cannot end the process. The
// stack goes to the log, because the error text stays short.
func guarded(log *slog.Logger, work func() error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			log.Error("panic recovered", "panic", fmt.Sprint(recovered), "stack", string(debug.Stack()))
			err = fmt.Errorf("panic: %v", recovered)
		}
	}()
	return work()
}

// sleep waits for d or until ctx ends.
func sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
