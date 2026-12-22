package logsync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/errkind"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// list runs one listing of a service and records what it found. A remote failure is recorded and
// retried later. Only a rejected login or a missing right and a cancelled context are returned.
func (n *nodeRun) list(ctx context.Context, service config.Service, now time.Time) error {
	cluster := n.syncer.cluster
	store := n.syncer.deps.Store
	progress, err := store.ListingState(ctx, cluster.Name, n.node, service.Name)
	if err != nil {
		return n.storeFailure(ctx, "listing state", err, service.Name, now)
	}
	full := progress.FullAt.IsZero() || now.Sub(progress.FullAt) >= cluster.ReconcileInterval
	files, err := n.syncer.deps.Remote.SelectLogFiles(ctx, n.node, service.Name, listingWindow(progress, full, cluster, now))
	if err != nil {
		return n.remoteFailure(ctx, err, service.Name, now)
	}
	plan := Plan(PlanInput{
		Cluster: cluster.Name, Node: n.node, Service: service, Listed: files, Previous: n.observed[service.Name], Now: now,
	})
	result, step, err := n.recordPlan(ctx, service, plan, full, now)
	if err != nil {
		return n.storeFailure(ctx, step, err, service.Name, now)
	}
	n.rememberObservations(service.Name, plan.Observed, full)
	next := state.Listing{WindowEnd: now, ListedAt: now}
	if full {
		next.FullAt = now
	}
	if err := store.RecordListing(ctx, cluster.Name, n.node, service.Name, next); err != nil {
		return n.storeFailure(ctx, "record listing", err, service.Name, now)
	}
	n.nextListing[service.Name] = now.Add(service.ListInterval)
	delete(n.failures, service.Name)
	n.syncer.deps.Log.Debug("listing done", "cluster", cluster.Name, "node", n.node, "service", service.Name,
		"listed", len(files), "new", result.New, "superseded", result.Superseded, "renamed", result.Renamed,
		"excluded", plan.Excluded, "live", len(plan.Live), "successors", len(plan.Successors),
		"active", plan.Active, "full", full)
	return n.afterListing(ctx, plan, full, now)
}

// recordPlan records what a plan found: the files for logs/, with the successor candidates that
// are not absorbed, and the active live files. On error it also returns the step that failed.
func (n *nodeRun) recordPlan(ctx context.Context, service config.Service, plan PlanResult, full bool, now time.Time) (state.DiscoverResult, string, error) {
	discover, err := n.routeSuccessors(ctx, service, plan, full, now)
	if err != nil {
		return state.DiscoverResult{}, "route successors", err
	}
	result, err := n.syncer.deps.Store.Discover(ctx, discover, full, now)
	if err != nil {
		return state.DiscoverResult{}, "discover", err
	}
	if err := n.recordLive(ctx, service, plan, full, now); err != nil {
		return state.DiscoverResult{}, "discover live", err
	}
	return result, "", nil
}

// listingWindow returns the time window of a regular listing, or nil for a full one. The
// window starts before the end of the previous one, and never reaches back further than max_lookback.
func listingWindow(progress state.Listing, full bool, cluster config.Cluster, now time.Time) *cucm.TimeWindow {
	if full {
		return nil
	}
	from := progress.WindowEnd.Add(-windowOverlap)
	if earliest := now.Add(-cluster.MaxLookback); from.Before(earliest) {
		from = earliest
	}
	return &cucm.TimeWindow{From: from, To: now}
}

// rememberObservations keeps what the listing showed of class Other files. A regular listing only
// adds to the memory, because it does not show files outside its window.
func (n *nodeRun) rememberObservations(service string, observed map[string]Observation, full bool) {
	if full || n.observed[service] == nil {
		n.observed[service] = observed
		return
	}
	maps.Copy(n.observed[service], observed)
}

// afterListing records that the node answered and updates the SDL gaps.
func (n *nodeRun) afterListing(ctx context.Context, plan PlanResult, full bool, now time.Time) error {
	cluster := n.syncer.cluster
	err := n.syncer.deps.Store.RecordNodeStatus(ctx, cluster.Name, n.node, true, nil, now)
	if err != nil {
		return n.storeFailure(ctx, "node status", err, "", now)
	}
	if len(plan.Sequence) == 0 {
		return nil
	}
	if err := n.updateSDL(ctx, plan.Sequence, full, now); err != nil {
		return n.storeFailure(ctx, "sdl state", err, "", now)
	}
	return nil
}

// remoteFailure handles an error of the CUCM client during a listing.
func (n *nodeRun) remoteFailure(ctx context.Context, err error, service string, now time.Time) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// An access rejection says nothing about the node: the cluster pause is the signal, and
	// the node keeps its last recorded state.
	kind := errkind.Of(err)
	if kind == errkind.Auth {
		return err
	}
	cluster := n.syncer.cluster.Name
	log := n.syncer.deps.Log
	n.retryListing(service, now, !errors.Is(err, cucm.ErrThrottled))
	if recordErr := n.syncer.deps.Store.RecordNodeStatus(ctx, cluster, n.node, false, err, now); recordErr != nil {
		log.Error("node status not recorded", "cluster", cluster, "node", n.node, "error", recordErr)
	}
	switch kind {
	case errkind.NodeFault:
		n.penalise(now)
		log.Warn("listing failed", "cluster", cluster, "node", n.node, "service", service, "error", err)
	default:
		log.Error("listing failed", "cluster", cluster, "node", n.node, "service", service, "error", err)
	}
	return nil
}

// retryListing schedules the next try of a failed listing. A throttle signal keeps a fixed wait,
// because the node limit already protects the node. Any other failure doubles the wait with every
// repeat, up to listingRetryMax, so that a broken node or database is not asked at a fixed rate.
func (n *nodeRun) retryListing(service string, now time.Time, growing bool) {
	delay := listingRetry
	if growing {
		strikes := n.failures[service]
		n.failures[service] = strikes + 1
		delay = growingDelay(listingRetry, listingRetryMax, strikes)
	}
	n.nextListing[service] = now.Add(delay)
}

// storeFailure logs a database error and retries the listing later. The service stays as it is.
func (n *nodeRun) storeFailure(ctx context.Context, what string, err error, service string, now time.Time) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if service != "" {
		n.retryListing(service, now, true)
	}
	n.syncer.deps.Log.Error("state update failed", "cluster", n.syncer.cluster.Name, "node", n.node, "step", what, "error", err)
	return nil
}

// sdlRun is the SDL gap state of a node worker, loaded on first use.
type sdlRun struct {
	gaps    GapState
	horizon time.Duration
	since   time.Time
	added   int
}

func (n *nodeRun) loadSDL(ctx context.Context) error {
	if n.sdl != nil {
		return nil
	}
	saved, err := n.syncer.deps.Store.LoadSDL(ctx, n.syncer.cluster.Name, n.node)
	if err != nil {
		return err
	}
	run := &sdlRun{horizon: saved.Horizon}
	if len(saved.Gaps) > 0 {
		if err := json.Unmarshal(saved.Gaps, &run.gaps); err != nil {
			return fmt.Errorf("stored sdl state: %w", err)
		}
	}
	n.sdl = run
	return nil
}

// updateSDL applies a listing to the gap detection, logs what changed, and saves the result.
func (n *nodeRun) updateSDL(ctx context.Context, records []SequenceRecord, full bool, now time.Time) error {
	if err := n.loadSDL(ctx); err != nil {
		return err
	}
	sdl := n.sdl
	next := FindGaps(records, full, sdl.gaps)
	n.logSDLChanges(sdl.gaps, next)
	sdl.added += next.Added
	if full {
		n.measureHorizon(len(records), now)
	}
	encoded, err := json.Marshal(next)
	if err != nil {
		return err
	}
	suspected, confirmed := next.Counts()
	err = n.syncer.deps.Store.SaveSDL(ctx, n.syncer.cluster.Name, n.node, state.SDLState{
		Gaps: encoded, Suspected: suspected, Confirmed: confirmed, Horizon: sdl.horizon,
	})
	if err == nil {
		sdl.gaps = next
	}
	return err
}

// measureHorizon updates the overwrite horizon from a full listing. The first full listing only
// starts the measurement.
func (n *nodeRun) measureHorizon(filesKept int, now time.Time) {
	sdl := n.sdl
	if !sdl.since.IsZero() {
		sdl.horizon = Horizon(filesKept, sdl.added, now.Sub(sdl.since), sdl.horizon)
	}
	sdl.since = now
	sdl.added = 0
}

func (n *nodeRun) logSDLChanges(prev, next GapState) {
	log := n.syncer.deps.Log
	cluster := n.syncer.cluster.Name
	for stream, state := range next.Streams {
		if before, known := prev.Streams[stream]; known && before.Round != state.Round {
			log.Info("sdl round changed", "cluster", cluster, "node", n.node, "stream", stream, "round", state.Round)
		}
	}
	if next.Aged > 0 {
		log.Info("sdl gaps of old rounds aged out", "cluster", cluster, "node", n.node, "numbers", next.Aged)
	}
	if next.Dropped > 0 {
		log.Warn("sdl gap list full, oldest entries dropped", "cluster", cluster, "node", n.node, "entries", next.Dropped)
	}
	for _, gap := range next.Fresh {
		attrs := []any{"cluster", cluster, "node", n.node, "stream", gap.Stream, "from", gap.From, "to", gap.To}
		switch gap.Status {
		case GapConfirmed:
			log.Error("sdl gap confirmed", attrs...)
		case GapSuspected:
			log.Warn("sdl gap suspected", attrs...)
		case GapResolved:
			log.Info("sdl gap resolved", attrs...)
		}
	}
}
