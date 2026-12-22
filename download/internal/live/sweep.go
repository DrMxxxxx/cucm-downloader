package live

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	// The reasons why a live file is removed.
	removeSealed     = "sealed"
	removeSuperseded = "superseded"
	removeIdle       = "idle"

	// reasonOrphan is the reason in the log of a file without a generation row that was removed.
	reasonOrphan = "orphan"
)

// SweepResult counts what one sweep did. Removed is the number of generation files removed,
// Orphans the number of files without a generation row that were removed, Failed the number of
// removals that failed, and Purged the number of state rows deleted.
type SweepResult struct {
	Removed int
	Orphans int
	Failed  int
	Purged  int64
}

// Sweep removes the live files that expired and the orphans, and purges old rows. Each
// removal happens under the lock of its entry, so none hits a file during an append.
//
// now is the time of the sweep.
//
// It returns the counts, and the failures of reading state or of purging, joined. A removal that
// fails is logged, counted in Failed, and tried again at the next sweep.
func (m *Mirror) Sweep(ctx context.Context, now time.Time) (SweepResult, error) {
	var result SweepResult
	generations, err := m.deps.Store.LiveGenerations(ctx)
	if err != nil {
		return result, fmt.Errorf("live: sweep: %w", err)
	}
	for _, generation := range generations {
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		if m.expired(generation, now) {
			m.removeExpired(ctx, generation, now, &result)
		}
	}
	orphanErr := m.removeOrphans(ctx, generations, now, &result)
	purged, purgeErr := m.deps.Store.PurgeLive(ctx, now.Add(-purgeAfter))
	result.Purged = purged
	return result, errors.Join(orphanErr, purgeErr)
}

// expired reports whether a generation reached the live_max_age of its cluster.
func (m *Mirror) expired(g state.LiveGenerationInfo, now time.Time) bool {
	return Expired(toGeneration(g.LiveGeneration), now, m.maxAge(g.Cluster))
}

// removeExpired removes one expired generation under the lock of its entry. A refresh may have
// appended to the current generation since the list was read, so the current generation is read
// again.
func (m *Mirror) removeExpired(ctx context.Context, g state.LiveGenerationInfo, now time.Time, result *SweepResult) {
	unlock := m.lock(g.LiveID)
	defer unlock()
	log := m.deps.Log.With("cluster", g.Cluster, "node", g.Node, "remote_path", g.RemotePath, "rel_path", g.RelPath)
	if g.Current && !m.stillExpired(ctx, g, now) {
		return
	}
	reason := removeReason(g)
	if err := m.removeFile(ctx, log, g.RelPath, g.Cluster, g.Node); err != nil {
		log.Error("live file not removed", "reason", reason, "error", err)
		result.Failed++
		return
	}
	if err := m.deps.Store.MarkLiveRemoved(ctx, g.ID, reason, now); err != nil {
		log.Error("live file not removed", "reason", reason, "error", err)
		result.Failed++
		return
	}
	log.Info("live file removed", "reason", reason)
	result.Removed++
}

// removeFile removes a live file and counts it when it ended with an incomplete line, which a failed
// or interrupted append leaves. The end is read before the removal and counted only after the
// removal succeeded, so a file whose removal fails is counted by the sweep that removes it. A file
// whose end cannot be read is removed and not counted, and if recording the counter fails after the
// removal, the count is lost and only logged. removeExpired holds the lock of the entry; an orphan has
// no entry and no lock.
func (m *Mirror) removeFile(ctx context.Context, log *slog.Logger, relPath, cluster, node string) error {
	unterminated, checkErr := m.deps.Files.LiveUnterminated(relPath)
	if checkErr != nil && !errors.Is(checkErr, fs.ErrNotExist) {
		log.Warn("live file end not checked", "error", checkErr)
	}
	if err := m.deps.Files.RemoveLive(relPath); err != nil {
		return err
	}
	if checkErr != nil || !unterminated {
		return nil
	}
	log.Warn("live file ended with an incomplete line")
	if err := m.deps.Store.RecordLiveCounter(ctx, cluster, node, state.CounterLiveIncomplete, 1, 0); err != nil {
		log.Error("live counter not recorded", "error", err)
	}
	return nil
}

// stillExpired reads the current generation of an entry again and checks that it is the same one and
// still expired.
func (m *Mirror) stillExpired(ctx context.Context, g state.LiveGenerationInfo, now time.Time) bool {
	entry, found, err := m.deps.Store.LiveEntryFor(ctx, g.Cluster, g.Node, g.RemotePath)
	if err != nil || !found || entry.Generation == nil || entry.Generation.ID != g.ID {
		return false
	}
	return Expired(toGeneration(*entry.Generation), now, m.maxAge(g.Cluster))
}

// removeReason says why a generation is removed: a newer generation exists, its entry is sealed, or
// it received nothing for live_max_age.
func removeReason(g state.LiveGenerationInfo) string {
	switch {
	case !g.Current:
		return removeSuperseded
	case g.Sealed:
		return removeSealed
	default:
		return removeIdle
	}
}

// removeOrphans removes the files below live/ that no generation row names and that were not
// modified for live_max_age of the cluster in their path (a crash after the file was created and
// before its state was committed).
func (m *Mirror) removeOrphans(ctx context.Context, generations []state.LiveGenerationInfo, now time.Time, result *SweepResult) error {
	files, err := m.deps.Files.ListLive()
	if err != nil {
		return fmt.Errorf("live: sweep: %w", err)
	}
	named := make(map[string]bool, len(generations))
	for _, generation := range generations {
		named[generation.RelPath] = true
	}
	for _, file := range files {
		if named[file.RelPath] {
			continue
		}
		m.removeOrphan(ctx, file, now, result)
	}
	return nil
}

// removeOrphan removes one orphan if it is old enough. A path that is no valid live path is left
// alone and reported once.
func (m *Mirror) removeOrphan(ctx context.Context, file spool.LiveFile, now time.Time, result *SweepResult) {
	cluster, node, valid := spool.SplitLivePath(file.RelPath)
	if !valid {
		m.reportInvalidPath(file.RelPath)
		return
	}
	if now.Sub(file.Modified) <= m.maxAge(cluster) {
		return
	}
	log := m.deps.Log.With("cluster", cluster, "node", node, "rel_path", file.RelPath)
	if err := m.removeFile(ctx, log, file.RelPath, cluster, node); err != nil {
		log.Error("live file not removed", "reason", reasonOrphan, "error", err)
		result.Failed++
		return
	}
	result.Orphans++
	log.Warn("live orphan removed")
	if err := m.deps.Store.RecordLiveCounter(ctx, cluster, node, state.CounterLiveOrphan, 1, 0); err != nil {
		log.Error("live counter not recorded", "error", err)
	}
}

// reportInvalidPath logs a path below live/ that has no cluster, node and service, once.
func (m *Mirror) reportInvalidPath(relPath string) {
	m.mu.Lock()
	seen := m.reported[relPath]
	m.reported[relPath] = true
	m.mu.Unlock()
	if !seen {
		m.deps.Log.Error("path below live is not a live path, left alone", "rel_path", relPath)
	}
}
