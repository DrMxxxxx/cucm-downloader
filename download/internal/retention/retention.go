// Package retention keeps the local buffer in step with the Elastic Agent. A stored file that is
// gone was read by the Agent. A file that stays past its maximum age is evicted, which deletes
// unread data, so every eviction and every failure is reported.
package retention

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	pageSize = 1000

	// purgeAfter keeps finished rows long enough to stop a file CUCM still lists from being
	// fetched again.
	purgeAfter = 14 * 24 * time.Hour
)

// ErrSweepIncomplete reports that at least one file could not be handled.
var ErrSweepIncomplete = errors.New("retention sweep incomplete")

// pastMaxAge reports whether a file is due: its StoredAt is strictly before now minus its maximum age.
func pastMaxAge(ages config.MaxAges, file state.StoredFile, now time.Time) bool {
	return file.StoredAt.Before(now.Add(-ages.For(file.Key.Cluster)))
}

// Result counts the outcome of one sweep or eviction.
type Result struct {
	Ingested   int
	Evicted    int
	Failed     int
	PrunedDirs int
	PurgedRows int64
}

// Store is the part of the state store a sweep needs.
type Store interface {
	StoredPage(ctx context.Context, afterID int64, limit int) ([]state.StoredFile, error)
	OldestStored(ctx context.Context, limit int) ([]state.StoredFile, error)
	OtherStoredRefs(ctx context.Context, relPath string, id int64) (int, error)
	MarkIngested(ctx context.Context, id int64, now time.Time) error
	MarkEvicting(ctx context.Context, id int64, reason string) error
	MarkEvictingAll(ctx context.Context, ids []int64, reason string) ([]error, error)
	MarkEvicted(ctx context.Context, id int64, now time.Time) error
	PurgeRows(ctx context.Context, cutoff time.Time) (int64, error)
	VolumeID(ctx context.Context) (string, error)
	SetVolumeID(ctx context.Context, id string) error
	HoldsFiles(ctx context.Context) (bool, error)
}

// Files is the part of the spool a sweep needs.
type Files interface {
	ReadVolumeID() (string, error)
	CreateVolumeID() (string, error)
	Exists(relPath string) (bool, error)
	Remove(relPath string) error
	PruneEmptyDays(now time.Time) (int, error)
}

// Sweeper reconciles the buffer with the state store.
type Sweeper struct {
	store Store
	files Files
	ages  config.MaxAges
	log   *slog.Logger
}

// NewSweeper returns a sweeper.
//
// st holds the file rows, files is the buffer, ages gives the maximum age of each cluster, and
// log receives every eviction and failure. None of them may be nil. ages.Default must be
// positive, otherwise NewSweeper panics: a zero default would treat every file as expired, and a
// validated configuration never yields one.
func NewSweeper(st Store, files Files, ages config.MaxAges, log *slog.Logger) *Sweeper {
	if ages.Default <= 0 {
		panic("retention.NewSweeper: ages.Default must be positive")
	}
	return &Sweeper{store: st, files: files, ages: ages, log: log}
}

// Sweep checks every stored file: one that is gone becomes ingested, and one past its maximum age
// is evicted. Afterwards it purges old rows and prunes empty day folders.
//
// ctx stops the sweep between files, and now is the reference time.
//
// It returns the counts so far, even on error. If a file could not be handled the error wraps
// ErrSweepIncomplete, and its row stays open for the next sweep. A failure of the store or a
// cancelled context ends the sweep early, and the error says so. If the data volume cannot be
// verified, the error wraps ErrVolumeUnverified and nothing was touched.
func (s *Sweeper) Sweep(ctx context.Context, now time.Time) (Result, error) {
	var result Result
	if err := s.verifyVolume(ctx); err != nil {
		return result, err
	}
	err := s.checkStored(ctx, now, &result)
	if err == nil {
		err = s.cleanUp(ctx, now, &result)
	}
	return result, withIncomplete(err, result)
}

// EvictOldest deletes unread files, oldest first, to free disk space. It handles one batch per
// call, so it cannot loop endlessly. The caller measures the disk and calls again if needed.
//
// ctx stops the eviction between chunks of files, now is the reference time, and needBytes is the
// amount of file sizes to free. A row sharing its file with another row frees nothing.
//
// It returns the counts so far, even on error, with the same errors as Sweep.
func (s *Sweeper) EvictOldest(ctx context.Context, now time.Time, needBytes uint64) (Result, error) {
	var result Result
	if err := s.verifyVolume(ctx); err != nil {
		return result, err
	}
	batch, err := s.store.OldestStored(ctx, pageSize)
	if err != nil {
		return result, fmt.Errorf("retention: %w", err)
	}
	var freed uint64
	removed := map[string]bool{}
	rest := batch
	for freed < needBytes && len(rest) > 0 {
		if err := ctx.Err(); err != nil {
			return result, withIncomplete(fmt.Errorf("retention: %w", err), result)
		}
		chunk := evictionChunk(rest, needBytes-freed)
		rest = rest[len(chunk):]
		freed += s.evictChunk(ctx, chunk, now, removed, &result)
	}
	return result, withIncomplete(nil, result)
}

// evictionChunk returns the longest prefix of files that the eviction would take anyway: a file
// belongs to it while the files before it free less than remaining bytes. A file frees at most its
// size, so no file of the chunk is one the eviction could skip. At least one file is returned for
// a non-empty list.
func evictionChunk(files []state.StoredFile, remaining uint64) []state.StoredFile {
	var before uint64
	for i, file := range files {
		if before >= remaining {
			return files[:i]
		}
		before += uint64(file.Size)
	}
	return files
}

// evictChunk records the intent for all files of the chunk with one commit, then deletes them one
// by one, so the order evicting, delete, evicted holds for every file. It returns the bytes the
// chunk freed. removed holds the files this eviction already deleted: a second row of the same file
// frees nothing.
func (s *Sweeper) evictChunk(ctx context.Context, chunk []state.StoredFile, now time.Time, removed map[string]bool, result *Result) uint64 {
	ids := make([]int64, len(chunk))
	for i, file := range chunk {
		ids[i] = file.ID
	}
	failures, err := s.store.MarkEvictingAll(ctx, ids, state.EvictBufferFull)
	var freed uint64
	for i, file := range chunk {
		switch {
		case err != nil:
			s.fail(file, err, result)
		case failures[i] != nil:
			s.fail(file, failures[i], result)
		default:
			file.EvictReason = state.EvictBufferFull
			freed += freedOnce(s.finishEviction(ctx, file, now, result), file.RelPath, removed)
		}
	}
	return freed
}

// freedOnce returns 0 for a file that an earlier row of the same eviction already deleted.
func freedOnce(freed uint64, relPath string, removed map[string]bool) uint64 {
	if freed == 0 {
		return 0
	}
	if removed[relPath] {
		return 0
	}
	removed[relPath] = true
	return freed
}

func withIncomplete(err error, result Result) error {
	if result.Failed == 0 {
		return err
	}
	return errors.Join(err, fmt.Errorf("%w: %d files failed", ErrSweepIncomplete, result.Failed))
}

// checkStored pages by ID, so rows that stay stored after a failure cannot cause an endless loop.
func (s *Sweeper) checkStored(ctx context.Context, now time.Time, result *Result) error {
	var afterID int64
	for {
		page, err := s.store.StoredPage(ctx, afterID, pageSize)
		if err != nil {
			return fmt.Errorf("retention: %w", err)
		}
		if len(page) == 0 {
			return nil
		}
		for _, file := range page {
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("retention: %w", err)
			}
			s.checkFile(ctx, file, now, result)
		}
		afterID = page[len(page)-1].ID
	}
}

func (s *Sweeper) checkFile(ctx context.Context, file state.StoredFile, now time.Time, result *Result) {
	if file.EvictReason != "" {
		// An earlier eviction did not finish. The file may be gone, but it was never read.
		s.finishEviction(ctx, file, now, result)
		return
	}
	exists, err := s.files.Exists(file.RelPath)
	switch {
	case err != nil:
		s.fail(file, err, result)
	case !exists:
		s.markIngested(ctx, file, now, result)
	case pastMaxAge(s.ages, file, now):
		s.evict(ctx, file, state.EvictMaxAge, now, result)
	}
}

func (s *Sweeper) markIngested(ctx context.Context, file state.StoredFile, now time.Time, result *Result) {
	if err := s.store.MarkIngested(ctx, file.ID, now); err != nil {
		s.fail(file, err, result)
		return
	}
	result.Ingested++
}

// evict records the intent first, so that no later failure can turn deleted, unread data into an
// ingested row. It returns the bytes this row no longer occupies.
func (s *Sweeper) evict(ctx context.Context, file state.StoredFile, reason string, now time.Time, result *Result) uint64 {
	if err := s.store.MarkEvicting(ctx, file.ID, reason); err != nil {
		s.fail(file, err, result)
		return 0
	}
	file.EvictReason = reason
	return s.finishEviction(ctx, file, now, result)
}

// finishEviction deletes the file of an evicting row and closes the row as evicted. A file that is
// already gone counts as evicted, never as ingested. If the delete fails, the row stays evicting
// and the next sweep tries again. A file the Agent removed first counts as freed, because a low
// estimate only costs another call, while a high one deletes more unread data.
func (s *Sweeper) finishEviction(ctx context.Context, file state.StoredFile, now time.Time, result *Result) uint64 {
	references, err := s.store.OtherStoredRefs(ctx, file.RelPath, file.ID)
	if err != nil {
		s.fail(file, err, result)
		return 0
	}
	var freed uint64
	if references == 0 {
		if err := s.files.Remove(file.RelPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
			s.fail(file, err, result)
			return 0
		}
		freed = uint64(file.Size)
	}
	if err := s.store.MarkEvicted(ctx, file.ID, now); err != nil {
		s.fail(file, err, result)
		return freed
	}
	// Logged once, after the fact. Until then the evicting row is the record of the loss.
	s.log.Error("unread file evicted", "path", file.RelPath, "reason", file.EvictReason)
	result.Evicted++
	return freed
}

func (s *Sweeper) cleanUp(ctx context.Context, now time.Time, result *Result) error {
	purged, purgeErr := s.store.PurgeRows(ctx, now.Add(-purgeAfter))
	if purgeErr != nil {
		purgeErr = fmt.Errorf("retention: %w", purgeErr)
	}
	result.PurgedRows = purged
	pruned, pruneErr := s.files.PruneEmptyDays(now)
	if pruneErr != nil {
		pruneErr = fmt.Errorf("retention: %w", pruneErr)
	}
	result.PrunedDirs = pruned
	return errors.Join(purgeErr, pruneErr)
}

func (s *Sweeper) fail(file state.StoredFile, err error, result *Result) {
	s.log.Error("stored file not handled", "path", file.RelPath, "error", err)
	result.Failed++
}
