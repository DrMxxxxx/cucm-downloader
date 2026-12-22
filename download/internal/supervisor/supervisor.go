// Package supervisor runs the maintenance loop of the service: disk checks, retention sweeps,
// optional emergency eviction and the heartbeat.
package supervisor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/diskguard"
	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
	"github.com/drmxxxxx/cucm-downloader/download/internal/retention"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	stepInterval  = 30 * time.Second
	beatInterval  = 30 * time.Second
	sweepInterval = time.Minute

	// evictMarginDivisor sets the eviction target 10 percent above PauseBelow, so that the level
	// does not flip back to pause with the next file.
	evictMarginDivisor = 10
)

// Store is the part of the state store the loop needs.
type Store interface {
	Heartbeat(ctx context.Context, now time.Time) error
	RecordSweep(ctx context.Context, w state.SweepStatus) error
}

// DiskGuard takes disk readings.
type DiskGuard interface {
	Check(ctx context.Context, now time.Time) (diskguard.Level, error)
	LastFree() uint64
	Hold(reason string)
	// Paused reports whether downloads must wait.
	Paused() bool
}

// Sweeper runs retention sweeps and emergency evictions.
type Sweeper interface {
	Sweep(ctx context.Context, now time.Time) (retention.Result, error)
	EvictOldest(ctx context.Context, now time.Time, needBytes uint64) (retention.Result, error)
}

// CaptureCleaner removes the incident captures that passed their maximum age.
type CaptureCleaner interface {
	RemoveExpired(now time.Time) error
}

// LiveSweeper removes the live files that expired and the orphans below live/.
type LiveSweeper interface {
	Sweep(ctx context.Context, now time.Time) (live.SweepResult, error)
}

// Deps holds what the loop works with. Store, Guard, Sweeper, Now and Log must not be nil, and Now
// must be safe for concurrent use. EmergencyEvict allows deleting unread files when the disk is in
// pause, and PauseBelow is the pause threshold in bytes.
type Deps struct {
	Store          Store
	Guard          DiskGuard
	Sweeper        Sweeper
	EmergencyEvict bool
	PauseBelow     uint64
	Now            func() time.Time
	Log            *slog.Logger
	// Sync is optional. Without it the service only maintains the buffer.
	Sync *SyncDeps
	// Captures is optional. Without it the service removes no captures.
	Captures CaptureCleaner
	// Live is optional. Without it the service removes no live files.
	Live LiveSweeper
}

// Service is the state of the maintenance loop. Step must not run concurrently with itself, while
// Beat may run beside it.
type Service struct {
	deps      Deps
	lastSweep time.Time
	status    state.SweepStatus
	// volumeVerified is false until a sweep has verified the data volume, and again while
	// the volume is unverified. The first Step checks the disk before it sweeps, which would lift
	// the start pause of the guard too early.
	volumeVerified atomic.Bool
}

// New returns a service whose first Step runs a sweep.
//
// d holds the dependencies.
func New(d Deps) *Service {
	return &Service{deps: d}
}

// Step runs one round of maintenance. Retention also runs while the disk is paused, because it is
// what frees the space. Unless EmergencyEvict is set, a paused disk stays paused and nothing unread
// is deleted to resolve it.
//
// ctx is passed on, and now is the time of the round. It is a parameter so that tests need no
// sleeping.
//
// It returns every failure of the round, joined. A failure does not skip the remaining work.
func (s *Service) Step(ctx context.Context, now time.Time) error {
	level, diskErr := s.checkDisk(ctx, now)
	failures := []error{diskErr}
	ran := false
	if s.sweepDue(now) {
		ran = true
		failures = append(failures, s.sweep(ctx, now))
		if s.deps.Captures != nil {
			failures = append(failures, s.deps.Captures.RemoveExpired(now))
		}
		failures = append(failures, s.sweepLive(ctx, now))
		// The sweep may have freed space, and eviction must not act on the older reading.
		level, diskErr = s.checkDisk(ctx, now)
		failures = append(failures, diskErr)
	}
	if s.evictionAllowed(level, diskErr) {
		ran = true
		failures = append(failures, s.evict(ctx, now))
		_, err := s.checkDisk(ctx, now)
		failures = append(failures, err)
	}
	if ran {
		if err := s.deps.Store.RecordSweep(ctx, s.status); err != nil {
			failures = append(failures, fmt.Errorf("supervisor: %w", err))
		}
	}
	return errors.Join(failures...)
}

// Beat records that the service is alive. It runs apart from Step, so that a long sweep cannot
// fail the health check.
//
// ctx is passed on, and now is the time of the beat.
//
// It returns a database error, if any.
func (s *Service) Beat(ctx context.Context, now time.Time) error {
	if err := s.deps.Store.Heartbeat(ctx, now); err != nil {
		return fmt.Errorf("supervisor: %w", err)
	}
	return nil
}

func (s *Service) sweepDue(now time.Time) bool {
	return s.lastSweep.IsZero() || now.Sub(s.lastSweep) >= sweepInterval
}

func (s *Service) checkDisk(ctx context.Context, now time.Time) (diskguard.Level, error) {
	level, err := s.deps.Guard.Check(ctx, now)
	if err != nil {
		return level, fmt.Errorf("supervisor: disk check: %w", err)
	}
	return level, nil
}

// evictionAllowed needs a clean disk check: a failed reading also means pause, and unread data must
// not be deleted on a reading nobody can trust.
func (s *Service) evictionAllowed(level diskguard.Level, diskErr error) bool {
	return s.deps.EmergencyEvict && level == diskguard.LevelPause && diskErr == nil
}

func (s *Service) sweep(ctx context.Context, now time.Time) error {
	s.lastSweep = now
	s.status = state.SweepStatus{At: now}
	result, err := s.deps.Sweeper.Sweep(ctx, now)
	s.addResult(result, err)
	s.holdForVolume(err)
	if err != nil {
		return fmt.Errorf("supervisor: sweep: %w", err)
	}
	return nil
}

// sweepLive removes expired live files. It waits for a verified data volume, so that the files of a
// volume that is not mounted are not recorded as removed.
func (s *Service) sweepLive(ctx context.Context, now time.Time) error {
	if s.deps.Live == nil || !s.volumeVerified.Load() {
		return nil
	}
	if _, err := s.deps.Live.Sweep(ctx, now); err != nil {
		return fmt.Errorf("supervisor: live sweep: %w", err)
	}
	return nil
}

// holdForVolume pauses downloads while the data volume is unverified and releases them once a
// check passes. The next step sweeps again at once, so that a repaired volume resumes quickly.
func (s *Service) holdForVolume(err error) {
	s.volumeVerified.Store(!errors.Is(err, retention.ErrVolumeUnverified))
	if errors.Is(err, retention.ErrVolumeUnverified) {
		s.deps.Guard.Hold(err.Error())
		s.lastSweep = time.Time{}
		return
	}
	s.deps.Guard.Hold("")
}

func (s *Service) evict(ctx context.Context, now time.Time) error {
	result, err := s.deps.Sweeper.EvictOldest(ctx, now, s.bytesToFree())
	s.addResult(result, err)
	s.holdForVolume(err)
	if err != nil {
		return fmt.Errorf("supervisor: evict: %w", err)
	}
	return nil
}

// addResult adds to the status of the latest sweep, so that evictions between two sweeps are
// counted and a sweep error stays visible until the next sweep.
func (s *Service) addResult(result retention.Result, err error) {
	s.status.Ingested += result.Ingested
	s.status.Evicted += result.Evicted
	s.status.Failed += result.Failed
	s.status.PurgedRows += result.PurgedRows
	s.status.PrunedDirs += result.PrunedDirs
	if err != nil {
		s.status.Error = cmp.Or(s.status.Error, err.Error())
	}
}

func (s *Service) bytesToFree() uint64 {
	target := s.deps.PauseBelow + s.deps.PauseBelow/evictMarginDivisor
	if target < s.deps.PauseBelow {
		target = math.MaxUint64
	}
	return target - min(target, s.deps.Guard.LastFree())
}

// Run steps at once and then every 30 seconds until ctx is cancelled. A separate goroutine beats on
// its own 30-second ticker. With Deps.Sync set, it also runs one worker tree per cluster and the
// metrics event. Failures are logged and do not stop any of them.
//
// ctx ends the loop, and d holds the dependencies.
//
// It returns nil on cancellation, which is the normal way to stop, after all have ended.
func Run(ctx context.Context, d Deps) error {
	service := New(d)
	var workers sync.WaitGroup
	workers.Go(func() {
		service.repeat(ctx, beatInterval, "heartbeat failed", func() error {
			return service.Beat(ctx, d.Now())
		})
	})
	if d.Sync != nil {
		service.startSync(ctx, &workers)
	}
	service.repeat(ctx, stepInterval, "maintenance step failed", func() error {
		return service.Step(ctx, d.Now())
	})
	workers.Wait()
	return nil
}

// repeat runs work at once and then on every tick until ctx is cancelled.
func (s *Service) repeat(ctx context.Context, interval time.Duration, failure string, work func() error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		err := work()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			s.deps.Log.Error(failure, "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
