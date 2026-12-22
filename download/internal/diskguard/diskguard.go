// Package diskguard decides whether downloads must pause because of low disk space. A full disk
// must be survivable: the service pauses and resumes by itself, and it never exits.
package diskguard

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// Level is the outcome of a disk check.
type Level string

// The disk levels.
const (
	LevelOK    Level = "ok"
	LevelWarn  Level = "warn"
	LevelPause Level = "pause"

	levelUnknown Level = ""
)

// Thresholds holds the free-space limits in bytes.
type Thresholds struct {
	WarnBelow  uint64
	PauseBelow uint64
}

// Evaluate classifies free space. A value equal to a threshold is not below it.
//
// free is the free space and t the thresholds, both in bytes.
//
// It returns LevelPause below PauseBelow, LevelWarn below WarnBelow, and LevelOK otherwise.
func Evaluate(free uint64, t Thresholds) Level {
	switch {
	case free < t.PauseBelow:
		return LevelPause
	case free < t.WarnBelow:
		return LevelWarn
	default:
		return LevelOK
	}
}

// Recorder stores the result of each check.
type Recorder interface {
	RecordDisk(ctx context.Context, d state.DiskStatus) error
}

// Guard tracks the disk level. It starts paused, because without a reading nothing is known about
// the disk.
type Guard struct {
	free       func() (uint64, error)
	thresholds Thresholds
	recorder   Recorder
	log        *slog.Logger

	mu       sync.Mutex
	hold     string
	level    Level
	since    time.Time
	lastFree uint64

	// recorded is the last status the recorder stored, valid once hasRecorded is set.
	recorded    state.DiskStatus
	hasRecorded bool
}

// New returns a guard that is paused until its first reading.
//
// free reads the free bytes, t holds the thresholds, rec stores every check, and log receives each
// level change. None of them may be nil.
func New(free func() (uint64, error), t Thresholds, rec Recorder, log *slog.Logger) *Guard {
	return &Guard{free: free, thresholds: t, recorder: rec, log: log, level: levelUnknown}
}

// Check takes a reading and records it, unless the status equals the one recorded last. A caller
// that checks several times with the same now therefore writes once.
//
// ctx is passed to the recorder, and now is the time of the check.
//
// It returns the new level. A failed reading means LevelPause, and the error is recorded and
// returned, so the next good reading decides again. A hold set by Hold also means LevelPause and
// its reason is recorded as the error text. A failure to record is returned as well, and it does
// not change the level. The next Check then records again.
func (g *Guard) Check(ctx context.Context, now time.Time) (Level, error) {
	free, readErr := g.free()
	status := state.DiskStatus{CheckedAt: now}
	level := LevelPause
	if readErr == nil {
		level = Evaluate(free, g.thresholds)
		status.FreeBytes = free
	} else {
		readErr = fmt.Errorf("diskguard: read free space: %w", readErr)
		status.Error = readErr.Error()
	}
	if reason := g.holdReason(); reason != "" {
		level = LevelPause
		status.Error = reason
	}
	status.Level = string(level)
	status.Since = g.advance(level, status.FreeBytes, readErr, now)
	return level, errors.Join(readErr, g.record(ctx, status))
}

// record stores the status unless it equals the one stored last. A failed store leaves the
// remembered status alone, so the next call tries again.
func (g *Guard) record(ctx context.Context, status state.DiskStatus) error {
	if g.alreadyRecorded(status) {
		return nil
	}
	if err := g.recorder.RecordDisk(ctx, status); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.recorded, g.hasRecorded = status, true
	return nil
}

func (g *Guard) alreadyRecorded(status state.DiskStatus) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	last := g.recorded
	return g.hasRecorded && last.Level == status.Level && last.FreeBytes == status.FreeBytes &&
		last.Error == status.Error && last.Since.Equal(status.Since) && last.CheckedAt.Equal(status.CheckedAt)
}

// Hold keeps the guard in pause for a reason other than disk space, such as a data volume that
// cannot be verified. An empty reason releases the hold. It takes effect with the next Check. It
// is safe for concurrent use.
func (g *Guard) Hold(reason string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.hold = reason
}

func (g *Guard) holdReason() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.hold
}

// Paused reports whether downloads must wait. It is safe for concurrent use.
func (g *Guard) Paused() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.level == levelUnknown || g.level == LevelPause
}

// LastFree returns the free bytes of the latest good reading, or 0 before the first one. It is
// safe for concurrent use.
func (g *Guard) LastFree() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.lastFree
}

// advance applies the new level and returns the time since which it holds.
func (g *Guard) advance(level Level, free uint64, readErr error, now time.Time) time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	if readErr == nil {
		g.lastFree = free
	}
	if level != g.level {
		g.level = level
		g.since = now
		g.logChange(level, free, readErr)
	}
	return g.since
}

// logChange runs with g.mu held.
func (g *Guard) logChange(level Level, free uint64, readErr error) {
	switch {
	case g.hold != "":
		g.log.Error("downloads paused", "reason", g.hold)
	case readErr != nil:
		g.log.Error("free disk space unknown, downloads paused", "error", readErr)
	case level == LevelPause:
		g.log.Error("disk space low, downloads paused", "free_bytes", free)
	case level == LevelWarn:
		g.log.Warn("disk space getting low", "free_bytes", free)
	default:
		g.log.Info("disk space ok", "free_bytes", free)
	}
}
