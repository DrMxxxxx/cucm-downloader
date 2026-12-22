package diskguard_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/diskguard"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// Thresholds of the tests: warn below 500, pause below 100 (bytes, to keep the numbers small).
var (
	limits = diskguard.Thresholds{WarnBelow: 500, PauseBelow: 100}
	t0     = time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)
	ctx    = context.Background()
)

type recorder struct {
	mu       sync.Mutex
	statuses []state.DiskStatus
	err      error
}

func (r *recorder) RecordDisk(_ context.Context, d state.DiskStatus) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statuses = append(r.statuses, d)
	return r.err
}

func (r *recorder) last(t *testing.T) state.DiskStatus {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.statuses) == 0 {
		t.Fatal("nothing recorded")
	}
	return r.statuses[len(r.statuses)-1]
}

// disk is a scripted free-space reading.
type disk struct {
	mu   sync.Mutex
	free uint64
	err  error
}

func (d *disk) set(free uint64, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.free, d.err = free, err
}

func (d *disk) read() (uint64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.free, d.err
}

func newGuard(free uint64) (*diskguard.Guard, *disk, *recorder) {
	reading := &disk{free: free}
	rec := &recorder{}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	return diskguard.New(reading.read, limits, rec, log), reading, rec
}

func TestEvaluate_Thresholds_EqualIsNotBelow(t *testing.T) {
	// Catches: an off-by-one at either threshold (n-1, n, n+1), a swapped pair of levels, and a
	// wrong result for 0 and for the largest value.
	cases := []struct {
		free uint64
		want diskguard.Level
	}{
		{0, diskguard.LevelPause},
		{99, diskguard.LevelPause},
		{100, diskguard.LevelWarn},
		{101, diskguard.LevelWarn},
		{499, diskguard.LevelWarn},
		{500, diskguard.LevelOK},
		{501, diskguard.LevelOK},
		{math.MaxUint64, diskguard.LevelOK},
	}
	for _, c := range cases {
		if got := diskguard.Evaluate(c.free, limits); got != c.want {
			t.Errorf("Evaluate(%d) = %q, want %q", c.free, got, c.want)
		}
	}
}

func TestGuard_BeforeFirstCheck_IsPausedWithNoFreeValue(t *testing.T) {
	// Catches: downloads starting on an unknown disk.
	guard, _, _ := newGuard(1000)
	if !guard.Paused() {
		t.Fatal("a new guard is not paused")
	}
	if guard.LastFree() != 0 {
		t.Fatalf("LastFree = %d, want 0", guard.LastFree())
	}
}

func TestGuard_LowDiskPausesAndResumesByItself(t *testing.T) {
	// Catches: a pause that never ends (needs a restart), a missing pause below the threshold,
	// warn pausing downloads, a wrong "since" time and an unrecorded status.
	guard, reading, rec := newGuard(1000)
	steps := []struct {
		at     time.Duration
		free   uint64
		level  diskguard.Level
		paused bool
		since  time.Duration
	}{
		{0, 1000, diskguard.LevelOK, false, 0},
		{1, 99, diskguard.LevelPause, true, 1},
		{2, 50, diskguard.LevelPause, true, 1},  // still paused: since keeps the first moment
		{3, 100, diskguard.LevelWarn, false, 3}, // warn resumes work
		{4, 500, diskguard.LevelOK, false, 4},
	}
	for _, step := range steps {
		now := t0.Add(step.at * time.Minute)
		reading.set(step.free, nil)
		level, err := guard.Check(ctx, now)
		if err != nil || level != step.level {
			t.Fatalf("free %d: level=%q err=%v, want %q", step.free, level, err, step.level)
		}
		if guard.Paused() != step.paused {
			t.Fatalf("free %d: Paused = %v, want %v", step.free, guard.Paused(), step.paused)
		}
		want := state.DiskStatus{
			Level: string(step.level), FreeBytes: step.free, Since: t0.Add(step.since * time.Minute), CheckedAt: now,
		}
		if got := rec.last(t); got != want {
			t.Fatalf("free %d: recorded %+v, want %+v", step.free, got, want)
		}
		if guard.LastFree() != step.free {
			t.Fatalf("LastFree = %d, want %d", guard.LastFree(), step.free)
		}
	}
}

func TestGuard_ReadError_PausesRecordsErrorAndRecovers(t *testing.T) {
	// Catches: an unreadable disk counting as plenty of free space, the error being swallowed,
	// the stale free value being kept as LastFree, and no recovery after a good reading.
	guard, reading, rec := newGuard(1000)
	if _, err := guard.Check(ctx, t0); err != nil {
		t.Fatal(err)
	}
	broken := errors.New("statfs failed")
	reading.set(0, broken)
	level, err := guard.Check(ctx, t0.Add(time.Minute))
	if level != diskguard.LevelPause || !errors.Is(err, broken) || !guard.Paused() {
		t.Fatalf("level=%q err=%v paused=%v", level, err, guard.Paused())
	}
	got := rec.last(t)
	if got.Level != "pause" || got.Error != "diskguard: read free space: statfs failed" || got.FreeBytes != 0 {
		t.Fatalf("recorded %+v", got)
	}
	if guard.LastFree() != 1000 {
		t.Fatalf("LastFree = %d, want the last good reading 1000", guard.LastFree())
	}
	reading.set(2000, nil)
	if level, err := guard.Check(ctx, t0.Add(2*time.Minute)); err != nil || level != diskguard.LevelOK || guard.Paused() {
		t.Fatalf("no recovery: level=%q err=%v paused=%v", level, err, guard.Paused())
	}
	if got := rec.last(t); got.Error != "" {
		t.Fatalf("error text stayed: %q", got.Error)
	}
}

func TestGuard_FirstCheckFails_StaysPaused(t *testing.T) {
	// Catches: a guard that starts unpaused when the first reading fails.
	guard, reading, _ := newGuard(0)
	reading.set(0, errors.New("no disk"))
	if _, err := guard.Check(ctx, t0); err == nil {
		t.Fatal("no error")
	}
	if !guard.Paused() {
		t.Fatal("not paused")
	}
}

func TestGuard_Hold_PausesWithReasonDespiteFreeSpaceUntilReleased(t *testing.T) {
	// Catches: a hold that has no effect, a hold reason missing from the status, a hold that
	// takes effect before the next Check, and a release that does not resume work.
	guard, _, rec := newGuard(1000)
	if _, err := guard.Check(ctx, t0); err != nil || guard.Paused() {
		t.Fatalf("setup: err=%v paused=%v", err, guard.Paused())
	}
	guard.Hold("volume not verified")
	if guard.Paused() {
		t.Fatal("Hold took effect before the next Check")
	}
	level, err := guard.Check(ctx, t0.Add(time.Minute))
	if err != nil || level != diskguard.LevelPause || !guard.Paused() {
		t.Fatalf("level=%q err=%v paused=%v", level, err, guard.Paused())
	}
	want := state.DiskStatus{
		Level: "pause", FreeBytes: 1000, Since: t0.Add(time.Minute), CheckedAt: t0.Add(time.Minute),
		Error: "volume not verified",
	}
	if got := rec.last(t); got != want {
		t.Fatalf("recorded %+v, want %+v", got, want)
	}
	guard.Hold("")
	level, err = guard.Check(ctx, t0.Add(2*time.Minute))
	if err != nil || level != diskguard.LevelOK || guard.Paused() {
		t.Fatalf("after release: level=%q err=%v paused=%v", level, err, guard.Paused())
	}
	if got := rec.last(t); got.Error != "" || got.Since != t0.Add(2*time.Minute) {
		t.Fatalf("recorded %+v", got)
	}
}

func TestGuard_HoldReleasedWhileDiskReallyLow_StaysPaused(t *testing.T) {
	// Catches: a released hold forcing the guard back to "ok" without a disk check.
	guard, reading, rec := newGuard(1000)
	guard.Hold("volume not verified")
	reading.set(99, nil)
	if _, err := guard.Check(ctx, t0); err != nil {
		t.Fatal(err)
	}
	guard.Hold("")
	level, err := guard.Check(ctx, t0.Add(time.Minute))
	if err != nil || level != diskguard.LevelPause || !guard.Paused() {
		t.Fatalf("level=%q err=%v paused=%v", level, err, guard.Paused())
	}
	if got := rec.last(t); got.Level != "pause" || got.Error != "" || got.FreeBytes != 99 {
		t.Fatalf("recorded %+v, want pause for 99 bytes without an error text", got)
	}
	// Since keeps the moment the pause began, which was the first check.
	if got := rec.last(t); got.Since != t0 {
		t.Fatalf("Since = %v, want %v", got.Since, t0)
	}
}

func TestGuard_RecorderFails_ErrorIsReturnedAndLevelStillApplies(t *testing.T) {
	// Catches: a database error hiding the pause, or being swallowed.
	guard, reading, rec := newGuard(1000)
	rec.err = errors.New("database locked")
	reading.set(50, nil)
	level, err := guard.Check(ctx, t0)
	if !errors.Is(err, rec.err) || level != diskguard.LevelPause || !guard.Paused() {
		t.Fatalf("level=%q err=%v paused=%v", level, err, guard.Paused())
	}
}

func TestGuard_ConcurrentUse_IsRaceFree(t *testing.T) {
	// Catches: unsynchronised access to the hold and the level (run with -race).
	guard, reading, _ := newGuard(1000)
	var group sync.WaitGroup
	for index := range 4 {
		group.Add(3)
		go func() {
			defer group.Done()
			for range 50 {
				reading.set(uint64(index*200), nil)
				_, _ = guard.Check(ctx, t0)
			}
		}()
		go func() {
			defer group.Done()
			for range 50 {
				guard.Hold("x")
				guard.Hold("")
			}
		}()
		go func() {
			defer group.Done()
			for range 50 {
				_ = guard.Paused()
				_ = guard.LastFree()
			}
		}()
	}
	group.Wait()
}
