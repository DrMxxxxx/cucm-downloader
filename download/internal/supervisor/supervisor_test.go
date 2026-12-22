package supervisor_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/diskguard"
	"github.com/drmxxxxx/cucm-downloader/download/internal/retention"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
	"github.com/drmxxxxx/cucm-downloader/download/internal/supervisor"
)

var (
	ctx = context.Background()
	t0  = time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)
	log = slog.New(slog.NewTextHandler(io.Discard, nil))
)

type fakeGuard struct {
	mu       sync.Mutex
	level    diskguard.Level
	err      error
	lastFree uint64
	checks   int
	holds    []string
	paused   bool
}

func (g *fakeGuard) Check(context.Context, time.Time) (diskguard.Level, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.checks++
	return g.level, g.err
}

func (g *fakeGuard) LastFree() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.lastFree
}

func (g *fakeGuard) Paused() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.paused
}

func (g *fakeGuard) setPaused(paused bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.paused = paused
}

func (g *fakeGuard) Hold(reason string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.holds = append(g.holds, reason)
}

type fakeSweeper struct {
	mu          sync.Mutex
	sweepResult retention.Result
	sweepErr    error
	evictResult retention.Result
	evictErr    error
	sweeps      int
	needs       []uint64
}

func (s *fakeSweeper) Sweep(context.Context, time.Time) (retention.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sweeps++
	return s.sweepResult, s.sweepErr
}

func (s *fakeSweeper) EvictOldest(_ context.Context, _ time.Time, need uint64) (retention.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.needs = append(s.needs, need)
	return s.evictResult, s.evictErr
}

type fakeStore struct {
	mu         sync.Mutex
	beats      []time.Time
	beatErr    error
	records    []state.SweepStatus
	beatSignal chan struct{}
	recSignal  chan struct{}
}

func (s *fakeStore) Heartbeat(_ context.Context, now time.Time) error {
	s.mu.Lock()
	s.beats = append(s.beats, now)
	signal, err := s.beatSignal, s.beatErr
	s.mu.Unlock()
	if signal != nil {
		select {
		case signal <- struct{}{}:
		default:
		}
	}
	return err
}

func (s *fakeStore) RecordSweep(_ context.Context, w state.SweepStatus) error {
	s.mu.Lock()
	s.records = append(s.records, w)
	signal := s.recSignal
	s.mu.Unlock()
	if signal != nil {
		select {
		case signal <- struct{}{}:
		default:
		}
	}
	return nil
}

type rig struct {
	guard   *fakeGuard
	sweeper *fakeSweeper
	store   *fakeStore
	deps    supervisor.Deps
}

func newRig(evict bool, pauseBelow uint64) *rig {
	r := &rig{
		guard:   &fakeGuard{level: diskguard.LevelOK},
		sweeper: &fakeSweeper{},
		store:   &fakeStore{},
	}
	r.deps = supervisor.Deps{
		Store: r.store, Guard: r.guard, Sweeper: r.sweeper, EmergencyEvict: evict,
		PauseBelow: pauseBelow, Now: func() time.Time { return t0 }, Log: log,
	}
	return r
}

func TestStep_FirstStep_SweepsChecksDiskBeforeAndAfterAndRecordsResult(t *testing.T) {
	// Catches: no sweep on the first step, an eviction decision on a stale disk reading (the disk
	// must be read again after the sweep), and a sweep result that is not recorded.
	r := newRig(false, 100)
	r.sweeper.sweepResult = retention.Result{Ingested: 2, PrunedDirs: 1, PurgedRows: 3, Failed: 0}
	if err := supervisor.New(r.deps).Step(ctx, t0); err != nil {
		t.Fatal(err)
	}
	if r.sweeper.sweeps != 1 || r.guard.checks != 2 || len(r.sweeper.needs) != 0 {
		t.Fatalf("sweeps=%d checks=%d evictions=%v", r.sweeper.sweeps, r.guard.checks, r.sweeper.needs)
	}
	want := []state.SweepStatus{{At: t0, Ingested: 2, PrunedDirs: 1, PurgedRows: 3}}
	if !reflect.DeepEqual(r.store.records, want) {
		t.Fatalf("records = %+v, want %+v", r.store.records, want)
	}
}

func TestStep_SweepInterval_IsOneMinute(t *testing.T) {
	// Catches: a sweep on every 30-second step (cost) or never again (n-1, n).
	r := newRig(false, 100)
	service := supervisor.New(r.deps)
	steps := []struct {
		at     time.Duration
		sweeps int
	}{
		{0, 1},
		{30 * time.Second, 1},
		{time.Minute - time.Nanosecond, 1},
		{time.Minute, 2},
		{2*time.Minute - time.Nanosecond, 2},
		{2 * time.Minute, 3},
	}
	for _, step := range steps {
		if err := service.Step(ctx, t0.Add(step.at)); err != nil {
			t.Fatal(err)
		}
		if r.sweeper.sweeps != step.sweeps {
			t.Fatalf("at %v: sweeps = %d, want %d", step.at, r.sweeper.sweeps, step.sweeps)
		}
	}
	if len(r.store.records) != 3 {
		t.Fatalf("RecordSweep called %d times, want 3 (only when something ran)", len(r.store.records))
	}
}

func TestStep_EmergencyBrakeOffByDefault_PausedDiskNeverEvictsButStillSweeps(t *testing.T) {
	// Catches: deleting unread files without the explicit setting, and retention being skipped
	// while paused (it is what frees space).
	r := newRig(false, 1000)
	r.guard.level = diskguard.LevelPause
	r.guard.lastFree = 1
	service := supervisor.New(r.deps)
	for minute := range 30 {
		if err := service.Step(ctx, t0.Add(time.Duration(minute)*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	if len(r.sweeper.needs) != 0 {
		t.Fatalf("EvictOldest called with %v while the brake is off", r.sweeper.needs)
	}
	if r.sweeper.sweeps != 30 {
		t.Fatalf("sweeps = %d, want 30 within 30 minutes", r.sweeper.sweeps)
	}
}

func TestStep_EmergencyBrakeOn_NeedsBytesToTenPercentAbovePauseLevel(t *testing.T) {
	// Catches: a wrong target (without the 10 % margin), an underflow when free space is above
	// the target, and an overflow at the top of the range. Expected values by hand:
	// pause 1000 gives target 1100.
	cases := []struct {
		name       string
		pauseBelow uint64
		lastFree   uint64
		want       uint64
	}{
		{"free-400", 1000, 400, 700},
		{"free-1099", 1000, 1099, 1},
		{"free-at-target", 1000, 1100, 0},
		{"free-above-target", 1000, 5000, 0},
		{"free-zero", 1000, 0, 1100},
		{"pause-below-10", 10, 0, 11},
		{"pause-below-9-margin-rounds-down", 9, 0, 9},
		{"target-overflows", math.MaxUint64, 5, math.MaxUint64 - 5},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(true, c.pauseBelow)
			r.guard.level = diskguard.LevelPause
			r.guard.lastFree = c.lastFree
			r.sweeper.evictResult = retention.Result{Evicted: 3}
			if err := supervisor.New(r.deps).Step(ctx, t0); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r.sweeper.needs, []uint64{c.want}) {
				t.Fatalf("needs = %v, want [%d]", r.sweeper.needs, c.want)
			}
			// Sweep and eviction results add up in one status; the disk is read three times.
			want := []state.SweepStatus{{At: t0, Evicted: 3}}
			if !reflect.DeepEqual(r.store.records, want) || r.guard.checks != 3 {
				t.Fatalf("records=%+v checks=%d", r.store.records, r.guard.checks)
			}
		})
	}
}

func TestStep_EmergencyBrakeOn_OnlyForAnUntroubledPausedDisk(t *testing.T) {
	// Catches: eviction on warn or ok, and eviction on a failed disk reading (a reading nobody
	// can trust must not delete unread data).
	cases := map[string]struct {
		level diskguard.Level
		err   error
	}{
		"ok":                    {diskguard.LevelOK, nil},
		"warn":                  {diskguard.LevelWarn, nil},
		"pause-with-read-error": {diskguard.LevelPause, errors.New("statfs failed")},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(true, 1000)
			r.guard.level, r.guard.err = c.level, c.err
			err := supervisor.New(r.deps).Step(ctx, t0)
			if (err != nil) != (c.err != nil) {
				t.Fatalf("err = %v", err)
			}
			if len(r.sweeper.needs) != 0 {
				t.Fatalf("EvictOldest called with %v", r.sweeper.needs)
			}
		})
	}
}

func TestStep_VolumeUnverified_HoldsDownloadsSweepsAgainAtOnceAndReleasesAfterwards(t *testing.T) {
	// Catches: a volume problem that does not pause downloads, a hold that is not shown with the
	// reason, a repaired volume waiting 10 minutes to resume, and a hold that never lifts.
	r := newRig(false, 100)
	r.sweeper.sweepErr = fmt.Errorf("%w: the volume marker is missing", retention.ErrVolumeUnverified)
	service := supervisor.New(r.deps)

	err := service.Step(ctx, t0)
	if !errors.Is(err, retention.ErrVolumeUnverified) {
		t.Fatalf("err = %v", err)
	}
	reason := r.sweeper.sweepErr.Error()
	if want := []string{reason}; !reflect.DeepEqual(r.guard.holds, want) {
		t.Fatalf("holds = %q, want %q", r.guard.holds, want)
	}
	if got := r.store.records[0].Error; got == "" {
		t.Fatal("the sweep error is not recorded for status")
	}

	r.sweeper.sweepErr = nil // the operator repaired the volume
	if err := service.Step(ctx, t0.Add(30*time.Second)); err != nil {
		t.Fatal(err)
	}
	if r.sweeper.sweeps != 2 {
		t.Fatalf("sweeps = %d, want a second sweep at the next step", r.sweeper.sweeps)
	}
	if want := []string{reason, ""}; !reflect.DeepEqual(r.guard.holds, want) {
		t.Fatalf("holds = %q, want the second one released (%q)", r.guard.holds, want)
	}
}

func TestStep_OtherSweepFailure_DoesNotHoldAndDoesNotRepeatAtOnce(t *testing.T) {
	// Catches: a plain sweep failure pausing downloads, and a failing sweep running every step.
	r := newRig(false, 100)
	r.sweeper.sweepErr = retention.ErrSweepIncomplete
	service := supervisor.New(r.deps)
	if err := service.Step(ctx, t0); !errors.Is(err, retention.ErrSweepIncomplete) {
		t.Fatalf("err = %v", err)
	}
	if !reflect.DeepEqual(r.guard.holds, []string{""}) {
		t.Fatalf("holds = %q, want one release", r.guard.holds)
	}
	_ = service.Step(ctx, t0.Add(30*time.Second))
	if r.sweeper.sweeps != 1 {
		t.Fatalf("sweeps = %d, want 1", r.sweeper.sweeps)
	}
}

func TestStep_EvictionVolumeError_HoldsDownloads(t *testing.T) {
	// Catches: the eviction path ignoring the volume check result.
	r := newRig(true, 1000)
	r.guard.level = diskguard.LevelPause
	r.sweeper.evictErr = fmt.Errorf("%w: marker differs", retention.ErrVolumeUnverified)
	err := supervisor.New(r.deps).Step(ctx, t0)
	if !errors.Is(err, retention.ErrVolumeUnverified) {
		t.Fatalf("err = %v", err)
	}
	last := r.guard.holds[len(r.guard.holds)-1]
	if last != r.sweeper.evictErr.Error() {
		t.Fatalf("last hold = %q", last)
	}
}

func TestStep_SeveralFailures_AreJoinedAndRemainingWorkStillRuns(t *testing.T) {
	// Catches: the first failure skipping the sweep or the status record.
	r := newRig(false, 100)
	diskErr := errors.New("statfs failed")
	sweepErr := errors.New("sweep broke")
	r.guard.err = diskErr
	r.sweeper.sweepErr = sweepErr
	err := supervisor.New(r.deps).Step(ctx, t0)
	if !errors.Is(err, diskErr) || !errors.Is(err, sweepErr) {
		t.Fatalf("err = %v, want both failures", err)
	}
	if r.sweeper.sweeps != 1 || len(r.store.records) != 1 {
		t.Fatalf("sweeps=%d records=%d", r.sweeper.sweeps, len(r.store.records))
	}
}

func TestBeat_RecordsHeartbeatWithGivenTime_AndWrapsError(t *testing.T) {
	// Catches: a heartbeat with the wrong time and a swallowed database error.
	r := newRig(false, 100)
	service := supervisor.New(r.deps)
	if err := service.Beat(ctx, t0); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(r.store.beats, []time.Time{t0}) {
		t.Fatalf("beats = %v", r.store.beats)
	}
	r.store.beatErr = errors.New("locked")
	if err := service.Beat(ctx, t0); !errors.Is(err, r.store.beatErr) {
		t.Fatalf("err = %v", err)
	}
}

func TestRun_StepsAndBeatsAtOnceAndStopsCleanlyOnCancel(t *testing.T) {
	// Catches: a loop that waits 30 seconds before the first heartbeat (the container would be
	// unhealthy at start), a missing first step, an error return on cancel, and a hang.
	r := newRig(false, 100)
	r.store.beatSignal = make(chan struct{}, 1)
	r.store.recSignal = make(chan struct{}, 1)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- supervisor.Run(runCtx, r.deps) }()

	guard := time.After(30 * time.Second) // only bounds a hang, not a pass
	for _, signal := range []chan struct{}{r.store.beatSignal, r.store.recSignal} {
		select {
		case <-signal:
		case <-guard:
			t.Fatal("no heartbeat or no first step")
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v, want nil", err)
		}
	case <-guard:
		t.Fatal("Run did not stop")
	}
}
