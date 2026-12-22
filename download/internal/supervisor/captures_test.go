package supervisor_test

import (
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/supervisor"
)

// fakeCaptures records the times it was asked to remove expired captures at.
type fakeCaptures struct {
	mu    sync.Mutex
	calls []time.Time
	err   error
}

func (c *fakeCaptures) RemoveExpired(now time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, now)
	return c.err
}

func TestStep_Captures_AreRemovedOncePerSweepWithTheTimeOfTheStep(t *testing.T) {
	// Catches: a removal that never runs, one on every 30-second step instead of once per sweep
	// (the sweep interval is one minute), and one that gets another time than the step's.
	r := newRig(false, 100)
	captures := &fakeCaptures{}
	r.deps.Captures = captures
	service := supervisor.New(r.deps)
	for _, at := range []time.Duration{0, 30 * time.Second, time.Minute - time.Nanosecond, time.Minute, 90 * time.Second} {
		if err := service.Step(ctx, t0.Add(at)); err != nil {
			t.Fatal(err)
		}
	}
	want := []time.Time{t0, t0.Add(time.Minute)}
	if !reflect.DeepEqual(captures.calls, want) {
		t.Fatalf("RemoveExpired calls = %v, want %v", captures.calls, want)
	}
	if r.sweeper.sweeps != 2 {
		t.Fatalf("sweeps = %d, want 2", r.sweeper.sweeps)
	}
}

func TestStep_CaptureRemovalFails_ErrorIsReturnedAndTheRestOfTheStepRuns(t *testing.T) {
	// Catches: a failure of the cleanup that is swallowed, and one that skips the second disk
	// reading or the record of the sweep.
	r := newRig(false, 100)
	failure := errors.New("remove failed")
	r.deps.Captures = &fakeCaptures{err: failure}
	err := supervisor.New(r.deps).Step(ctx, t0)
	if !errors.Is(err, failure) {
		t.Fatalf("err = %v, want the removal error", err)
	}
	if r.guard.checks != 2 || len(r.store.records) != 1 {
		t.Fatalf("disk checks = %d, records = %d, want 2 and 1", r.guard.checks, len(r.store.records))
	}
}

func TestStep_WithoutCaptureCleaner_StillSweeps(t *testing.T) {
	// Catches: a nil cleaner that is called (the capture is off by default).
	r := newRig(false, 100)
	if err := supervisor.New(r.deps).Step(ctx, t0); err != nil {
		t.Fatal(err)
	}
	if r.sweeper.sweeps != 1 {
		t.Fatalf("sweeps = %d, want 1", r.sweeper.sweeps)
	}
}
