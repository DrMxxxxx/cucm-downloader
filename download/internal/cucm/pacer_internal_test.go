package cucm

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// The pacer is tested from inside the package, in a synctest bubble: its whole behaviour is time,
// and the bubble clock moves only when every goroutine waits, so no test sleeps for real.

const testInterval = time.Second

// acquireResult is what one goroutine got from acquire, and when.
type acquireResult struct {
	release func()
	err     error
	at      time.Duration
	done    bool
}

// acquireAsync runs acquire in a goroutine. start is the time of the bubble start.
func acquireAsync(p *pacer, ctx context.Context, start time.Time) *acquireResult {
	result := &acquireResult{}
	go func() {
		result.release, result.err = p.acquire(ctx)
		result.at = time.Since(start)
		result.done = true
	}()
	return result
}

func TestPacer_FirstAcquire_ReturnsAtOnce(t *testing.T) {
	// Catches: a first request that waits for an interval that no request started.
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		p := newPacer(testInterval)
		release, err := p.acquire(context.Background())
		if err != nil || time.Since(start) != 0 {
			t.Fatalf("acquire = %v after %v, want nil at once", err, time.Since(start))
		}
		release()
	})
}

func TestPacer_SecondStart_IsOneIntervalAfterTheFirstStartNotAfterItsEnd(t *testing.T) {
	// Catches: an interval counted from the release instead of from the start. The first request
	// starts at 0 and ends at 300 ms; the second must start at 1 s, not at 1.3 s.
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		p := newPacer(testInterval)
		release, _ := p.acquire(context.Background())
		time.Sleep(300 * time.Millisecond)
		release()
		second, err := p.acquire(context.Background())
		if err != nil || time.Since(start) != testInterval {
			t.Fatalf("second start at %v (err %v), want exactly %v", time.Since(start), err, testInterval)
		}
		second()
	})
}

func TestPacer_RequestLongerThanTheInterval_NextStartsAtOnceAfterItsEnd(t *testing.T) {
	// Catches: a pacer that adds the interval after a slow request, which would slow every cycle
	// down for nothing. The request takes 2.5 s, so the interval is long over at its end.
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		p := newPacer(testInterval)
		release, _ := p.acquire(context.Background())
		time.Sleep(2500 * time.Millisecond)
		release()
		second, err := p.acquire(context.Background())
		if err != nil || time.Since(start) != 2500*time.Millisecond {
			t.Fatalf("second start at %v (err %v), want 2.5s", time.Since(start), err)
		}
		second()
	})
}

func TestPacer_ManyRequests_StartAtLeastOneIntervalApart(t *testing.T) {
	// Catches: a last-start time that is not updated, so that only the first gap is kept. Three
	// requests that end at once must start at 0, 1 s and 2 s.
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		p := newPacer(testInterval)
		var starts []time.Duration
		for range 3 {
			release, err := p.acquire(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			starts = append(starts, time.Since(start))
			release()
		}
		want := []time.Duration{0, testInterval, 2 * testInterval}
		if len(starts) != 3 || starts[0] != want[0] || starts[1] != want[1] || starts[2] != want[2] {
			t.Fatalf("starts = %v, want %v", starts, want)
		}
	})
}

func TestPacer_SecondCaller_WaitsForTheReleaseOfTheFirst(t *testing.T) {
	// Catches: a slot that is not held for the whole request, so that two requests run at once.
	// The interval is tiny here, so only the slot can hold the second caller back.
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		p := newPacer(time.Millisecond)
		first, _ := p.acquire(context.Background())
		second := acquireAsync(p, context.Background(), start)
		time.Sleep(time.Hour)
		synctest.Wait()
		if second.done {
			t.Fatal("the second caller got the slot while the first one still holds it")
		}
		first()
		synctest.Wait()
		if !second.done || second.err != nil {
			t.Fatalf("the second caller did not get the slot after the release: done=%v err=%v", second.done, second.err)
		}
		second.release()
	})
}

func TestPacer_ContextEndsWhileWaitingForTheSlot_ReturnsItsErrorAndHoldsNoSlot(t *testing.T) {
	// Catches: a cancelled waiter that returns no error (the caller then sends a request without a
	// slot), and a waiter that leaves a slot behind (every later request would wait for ever).
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		p := newPacer(time.Millisecond)
		holder, _ := p.acquire(context.Background())
		waitCtx, cancel := context.WithCancel(context.Background())
		waiter := acquireAsync(p, waitCtx, start)
		synctest.Wait()
		cancel()
		synctest.Wait()
		if !waiter.done || !errors.Is(waiter.err, context.Canceled) || waiter.release != nil {
			t.Fatalf("waiter: done=%v err=%v release set=%v, want Canceled and no release", waiter.done, waiter.err, waiter.release != nil)
		}
		holder()
		later := acquireAsync(p, context.Background(), start)
		time.Sleep(time.Second)
		synctest.Wait()
		if !later.done || later.err != nil {
			t.Fatalf("a later caller did not get the slot after a cancelled waiter: done=%v err=%v", later.done, later.err)
		}
	})
}

func TestPacer_ContextEndsWhileWaitingForTheInterval_ReturnsItsErrorAndHoldsNoSlot(t *testing.T) {
	// Catches: a slot that stays taken when the context ends during the interval wait, and a
	// cancelled attempt that moves the last start: the next caller must still start at 1 s after
	// the real last start (0), not at 1 s after the cancelled attempt (0.5 s).
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		p := newPacer(testInterval)
		first, _ := p.acquire(context.Background())
		first()
		waitCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		cancelled := acquireAsync(p, waitCtx, start)
		synctest.Wait()
		time.Sleep(600 * time.Millisecond)
		synctest.Wait()
		if !cancelled.done || !errors.Is(cancelled.err, context.DeadlineExceeded) || cancelled.release != nil || cancelled.at != 500*time.Millisecond {
			t.Fatalf("cancelled: done=%v err=%v at=%v release set=%v, want DeadlineExceeded at 500ms and no release",
				cancelled.done, cancelled.err, cancelled.at, cancelled.release != nil)
		}
		later := acquireAsync(p, context.Background(), start)
		synctest.Wait()
		time.Sleep(testInterval)
		synctest.Wait()
		if !later.done || later.err != nil || later.at != testInterval {
			t.Fatalf("later: done=%v err=%v at=%v, want the slot at exactly %v", later.done, later.err, later.at, testInterval)
		}
	})
}

func TestPacer_ContextAlreadyEndedWhileTheSlotIsTaken_ReturnsAtOnce(t *testing.T) {
	// Catches: an acquire that ignores the context when it queues for the slot.
	synctest.Test(t, func(t *testing.T) {
		p := newPacer(time.Millisecond)
		holder, _ := p.acquire(context.Background())
		defer holder()
		ended, cancel := context.WithCancel(context.Background())
		cancel()
		release, err := p.acquire(ended)
		if !errors.Is(err, context.Canceled) || release != nil {
			t.Fatalf("acquire = release set %v, err %v; want Canceled and no release", release != nil, err)
		}
	})
}
