package logsync

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

func TestGrowingDelay_ListingTable_MatchesTheFormerSchedule(t *testing.T) {
	// Catches: a changed schedule. Worked out by hand: 30s doubled is 30s, 1m, 2m, 4m, 8m, 16m, and
	// the cap of 10m cuts from strike 5 on.
	want := []time.Duration{
		30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute,
		10 * time.Minute, 10 * time.Minute, 10 * time.Minute,
	}
	for strikes, expected := range want {
		if got := growingDelay(30*time.Second, 10*time.Minute, strikes); got != expected {
			t.Errorf("strikes %d: got %v, want %v", strikes, got, expected)
		}
	}
}

func TestGrowingDelay_StrikesZeroToForty_NeverAboveLimitAndNonDecreasing(t *testing.T) {
	// Catches: a shift overflow at high strike counts that turns the wait negative or zero.
	previous := time.Duration(0)
	for strikes := 0; strikes <= 40; strikes++ {
		got := growingDelay(30*time.Second, 10*time.Minute, strikes)
		if strikes >= 5 && got != 10*time.Minute {
			t.Fatalf("strikes %d: got %v, want 10m", strikes, got)
		}
		if got < previous || got > 10*time.Minute {
			t.Fatalf("strikes %d: got %v after %v", strikes, got, previous)
		}
		previous = got
	}
}

func TestGrowingDelay_LimitBelowBase_GivesLimit(t *testing.T) {
	// Catches: the base returned although the limit is lower.
	for _, strikes := range []int{0, 1, 5} {
		if got := growingDelay(time.Minute, 10*time.Second, strikes); got != 10*time.Second {
			t.Errorf("strikes %d: got %v, want 10s", strikes, got)
		}
	}
}

func TestGrowingDelay_HugeLimit_DoesNotOverflow(t *testing.T) {
	// Catches: delay*2 wrapping to a negative value near the largest duration.
	limit := time.Duration(math.MaxInt64)
	for strikes := 0; strikes <= 70; strikes++ {
		if got := growingDelay(time.Hour, limit, strikes); got < time.Hour {
			t.Fatalf("strikes %d: got %v", strikes, got)
		}
	}
	if got := growingDelay(time.Hour, limit, 70); got != limit {
		t.Fatalf("got %v, want the limit", got)
	}
}

func TestGrowingDelay_FileSchedule_MatchesTheFormerOne(t *testing.T) {
	// Catches: a changed file schedule. Former code: 30s<<s capped at 10m for s<6, the cap after.
	want := []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 10 * time.Minute, 10 * time.Minute, 10 * time.Minute}
	for strikes, expected := range want {
		if got := growingDelay(fileRetryBase, fileRetryMax, strikes); got != expected {
			t.Errorf("strikes %d: got %v, want %v", strikes, got, expected)
		}
	}
}

// reactionStore records which Store write failed() chose. The embedded nil Store panics on any
// other call, which would fail the test.
type reactionStore struct {
	Store
	lost   string
	failed bool
}

func (r *reactionStore) MarkLost(_ context.Context, _ state.FileKey, reason string, _ time.Time) error {
	r.lost = reason
	return nil
}

func (r *reactionStore) MarkFailed(context.Context, state.FileKey, error, time.Time) (state.Status, error) {
	r.failed = true
	return state.StatusPending, nil
}

// reactionOf runs failed with err and names what it did.
func reactionOf(err error) string {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	store := &reactionStore{}
	syncer := &Syncer{active: make(map[string]*atomic.Int64), deps: Deps{Store: store, Now: func() time.Time { return now }, Log: slog.New(slog.DiscardHandler)}}
	run := newNodeRun(syncer, "node")
	task := state.Task{Key: state.FileKey{RemotePath: "/a"}}
	run.failed(context.Background(), task, err, true, syncer.deps.Log)
	switch {
	case store.lost != "":
		return "lose " + store.lost
	case store.failed:
		return "count attempt"
	case !run.limitedUntil.IsZero():
		return "defer+penalise"
	case run.isDeferred(task.Key, now):
		return "defer"
	default:
		return "none"
	}
}

func TestFailed_EverySentinel_ReactsAsBefore(t *testing.T) {
	// Catches: a sentinel that errkind sorts differently from the former switch, for plain and wrapped
	// errors. The expected reactions are written out by hand from the former code. A node level
	// throttle also penalises the node, a buffer fault always does.
	tests := []struct {
		err  error
		want string
	}{
		{cucm.ErrAuth, "none"},
		{cucm.ErrThrottled, "defer+penalise"},
		{cucm.ErrUnavailable, "defer+penalise"},
		{spool.ErrNotWritable, "defer+penalise"},
		{cucm.ErrFileGone, "lose file_gone"},
		{cucm.ErrTooLarge, "lose too_large"},
		{spool.ErrTooLarge, "lose too_large"},
		{spool.ErrInvalidName, "lose invalid_name"},
		{spool.ErrCorrupt, "count attempt"},
		{spool.ErrSizeMismatch, "count attempt"},
		{cucm.ErrProtocol, "count attempt"},
		{errors.New("other"), "count attempt"},
		{errors.Join(cucm.ErrFileGone, cucm.ErrAuth), "none"},
		{errors.Join(cucm.ErrTooLarge, cucm.ErrThrottled), "defer+penalise"},
	}
	for _, test := range tests {
		for _, err := range []error{test.err, fmt.Errorf("outer: %w", test.err)} {
			if got := reactionOf(err); got != test.want {
				t.Errorf("%v: reaction %q, want %q", err, got, test.want)
			}
		}
	}
}

func TestFailed_CancelledContext_DoesNothing(t *testing.T) {
	// Catches: a reaction during shutdown; the row must stay pending.
	store := &reactionStore{}
	syncer := &Syncer{active: make(map[string]*atomic.Int64), deps: Deps{Store: store, Now: time.Now, Log: slog.New(slog.DiscardHandler)}}
	run := newNodeRun(syncer, "node")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	run.failed(ctx, state.Task{}, cucm.ErrFileGone, true, syncer.deps.Log)
	if store.lost != "" || store.failed || len(run.retry) != 0 {
		t.Fatal("failed reacted during shutdown")
	}
}
