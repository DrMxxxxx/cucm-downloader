package live_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// The expected outcomes below are those of the code before the classification moved to errkind,
// worked out from its switch statements, not from the current code.

var (
	retry   = live.Outcome{Retry: true}
	nothing = live.Outcome{}
	sealed  = live.Outcome{Sealed: true, ClosedNew: true}
)

type sentinelCase struct {
	name    string
	cause   error
	want    live.Outcome
	wantErr bool // the error is returned to the caller, which is the cause itself
}

func TestRefresh_EverySentinel_KeepsItsOutcome(t *testing.T) {
	// Catches: a sentinel that moves to another outcome when the classification is shared, for
	// example a node fault that is recorded, a too large file that is retried, or a path that is
	// not fetchable that becomes quiet.
	cases := []sentinelCase{
		{"auth", cucm.ErrAuth, retry, true},
		{"throttled", cucm.ErrThrottled, retry, true},
		{"unavailable", cucm.ErrUnavailable, retry, true},
		{"cucm-too-large", cucm.ErrTooLarge, nothing, false},
		{"spool-too-large", spool.ErrTooLarge, nothing, false},
		{"file-gone-of-an-open-entry", cucm.ErrFileGone, retry, false},
		{"corrupt", spool.ErrCorrupt, retry, false},
		{"size-mismatch", spool.ErrSizeMismatch, retry, false},
		{"not-writable", spool.ErrNotWritable, retry, false},
		{"invalid-name", spool.ErrInvalidName, retry, false},
		{"protocol", cucm.ErrProtocol, retry, false},
		{"unclassified", errors.New("something else"), retry, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, nil)
			r.refresh(callLog, "m1", "L1\nL2\n", t0)
			r.list(callLog, "m2", 9)
			wrapped := fmt.Errorf("%w: %s", c.cause, callLog)
			outcome, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, "m2", 9), failingFetch(wrapped), t0.Add(time.Minute))
			if outcome != c.want || (err != nil) != c.wantErr || (c.wantErr && !errors.Is(err, c.cause)) {
				t.Fatalf("Refresh = %+v, %v; want %+v, error %v", outcome, err, c.want, c.wantErr)
			}
		})
	}
}

func TestAbsorb_EverySentinel_KeepsItsOutcome(t *testing.T) {
	// Catches: a sentinel that moves to another outcome when the classification is shared, for
	// example a corrupt file that is retried for ever, a node fault that seals the entry, or an
	// unclassified error that seals it.
	cases := []sentinelCase{
		{"auth", cucm.ErrAuth, retry, true},
		{"throttled", cucm.ErrThrottled, retry, true},
		{"unavailable", cucm.ErrUnavailable, retry, true},
		{"file-gone", cucm.ErrFileGone, retry, false},
		{"corrupt", spool.ErrCorrupt, sealed, false},
		{"size-mismatch", spool.ErrSizeMismatch, sealed, false},
		{"cucm-too-large", cucm.ErrTooLarge, sealed, false},
		{"spool-too-large", spool.ErrTooLarge, sealed, false},
		{"not-writable", spool.ErrNotWritable, retry, false},
		{"invalid-name", spool.ErrInvalidName, retry, false},
		{"protocol", cucm.ErrProtocol, retry, false},
		{"unclassified", errors.New("something else"), retry, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, nil)
			r.refresh(callLog, "m1", "L1\nL2\n", t0)
			file, _ := successor(t, "L1\nL2\nL3\n")
			wrapped := fmt.Errorf("%w: %s", c.cause, closedLog)
			outcome, err := r.mirror.Absorb(ctx, jobOf("c1", callLog, "", 0), file, failingFetch(wrapped), storeNothing, t0.Add(time.Hour))
			if outcome != c.want || (err != nil) != c.wantErr || (c.wantErr && !errors.Is(err, c.cause)) {
				t.Fatalf("Absorb = %+v, %v; want %+v, error %v", outcome, err, c.want, c.wantErr)
			}
			if got := !r.entry(callLog).SealedAt.IsZero(); got != c.want.Sealed {
				t.Fatalf("sealed = %v, want %v", got, c.want.Sealed)
			}
		})
	}
}

func TestAbsorb_CorruptError_SealsAsMismatchWithCauseCorrupt(t *testing.T) {
	// Catches: an ErrCorrupt of the transfer that is mapped to another cause or to another seal
	// kind after the classification moved to errkind.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	file, _ := successor(t, "L1\nL2\nL3\n")
	outcome, err := r.mirror.Absorb(ctx, jobOf("c1", callLog, "", 0), file, failingFetch(fmt.Errorf("%w: bad", spool.ErrCorrupt)), storeNothing, t0.Add(time.Hour))
	if err != nil || outcome != sealed {
		t.Fatalf("Absorb = %+v, %v; want sealed and stored in logs/", outcome, err)
	}
	if entry := r.entry(callLog); entry.SealReason != state.SealSuccessorMismatch {
		t.Fatalf("seal reason = %q, want %q", entry.SealReason, state.SealSuccessorMismatch)
	}
	warnings := r.logs.Find("closed call log does not continue the live copy, stored in full")
	if len(warnings) != 1 || warnings[0].Attrs["reason"] != "corrupt" {
		t.Fatalf("log = %+v, want one WARN with reason corrupt", warnings)
	}
}
