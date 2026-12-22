package live_test

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// These tests cover what Absorb hands to the StoreClosed callback (contract 5) and the INFO
// and the count of a closed call log that ends without a line feed. rig, successor,
// closedStore and jobOf come from mirror_test.go. All data is synthetic.

const unterminatedMessage = "closed call log ends without line feed"

func TestAbsorb_VersionKnownBeforeTheSeal_SealsButDoesNotCallStore(t *testing.T) {
	// The bulk lane or an earlier seal owns the row of the version. A store call would be Reused or
	// would get a collision suffix and its MarkStored would fail. Catches: a store that is called
	// whenever the entry is sealed (the condition ClosedNew dropped), and a second files row.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	file, packed := successor(t, "L1\nL2\nL3\n")
	if _, err := r.store.Discover(ctx, []state.DiscoveredFile{file}, false, t0); err != nil {
		t.Fatal(err)
	}
	var stored closedStore
	outcome, err := r.mirror.Absorb(ctx, jobOf("c1", callLog, "", 0), file, fetchOf(string(packed), nil), stored.store, t0.Add(time.Minute))
	if err != nil {
		t.Fatalf("Absorb: %v", err)
	}
	if want := (live.Outcome{Appended: 3, Sealed: true}); outcome != want {
		t.Fatalf("Outcome = %+v, want %+v (sealed, ClosedNew false)", outcome, want)
	}
	if stored.calls != 0 {
		t.Fatalf("store was called %d times for a known version, want 0", stored.calls)
	}
	if rows := r.query(`SELECT COUNT(*) FROM files WHERE remote_path = ?`, closedLog); rows[0] != "1" {
		t.Fatalf("%s rows, want 1", rows[0])
	}
	if got := r.read(relFirst); got != "L1\nL2\nL3\n" {
		t.Fatalf("live file = %q, want the tail appended all the same", got)
	}
	r.noTemporaryFiles()
}

func TestAbsorb_LiveNameThatCannotBecomeAPath_SealsAsMismatchAndHandsTheFileToStore(t *testing.T) {
	// The closed file is fine but its live name is invalid (195-byte base name). The entry is sealed
	// as successor_mismatch with the cause invalid_name, and store gets the single fetch. Catches: a
	// closed file that is lost in this case, and a store call that is skipped.
	r := newRig(t, nil)
	path := callLog[:strings.LastIndex(callLog, "/")+1] + strings.Repeat("a", 195) + ".txt.gzo"
	r.list(path, "m1", 0)
	file, packed := successor(t, "A\nB\n")
	var stored closedStore
	outcome, err := r.mirror.Absorb(ctx, jobOf("c1", path, "", 0), file, fetchOf(string(packed), nil), stored.store, t0)
	if err != nil {
		t.Fatalf("Absorb: %v", err)
	}
	if want := (live.Outcome{Sealed: true, ClosedNew: true}); outcome != want {
		t.Fatalf("Outcome = %+v, want %+v", outcome, want)
	}
	if stored.calls != 1 || stored.content != "A\nB\n" || stored.size != 4 {
		t.Fatalf("store = %+v, want one call with the 4 closed bytes", stored)
	}
	if entry := r.entry(path); entry.SealReason != state.SealSuccessorMismatch {
		t.Fatalf("SealReason = %q, want %q", entry.SealReason, state.SealSuccessorMismatch)
	}
	warnings := r.logs.Find("closed call log does not continue the live copy, stored in full")
	if len(warnings) != 1 || warnings[0].Attrs["reason"] != "invalid_name" {
		t.Fatalf("log = %+v, want one WARN with reason invalid_name", warnings)
	}
	if got := r.liveFiles(); len(got) != 0 {
		t.Fatalf("live files = %v, want none", got)
	}
}

func TestAbsorb_StoreCallbackThatDoesNothingOrPanics_LeavesNoStagedFile(t *testing.T) {
	// The staged file belongs to Absorb until its deferred close, on every path. Catches: a staged
	// file left in .tmp when the callback ends early, and when it panics (the panic must still reach
	// the caller, which recovers it).
	cases := []struct {
		name     string
		callback live.StoreClosed
		panics   bool
	}{
		{"callback_returns_without_reading", storeNothing, false},
		{"callback_panics", func(context.Context, io.Reader, int64) { panic("store crashed") }, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, nil)
			r.refresh(callLog, "m1", "L1\nL2\n", t0)
			file, packed := successor(t, "L1\nL2\nL3\n")
			recovered := func() (value any) {
				defer func() { value = recover() }()
				_, _ = r.mirror.Absorb(ctx, jobOf("c1", callLog, "", 0), file, fetchOf(string(packed), nil), c.callback, t0.Add(time.Minute))
				return nil
			}()
			if (recovered != nil) != c.panics {
				t.Fatalf("recovered = %v, want a panic: %v", recovered, c.panics)
			}
			r.noTemporaryFiles()
			if entry := r.entry(callLog); entry.SealedAt.IsZero() {
				t.Fatal("the seal was not committed before the callback ran")
			}
		})
	}
}

func TestAbsorb_ClosedCallLogEndsWithoutLineFeed_LogsOneInfoAndCountsOnce(t *testing.T) {
	// One INFO per closed version, with the closed path and the live path, and the count of
	// the node. It holds for a continuing file and for a mismatch with staged content. Catches: a
	// missing INFO, two INFOs (one per commit), a wrong remote_path or live_path, a level other than
	// INFO, and a missing or doubled count.
	cases := []struct {
		name   string
		live   string
		closed string
	}{
		{"continuing_file", "L1\nL2\n", "L1\nL2\nL3"},
		{"mismatch_with_staged_content", "L1\nL2\n", "X1\nL2\nL3"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, nil)
			r.refresh(callLog, "m1", c.live, t0)
			r.absorb(t, c.closed, t0.Add(time.Minute))
			infos := r.logs.Find(unterminatedMessage)
			if len(infos) != 1 {
				t.Fatalf("%d records %q, want exactly 1: %+v", len(infos), unterminatedMessage, infos)
			}
			got := infos[0]
			if got.Level != slog.LevelInfo || got.Attrs["remote_path"] != closedLog || got.Attrs["live_path"] != callLog ||
				got.Attrs["cluster"] != "c1" || got.Attrs["node"] != "n1" {
				t.Fatalf("record = %+v, want INFO with cluster c1, node n1, remote_path %s, live_path %s", got, closedLog, callLog)
			}
			if count := r.counters("c1").Unterminated; count != 1 {
				t.Fatalf("live_unterminated = %d, want 1", count)
			}
		})
	}
}

func TestAbsorb_ClosedCallLogWithFinalLineFeedOrEmpty_LogsNoInfoAndCountsNothing(t *testing.T) {
	// Only non-empty content without a final LF counts. Catches: an empty file treated as
	// unterminated (last line end 0 differs from size 0 only if the size is not checked), and a file
	// that ends in LF counted.
	cases := []struct {
		name   string
		live   string // empty: the entry took nothing yet
		closed string
	}{
		{"ends_with_LF", "L1\n", "L1\nL2\n"},
		{"ends_with_CRLF", "L1\r\n", "L1\r\nL2\r\n"},
		{"empty_content", "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, nil)
			if c.live == "" {
				r.list(callLog, "m1", 0)
			} else {
				r.refresh(callLog, "m1", c.live, t0)
			}
			outcome := r.absorb(t, c.closed, t0.Add(time.Minute))
			if !outcome.Sealed {
				t.Fatalf("Outcome = %+v, want it sealed", outcome)
			}
			if got := r.logs.Find(unterminatedMessage); len(got) != 0 {
				t.Fatalf("unexpected INFO: %+v", got)
			}
			if count := r.counters("c1").Unterminated; count != 0 {
				t.Fatalf("live_unterminated = %d, want 0", count)
			}
		})
	}
}

func TestAbsorb_UnusableClosedFile_LogsNoUnterminatedInfoAndCountsNothing(t *testing.T) {
	// A corrupt file has no staged content, so there is nothing to judge. Catches: an INFO or a count
	// for a seal on an error.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	file, _ := successor(t, "unused")
	file.Key.RemoteSize = 8
	outcome, err := r.mirror.Absorb(ctx, jobOf("c1", callLog, "", 0), file, fetchOf("not gzip", nil), storeNothing, t0.Add(time.Minute))
	if err != nil || !outcome.Sealed {
		t.Fatalf("Absorb = %+v, %v", outcome, err)
	}
	if got := r.logs.Find(unterminatedMessage); len(got) != 0 {
		t.Fatalf("unexpected INFO: %+v", got)
	}
	if count := r.counters("c1").Unterminated; count != 0 {
		t.Fatalf("live_unterminated = %d, want 0", count)
	}
}

func TestAbsorb_SuccessorWithARenamePrefixAndAStoredFamilyRow_StillRecordsTheClosedVersion(t *testing.T) {
	// The seal records the closed version "like a listing would", but a seal must never skip it as the
	// rename of a known file: the live lane stores the staged bytes of this very version. Catches: a
	// RenamePrefix that is passed on to Discover, which would treat the version as renamed, insert no
	// row, and leave the staged file without a row to record (ClosedNew false, no store call).
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\nL2\n", t0)
	file, packed := successor(t, "L1\nL2\nL3\n")
	file.Key.RemotePath = "/var/log/active/cm/trace/ccm/calllogs/rotated.5"
	file.RenamePrefix = "/var/log/active/cm/trace/ccm/calllogs/rotated."
	family := file
	family.Key.RemotePath = "/var/log/active/cm/trace/ccm/calllogs/rotated.4"
	family.RenamePrefix = ""
	if _, err := r.store.Discover(ctx, []state.DiscoveredFile{family}, false, t0); err != nil {
		t.Fatal(err)
	}
	if err := r.store.MarkStored(ctx, family.Key, state.StoredInfo{RelPath: "logs/x", SHA256: "x", Size: 10}, t0); err != nil {
		t.Fatal(err)
	}
	var stored closedStore
	outcome, err := r.mirror.Absorb(ctx, jobOf("c1", callLog, "", 0), file, fetchOf(string(packed), nil), stored.store, t0.Add(time.Minute))
	if err != nil {
		t.Fatalf("Absorb: %v", err)
	}
	if !outcome.Sealed || !outcome.ClosedNew || stored.calls != 1 {
		t.Fatalf("Outcome = %+v, store calls %d; want sealed, ClosedNew and one store call", outcome, stored.calls)
	}
	if rows := r.query(`SELECT status FROM files WHERE remote_path = ?`, file.Key.RemotePath); len(rows) != 1 || rows[0] != "pending" {
		t.Fatalf("rows of the closed version = %v, want one pending row", rows)
	}
}
