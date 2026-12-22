package live_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
)

const maxAge = 24 * time.Hour

var now = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

// contentOf sums up a text the way a scanner with the given prefix length does. It is worked out
// here from the text, so that the tests do not depend on the scanner.
func contentOf(text string, prefixLength int) live.Content {
	prefix := text[:min(prefixLength, len(text))]
	return live.Content{
		Size:         int64(len(text)),
		PrefixSHA256: sum(prefix),
		LastLineEnd:  int64(strings.LastIndex(text, "\n") + 1),
	}
}

// taken is the state of an entry that took the first two lines of a file, 6 bytes, into a generation
// of 6 bytes created and last written one hour ago.
const taken = "L1\nL2\n"

func takenEntry() live.Entry {
	hourAgo := now.Add(-time.Hour)
	return live.Entry{
		Offset: 6, PrefixSHA256: sum(taken),
		Generation: &live.Generation{Size: 6, CreatedAt: hourAgo, LastAppendAt: hourAgo},
	}
}

var present6 = live.Local{Present: true, Size: 6}

func TestDecide_FirstSight_StartsAGenerationAtZeroWithTheCompleteLines(t *testing.T) {
	// First sight, the path has no generation. "L1\nL2\npart" is 10 bytes; the complete lines are
	// the first 6. Catches: the incomplete tail appended, no generation, reason other than first, a
	// close reason for a generation that does not exist, and a stored prefix hash that is kept
	// although the offset moved.
	got := live.Decide(live.Entry{}, contentOf("L1\nL2\npart", 0), live.Local{}, false, now, maxAge)
	want := live.Step{NewGeneration: true, Reason: live.ReasonFirst, AppendFrom: 0, AppendTo: 6, NewOffset: 6}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_FirstSightOfAnEmptyFile_StartsAnEmptyGenerationAndKeepsThePrefix(t *testing.T) {
	// Catches: no generation for an empty file, and a prefix hash recomputed although nothing was
	// taken (the stored hash of no bytes is still right).
	got := live.Decide(live.Entry{}, contentOf("", 0), live.Local{}, false, now, maxAge)
	want := live.Step{NewGeneration: true, Reason: live.ReasonFirst, KeepPrefix: true}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_FirstSightOfOnlyAnIncompleteLine_AppendsNothingAndWaits(t *testing.T) {
	// Catches: an incomplete first line that is appended.
	got := live.Decide(live.Entry{}, contentOf("partial", 0), live.Local{}, false, now, maxAge)
	want := live.Step{NewGeneration: true, Reason: live.ReasonFirst, KeepPrefix: true}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_Growth_AppendsOnlyTheNewCompleteLines(t *testing.T) {
	// Content "L1\nL2\nL3\nL4": the offset is 6, the last line feed is at index 8, so the new complete
	// line is [6, 9) and "L4" waits. Catches: the incomplete tail appended, the old lines appended
	// again, a new generation for plain growth, and a kept prefix hash after the offset moved.
	got := live.Decide(takenEntry(), contentOf("L1\nL2\nL3\nL4", 6), present6, false, now, maxAge)
	want := live.Step{AppendFrom: 6, AppendTo: 9, NewOffset: 9}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_NoNewBytes_ChangesNothingAndKeepsThePrefix(t *testing.T) {
	// Catches: a refresh of an unchanged file that starts a generation or recomputes the hash.
	got := live.Decide(takenEntry(), contentOf(taken, 6), present6, false, now, maxAge)
	want := live.Step{AppendFrom: 6, AppendTo: 6, NewOffset: 6, KeepPrefix: true}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_OnlyAnIncompleteLineAfterTheOffset_WaitsForTheLineFeed(t *testing.T) {
	// Content "L1\nL2\nL3": the new line has no line feed yet. Catches: the last line feed + 0 instead
	// of + 1 (the end would be 8 and the line feed itself missing), and the tail appended.
	got := live.Decide(takenEntry(), contentOf("L1\nL2\nL3", 6), present6, false, now, maxAge)
	want := live.Step{AppendFrom: 6, AppendTo: 6, NewOffset: 6, KeepPrefix: true}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_ChangeOnlyAfterTheOffset_IsNoMismatch(t *testing.T) {
	// The prefix hash covers [0, 6). A content that differs from what was seen only after byte 6 is a
	// continuation. Catches: a prefix check over the whole content.
	got := live.Decide(takenEntry(), contentOf("L1\nL2\nXX\n", 6), present6, false, now, maxAge)
	want := live.Step{AppendFrom: 6, AppendTo: 9, NewOffset: 9}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_PrefixMismatch_StartsAGenerationAtZeroAndClosesTheOld(t *testing.T) {
	// Same length, the first byte differs inside the prefix. Catches: the flipped comparison (a match
	// treated as mismatch and the other way round), an append at the old offset onto a different
	// file, no Mismatch flag, a wrong close reason, and a kept prefix hash.
	got := live.Decide(takenEntry(), contentOf("X1\nL2\nL3\n", 6), present6, false, now, maxAge)
	want := live.Step{
		Mismatch: true, CloseCurrent: live.ReasonRewritten, NewGeneration: true, Reason: live.ReasonRewritten,
		AppendFrom: 0, AppendTo: 9, NewOffset: 9,
	}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_PrefixDiffersInTheLastPrefixByte_IsAMismatch(t *testing.T) {
	// Catches: a hash that covers one byte too few. "L1\nL2X" has the same first five bytes.
	got := live.Decide(takenEntry(), contentOf("L1\nL2X\nL3\n", 6), present6, false, now, maxAge)
	if !got.Mismatch || got.Reason != live.ReasonRewritten || got.AppendFrom != 0 {
		t.Fatalf("Step = %+v, want a rewrite from 0", got)
	}
}

func TestDecide_ShorterContent_IsARewrite(t *testing.T) {
	// The content "L1\n" is 3 bytes, less than the offset 6. The scanner hashes all 3 bytes then.
	// Catches: shorter content that is taken for a continuation, and an append range below zero.
	got := live.Decide(takenEntry(), contentOf("L1\n", 6), present6, false, now, maxAge)
	want := live.Step{
		Mismatch: true, CloseCurrent: live.ReasonRewritten, NewGeneration: true, Reason: live.ReasonRewritten,
		AppendFrom: 0, AppendTo: 3, NewOffset: 3,
	}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_ContentOfExactlyTheOffset_IsNoRewrite(t *testing.T) {
	// n - 1, n: content of 6 bytes equal to the taken ones is a continuation, one byte less is not.
	// Catches: "size <= offset" instead of "size < offset".
	same := live.Decide(takenEntry(), contentOf(taken, 6), present6, false, now, maxAge)
	if same.Mismatch || same.NewGeneration {
		t.Fatalf("content of exactly the offset: Step = %+v, want no mismatch", same)
	}
	shorter := live.Decide(takenEntry(), contentOf(taken[:5], 6), present6, false, now, maxAge)
	if !shorter.Mismatch || !shorter.NewGeneration {
		t.Fatalf("content one byte short: Step = %+v, want a rewrite", shorter)
	}
}

func TestDecide_ExpiredGeneration_StartsANewOneAtTheOffsetWithOnlyNewLines(t *testing.T) {
	// Created 24 h ago exactly, never appended to: expired. The new generation takes
	// [6, 9) only and repeats nothing. Catches: a start at 0 (lines repeated), no close reason, a
	// wrong reason, and a kept prefix hash.
	entry := takenEntry()
	entry.Generation.CreatedAt, entry.Generation.LastAppendAt = now.Add(-maxAge), time.Time{}
	got := live.Decide(entry, contentOf("L1\nL2\nL3\n", 6), present6, false, now, maxAge)
	want := live.Step{
		CloseCurrent: live.ReasonExpired, NewGeneration: true, Reason: live.ReasonExpired,
		AppendFrom: 6, AppendTo: 9, NewOffset: 9,
	}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_GenerationOneNanosecondBeforeExpiry_Continues(t *testing.T) {
	// n - 1 of the boundary. Catches: "now >= last + age - 1".
	entry := takenEntry()
	entry.Generation.CreatedAt, entry.Generation.LastAppendAt = now.Add(-maxAge+time.Nanosecond), time.Time{}
	got := live.Decide(entry, contentOf("L1\nL2\nL3\n", 6), present6, false, now, maxAge)
	want := live.Step{AppendFrom: 6, AppendTo: 9, NewOffset: 9}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_RemovedGeneration_StartsANewOneAtTheOffset(t *testing.T) {
	// A generation that the sweep removed counts as expired for the refresh, although it
	// is young. Catches: an append to a file that is gone.
	entry := takenEntry()
	entry.Generation.RemovedAt = now.Add(-time.Minute)
	got := live.Decide(entry, contentOf("L1\nL2\nL3\n", 6), live.Local{}, false, now, maxAge)
	want := live.Step{
		CloseCurrent: live.ReasonExpired, NewGeneration: true, Reason: live.ReasonExpired,
		AppendFrom: 6, AppendTo: 9, NewOffset: 9,
	}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_NoGenerationButBytesTaken_MatchingPrefix_StartsAtTheOffset(t *testing.T) {
	// Decision 4: the generation row is gone (purged), the offset is 6 and the prefix still matches.
	// Catches: a start at 0 (repeats lines), a close reason for a generation that does not exist, and
	// a first-sight reason.
	entry := takenEntry()
	entry.Generation = nil
	got := live.Decide(entry, contentOf("L1\nL2\nL3\n", 6), live.Local{}, false, now, maxAge)
	want := live.Step{NewGeneration: true, Reason: live.ReasonExpired, AppendFrom: 6, AppendTo: 9, NewOffset: 9}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_NoGenerationButBytesTaken_MismatchingPrefix_IsARewrite(t *testing.T) {
	// Decision 4, the other half: the prefix check runs first. Catches: a skipped prefix check when
	// there is no generation, which would append to a different file.
	entry := takenEntry()
	entry.Generation = nil
	got := live.Decide(entry, contentOf("X1\nL2\nL3\n", 6), live.Local{}, false, now, maxAge)
	want := live.Step{
		Mismatch: true, NewGeneration: true, Reason: live.ReasonRewritten, AppendFrom: 0, AppendTo: 9, NewOffset: 9,
	}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_MissingOrResizedLocalFile_StartsANewGenerationAtTheOffset(t *testing.T) {
	// The file is gone, or has 5 or 7 bytes where 6 are recorded. Catches: an append to a
	// file that is not the recorded one, a missing check of the size in either direction.
	cases := map[string]live.Local{
		"missing":        {Present: false},
		"one-byte-less":  {Present: true, Size: 5},
		"one-byte-more":  {Present: true, Size: 7},
		"empty-but-size": {Present: true, Size: 0},
	}
	for name, local := range cases {
		t.Run(name, func(t *testing.T) {
			got := live.Decide(takenEntry(), contentOf("L1\nL2\nL3\n", 6), local, false, now, maxAge)
			want := live.Step{
				CloseCurrent: live.ReasonMissing, NewGeneration: true, Reason: live.ReasonMissing,
				AppendFrom: 6, AppendTo: 9, NewOffset: 9,
			}
			if got != want {
				t.Fatalf("Step = %+v, want %+v", got, want)
			}
		})
	}
}

func TestDecide_ExpiredAndMissing_ReportsExpired(t *testing.T) {
	// The cases are checked in this order: prefix mismatch, expired or removed generation, missing
	// or resized file. Catches: a swapped order.
	entry := takenEntry()
	entry.Generation.CreatedAt, entry.Generation.LastAppendAt = now.Add(-2*maxAge), time.Time{}
	got := live.Decide(entry, contentOf("L1\nL2\nL3\n", 6), live.Local{}, false, now, maxAge)
	if got.Reason != live.ReasonExpired || got.CloseCurrent != live.ReasonExpired {
		t.Fatalf("Reason = %q, CloseCurrent = %q, want expired", got.Reason, got.CloseCurrent)
	}
}

func TestDecide_MismatchAndMissing_ReportsRewritten(t *testing.T) {
	// Catches: the missing-file case that hides a rewrite and appends at an offset of another file.
	got := live.Decide(takenEntry(), contentOf("X1\nL2\nL3\n", 6), live.Local{}, false, now, maxAge)
	if got.Reason != live.ReasonRewritten || got.AppendFrom != 0 || !got.Mismatch {
		t.Fatalf("Step = %+v, want a rewrite from 0", got)
	}
}

func TestDecide_GzipContent_ReturnsErrGzipContentAndNothingElse(t *testing.T) {
	// A refresh of content that starts with the gzip magic is refused. Catches: a gzip file
	// that is appended as text, and a Step with an error that also carries an append range.
	c := contentOf("\x1f\x8bpayload\n", 0)
	c.Gzip = true
	got := live.Decide(takenEntry(), c, present6, false, now, maxAge)
	if !errors.Is(got.Err, live.ErrGzipContent) {
		t.Fatalf("Err = %v, want ErrGzipContent", got.Err)
	}
	got.Err = nil
	if got != (live.Step{}) {
		t.Fatalf("Step besides the error = %+v, want empty", got)
	}
}

func TestDecide_GzipContentOfASealedEntry_IsRefusedToo(t *testing.T) {
	// The gzip check comes before the sealed case. Catches: a reused name that now holds gzip and is
	// mirrored through the sealed path.
	entry := takenEntry()
	entry.Sealed = true
	c := contentOf("\x1f\x8bpayload\n", 0)
	c.Gzip = true
	if got := live.Decide(entry, c, present6, false, now, maxAge); !errors.Is(got.Err, live.ErrGzipContent) {
		t.Fatalf("Err = %v, want ErrGzipContent", got.Err)
	}
}

func TestDecide_SealWithContinuingContentWithoutFinalLineFeed_AppendsTheRestAndALineFeed(t *testing.T) {
	// "L1\nL2\nL3\nL4" is 11 bytes. A seal takes everything from 6 to 11 and adds one line feed,
	// because the closed content does not end with one. Catches: the final line feed
	// dropped, the incomplete line left out, and an end at the last line feed.
	got := live.Decide(takenEntry(), contentOf("L1\nL2\nL3\nL4", 6), present6, true, now, maxAge)
	want := live.Step{Seal: true, AppendFrom: 6, AppendTo: 11, FinalLineFeed: true, NewOffset: 11}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_SealWithContentEndingInALineFeed_AddsNoLineFeed(t *testing.T) {
	// Catches: a line feed added to content that ends with one (an empty line would appear).
	got := live.Decide(takenEntry(), contentOf("L1\nL2\nL3\nL4\n", 6), present6, true, now, maxAge)
	want := live.Step{Seal: true, AppendFrom: 6, AppendTo: 12, NewOffset: 12}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_SealWithContentEndingInACarriageReturn_AddsALineFeed(t *testing.T) {
	// A carriage return is not a line end. Catches: a final line feed that is skipped after "\r".
	got := live.Decide(takenEntry(), contentOf("L1\nL2\nL3\r", 6), present6, true, now, maxAge)
	want := live.Step{Seal: true, AppendFrom: 6, AppendTo: 9, FinalLineFeed: true, NewOffset: 9}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_SealWithNothingNewAfterTheOffset_AppendsNothingAndKeepsThePrefix(t *testing.T) {
	// The closed content equals what was taken. Catches: a line feed added to nothing, and a
	// recomputed prefix hash.
	got := live.Decide(takenEntry(), contentOf(taken, 6), present6, true, now, maxAge)
	want := live.Step{Seal: true, AppendFrom: 6, AppendTo: 6, NewOffset: 6, KeepPrefix: true}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_SealOfAnEmptyFile_AddsNoLineFeed(t *testing.T) {
	// Catches: "\n" appended to an empty generation (end == offset must add nothing).
	got := live.Decide(live.Entry{}, contentOf("", 0), live.Local{}, true, now, maxAge)
	want := live.Step{Seal: true, NewGeneration: true, Reason: live.ReasonFirst, KeepPrefix: true}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_SealWithAMismatch_AppendsNothingAndMarksTheMismatch(t *testing.T) {
	// The closed content does not continue the live copy, so the caller stores it in logs/ in full.
	// The step carries only Seal and Mismatch. Catches: a rewrite generation started by a seal
	// (the closed content would then be read twice, once more in logs/).
	got := live.Decide(takenEntry(), contentOf("X1\nL2\nL3\n", 6), present6, true, now, maxAge)
	want := live.Step{Seal: true, Mismatch: true}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_SealWithShorterContent_IsAMismatch(t *testing.T) {
	// Catches: shorter closed content that is taken as a continuation.
	got := live.Decide(takenEntry(), contentOf("L1\nL2", 6), present6, true, now, maxAge)
	if got != (live.Step{Seal: true, Mismatch: true}) {
		t.Fatalf("Step = %+v, want a seal with a mismatch", got)
	}
}

func TestDecide_SealOfAnEntryWithoutBytes_StartsTheGenerationWithTheWholeContent(t *testing.T) {
	// An entry that took nothing yet and meets its closed file: the whole content goes into a first
	// generation, with the final line feed ("a\nb" is 3 bytes).
	got := live.Decide(live.Entry{}, contentOf("a\nb", 0), live.Local{}, true, now, maxAge)
	want := live.Step{
		Seal: true, NewGeneration: true, Reason: live.ReasonFirst, AppendFrom: 0, AppendTo: 3, FinalLineFeed: true, NewOffset: 3,
	}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_SealOfAnExpiredGeneration_StartsANewOneAtTheOffsetWithTheRest(t *testing.T) {
	// Catches: a seal that appends to a generation that is expired or removed.
	entry := takenEntry()
	entry.Generation.CreatedAt, entry.Generation.LastAppendAt = now.Add(-maxAge), time.Time{}
	got := live.Decide(entry, contentOf("L1\nL2\nL3\n", 6), present6, true, now, maxAge)
	want := live.Step{
		Seal: true, CloseCurrent: live.ReasonExpired, NewGeneration: true, Reason: live.ReasonExpired,
		AppendFrom: 6, AppendTo: 9, NewOffset: 9,
	}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_SealWithAMissingLocalFile_StartsANewGenerationAtTheOffset(t *testing.T) {
	// Catches: a seal that appends to a file that is not the recorded one.
	got := live.Decide(takenEntry(), contentOf("L1\nL2\nL3\n", 6), live.Local{}, true, now, maxAge)
	want := live.Step{
		Seal: true, CloseCurrent: live.ReasonMissing, NewGeneration: true, Reason: live.ReasonMissing,
		AppendFrom: 6, AppendTo: 9, NewOffset: 9,
	}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func sealedEntry() live.Entry {
	entry := takenEntry()
	entry.Sealed = true
	return entry
}

func TestDecide_SealedEntryWithMatchingPrefix_StaysSealedAndAppendsNothing(t *testing.T) {
	// The active path is listed again with a changed version, but the content continues the sealed
	// one (decision 3). Catches: an append to a sealed generation, an unseal, and a new generation.
	got := live.Decide(sealedEntry(), contentOf("L1\nL2\nL3\n", 6), present6, false, now, maxAge)
	want := live.Step{AppendFrom: 6, AppendTo: 6, NewOffset: 6, KeepPrefix: true}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_SealedEntryWithChangedPrefix_StartsAGenerationAtZeroAndUnseals(t *testing.T) {
	// A reused name after a seal. Catches: a missing unseal (the new content would never be
	// mirrored), a missing Mismatch flag, and a start at the old offset.
	got := live.Decide(sealedEntry(), contentOf("N1\nN2\n", 6), present6, false, now, maxAge)
	want := live.Step{
		Mismatch: true, NewGeneration: true, Reason: live.ReasonRewritten, Unseal: true, CloseCurrent: live.ReasonRewritten,
		AppendFrom: 0, AppendTo: 6, NewOffset: 6,
	}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestDecide_SealedEntryWithShorterContent_IsARewriteAndUnseals(t *testing.T) {
	// Catches: shorter content on a sealed entry that is taken for a continuation (no unseal, nothing mirrored).
	got := live.Decide(sealedEntry(), contentOf("L1\n", 6), present6, false, now, maxAge)
	if !got.Unseal || !got.Mismatch || got.Reason != live.ReasonRewritten || got.AppendFrom != 0 || got.AppendTo != 3 {
		t.Fatalf("Step = %+v, want an unsealing rewrite of 3 bytes", got)
	}
}

func TestDecide_SealedEntryWithOffsetZero_StartsAFirstGenerationAndUnseals(t *testing.T) {
	// An entry sealed without any byte taken (for example after a closed file that was too large)
	// meets a new version of its path. The hash of no bytes always matches, so only the offset tells
	// it apart from a continuation. Catches: a "match" with offset 0 that leaves the entry sealed
	// and never mirrors the file.
	entry := live.Entry{PrefixSHA256: shaOfNothing, Sealed: true}
	got := live.Decide(entry, contentOf("N1\nN2\npart", 0), live.Local{}, false, now, maxAge)
	want := live.Step{NewGeneration: true, Reason: live.ReasonFirst, Unseal: true, AppendFrom: 0, AppendTo: 6, NewOffset: 6}
	if got != want {
		t.Fatalf("Step = %+v, want %+v", got, want)
	}
}

func TestExpired_Boundary_IsInclusiveAtTheMaximumAge(t *testing.T) {
	// n - 1, n, n + 1 around created + 24 h. Catches: ">" instead of ">=" (the generation would live
	// one instant too long, and the sweep would miss it at exactly 24 h).
	created := now.Add(-maxAge)
	cases := []struct {
		name string
		at   time.Time
		want bool
	}{
		{"one-nanosecond-before", now.Add(-time.Nanosecond), false},
		{"exactly", now, true},
		{"one-nanosecond-after", now.Add(time.Nanosecond), true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			g := live.Generation{CreatedAt: created}
			// created + maxAge == now, so moving "now" moves the test point.
			if got := live.Expired(g, c.at, maxAge); got != c.want {
				t.Fatalf("Expired at %v = %v, want %v", c.at.Sub(now), got, c.want)
			}
		})
	}
}

func TestExpired_LastChange_IsTheLatestOfCreationAppendAndClose(t *testing.T) {
	// Each of the three times alone keeps the generation alive when it is the latest. The other two
	// are 30 h ago. Catches: a last change taken from the creation only, from the append only, or a
	// close that is ignored.
	old := now.Add(-30 * time.Hour)
	recent := now.Add(-time.Hour)
	cases := map[string]live.Generation{
		"created-is-latest":  {CreatedAt: recent, LastAppendAt: old, ClosedAt: old},
		"append-is-latest":   {CreatedAt: old, LastAppendAt: recent, ClosedAt: old},
		"closed-is-latest":   {CreatedAt: old, LastAppendAt: old, ClosedAt: recent},
		"unset-times-ignore": {CreatedAt: recent},
	}
	for name, g := range cases {
		t.Run(name, func(t *testing.T) {
			if live.Expired(g, now, maxAge) {
				t.Fatalf("Expired(%+v) = true, want false: the latest change was 1 h ago", g)
			}
		})
	}
	allOld := live.Generation{CreatedAt: old, LastAppendAt: old.Add(time.Hour), ClosedAt: old.Add(2 * time.Hour)}
	if !live.Expired(allOld, now, maxAge) {
		t.Fatalf("Expired(%+v) = false, want true: the latest change was 28 h ago", allOld)
	}
}

func TestExpired_AppendBeforeCreation_DoesNotMoveTheLastChangeBack(t *testing.T) {
	// Catches: a last change that is taken from the append time although it is earlier than the
	// creation. Created 1 h ago, append "30 h ago": not expired.
	g := live.Generation{CreatedAt: now.Add(-time.Hour), LastAppendAt: now.Add(-30 * time.Hour)}
	if live.Expired(g, now, maxAge) {
		t.Fatal("Expired = true, want false")
	}
}
