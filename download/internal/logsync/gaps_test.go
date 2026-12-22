package logsync_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
)

const stream = "SDL001_100"

func records(streamName, version string, numbers ...int) []logsync.SequenceRecord {
	var out []logsync.SequenceRecord
	for _, number := range numbers {
		out = append(out, logsync.SequenceRecord{Stream: streamName, Number: number, Version: version})
	}
	return out
}

func gap(round, from, to int, status logsync.GapStatus) logsync.Gap {
	return logsync.Gap{Stream: stream, Round: round, From: from, To: to, Status: status}
}

func requireGaps(t *testing.T, step string, got logsync.GapState, wantGaps, wantFresh []logsync.Gap) {
	t.Helper()
	if !reflect.DeepEqual(got.Gaps, wantGaps) {
		t.Fatalf("%s: Gaps = %+v\nwant %+v", step, got.Gaps, wantGaps)
	}
	if !reflect.DeepEqual(got.Fresh, wantFresh) {
		t.Fatalf("%s: Fresh = %+v\nwant %+v", step, got.Fresh, wantFresh)
	}
}

func TestFindGaps_ContiguousNumbers_HaveNoGap(t *testing.T) {
	// Catches: a gap reported for a complete run, a wrong round, a wrong count of new versions, and
	// a range that is not merged (the sample of section 10 had 23 contiguous numbers).
	got := logsync.FindGaps(records(stream, "v", 1, 2, 3), false, logsync.GapState{})
	requireGaps(t, "first listing", got, nil, nil)
	state := got.Streams[stream]
	if state.Round != 1 || !reflect.DeepEqual(state.Seen, []logsync.NumberRange{{From: 1, To: 3}}) || got.Added != 3 {
		t.Fatalf("round %d, seen %+v, added %d", state.Round, state.Seen, got.Added)
	}
}

func TestFindGaps_OrderOfTheListingDoesNotMatter(t *testing.T) {
	// Catches: a gap or a new round that appears because the listing is not sorted.
	got := logsync.FindGaps(records(stream, "v", 3, 1, 2, 2), false, logsync.GapState{})
	requireGaps(t, "unsorted with a repeat", got, nil, nil)
	if got.Streams[stream].Round != 1 || got.Added != 3 {
		t.Fatalf("round %d added %d, want round 1 and 3 new versions", got.Streams[stream].Round, got.Added)
	}
}

func TestFindGaps_MissingNumber_GoesSuspectedThenConfirmedThenResolved(t *testing.T) {
	// Catches: a gap that is confirmed by a listing that is not a full one, one that is confirmed
	// on its first sighting, a confirmed gap that is forgotten, a late file that does not resolve
	// the gap, and counts that include resolved gaps.
	listing := records(stream, "v", 1, 2, 4, 5)
	suspected := gap(1, 3, 3, logsync.GapSuspected)
	confirmed := gap(1, 3, 3, logsync.GapConfirmed)
	resolved := gap(1, 3, 3, logsync.GapResolved)

	s1 := logsync.FindGaps(listing, false, logsync.GapState{})
	requireGaps(t, "first sighting", s1, []logsync.Gap{suspected}, []logsync.Gap{suspected})
	if sus, con := s1.Counts(); sus != 1 || con != 0 {
		t.Fatalf("counts after first sighting = %d/%d", sus, con)
	}
	s2 := logsync.FindGaps(listing, false, s1)
	requireGaps(t, "same listing again, not full", s2, []logsync.Gap{suspected}, nil)
	if s2.Added != 0 {
		t.Fatalf("Added = %d for versions already known", s2.Added)
	}
	s3 := logsync.FindGaps(listing, true, s2)
	requireGaps(t, "full listing lacks it again", s3, []logsync.Gap{confirmed}, []logsync.Gap{confirmed})
	if sus, con := s3.Counts(); sus != 0 || con != 1 {
		t.Fatalf("counts after confirmation = %d/%d", sus, con)
	}
	s4 := logsync.FindGaps(listing, false, s3)
	requireGaps(t, "confirmed stays confirmed on a partial listing", s4, []logsync.Gap{confirmed}, nil)
	s5 := logsync.FindGaps(records(stream, "v", 1, 2, 3, 4, 5), false, s4)
	requireGaps(t, "the file arrives late", s5, []logsync.Gap{resolved}, []logsync.Gap{resolved})
	if sus, con := s5.Counts(); sus != 0 || con != 0 {
		t.Fatalf("counts after resolution = %d/%d", sus, con)
	}
}

func TestFindGaps_FirstListingBeingFull_DoesNotConfirmAtOnce(t *testing.T) {
	// Catches: confirmation on the first sighting, which needs a second full listing by design.
	got := logsync.FindGaps(records(stream, "v", 1, 3), true, logsync.GapState{})
	requireGaps(t, "full but first", got, []logsync.Gap{gap(1, 2, 2, logsync.GapSuspected)},
		[]logsync.Gap{gap(1, 2, 2, logsync.GapSuspected)})
}

func TestFindGaps_SeveralMissingNumbers_AreGroupedIntoRanges(t *testing.T) {
	// Catches: one gap per number (flooding the 500-entry limit), a range that spans a number that
	// is present, and wrong counts: numbers 2..4 and 7 are missing, which is 4 numbers.
	got := logsync.FindGaps(records(stream, "v", 1, 5, 6, 8), false, logsync.GapState{})
	want := []logsync.Gap{gap(1, 2, 4, logsync.GapSuspected), gap(1, 7, 7, logsync.GapSuspected)}
	requireGaps(t, "ranges", got, want, want)
	if sus, _ := got.Counts(); sus != 4 {
		t.Fatalf("suspected numbers = %d, want 4", sus)
	}
}

func TestFindGaps_PartlyFilledGap_SplitsIntoRemainingAndResolved(t *testing.T) {
	// Catches: a range that is resolved as a whole when only part of it arrived. Numbers 2..5 are
	// missing, then 3 arrives: 2, 4 and 5 stay suspected (3 numbers), 3 is resolved.
	s1 := logsync.FindGaps(records(stream, "v", 1, 6), false, logsync.GapState{})
	s2 := logsync.FindGaps(records(stream, "v", 3), false, s1)
	if len(s2.Gaps) != 3 {
		t.Fatalf("Gaps = %+v", s2.Gaps)
	}
	if sus, _ := s2.Counts(); sus != 3 {
		t.Fatalf("suspected numbers = %d, want 3 (2, 4 and 5)", sus)
	}
}

func TestFindGaps_ReusedName_StartsANewRoundAndOldNumbersAreNotGaps(t *testing.T) {
	// Catches: a reused file name (new version of a seen number) that is ignored or counted as a
	// duplicate, and numbers of the old round that show up as missing in the new one (numbers
	// are compared only within a round).
	s1 := logsync.FindGaps(records(stream, "v1", 1, 2, 3), false, logsync.GapState{})
	s2 := logsync.FindGaps(records(stream, "v2", 2, 3), false, s1)
	state := s2.Streams[stream]
	if state.Round != 2 || !reflect.DeepEqual(state.Seen, []logsync.NumberRange{{From: 2, To: 3}}) || s2.Added != 2 {
		t.Fatalf("round %d, seen %+v, added %d; want round 2, [2,3], 2 new versions", state.Round, state.Seen, s2.Added)
	}
	requireGaps(t, "number 1 was not rewritten", s2, nil, nil)
}

func TestFindGaps_NewRoundInOneListing_StartsOnlyOnceAndKeepsAscendingOrder(t *testing.T) {
	// Catches: a round counter that is raised once per rewritten file instead of once per round.
	s1 := logsync.FindGaps(records(stream, "v1", 1, 2, 3), false, logsync.GapState{})
	s2 := logsync.FindGaps(records(stream, "v2", 3, 1, 2), false, s1)
	if got := s2.Streams[stream]; got.Round != 2 || !reflect.DeepEqual(got.Seen, []logsync.NumberRange{{From: 1, To: 3}}) {
		t.Fatalf("round %d, seen %+v; want round 2 holding 1..3", got.Round, got.Seen)
	}
}

func TestFindGaps_GapOfAnOldRound_ConfirmsOnFullListingAndAgesOutTwoRoundsLater(t *testing.T) {
	// Catches: gaps of an earlier round that are lost at once (a real gap would never confirm), that
	// are never aged out (the list grows without end), or aged out one round too early. Round 1 has
	// the gap 3, round 2 and 3 follow.
	old := gap(1, 3, 3, logsync.GapSuspected)
	s1 := logsync.FindGaps(records(stream, "v1", 1, 2, 4), false, logsync.GapState{})
	requireGaps(t, "round 1", s1, []logsync.Gap{old}, []logsync.Gap{old})
	s2 := logsync.FindGaps(records(stream, "v2", 1, 2), false, s1)
	requireGaps(t, "round 2, partial listing", s2, []logsync.Gap{old}, nil)
	if s2.Aged != 0 {
		t.Fatalf("Aged = %d after one round", s2.Aged)
	}
	s3 := logsync.FindGaps(records(stream, "v2", 1, 2), true, s2)
	confirmed := gap(1, 3, 3, logsync.GapConfirmed)
	requireGaps(t, "round 2, full listing", s3, []logsync.Gap{confirmed}, []logsync.Gap{confirmed})
	s4 := logsync.FindGaps(records(stream, "v3", 1, 2), false, s3)
	requireGaps(t, "round 3", s4, nil, nil)
	if s4.Aged != 1 {
		t.Fatalf("Aged = %d, want 1 (the number 3 of round 1)", s4.Aged)
	}
	if sus, con := s4.Counts(); sus != 0 || con != 0 {
		t.Fatalf("counts after aging = %d/%d", sus, con)
	}
}

func TestFindGaps_LargeJump_StartsANewRoundBeyondTenThousandNumbers(t *testing.T) {
	// Catches: an off-by-one at maxGapSpan (n-1, n, n+1), a step between two rounds that is
	// counted as 10,000 missing files, and no handling of a jump downwards.
	cases := []struct {
		name  string
		first []int
		next  int
		round int
		gaps  []logsync.Gap
	}{
		{"up-exactly-ten-thousand-is-a-gap", []int{1, 2}, 10002, 1, []logsync.Gap{gap(1, 3, 10001, logsync.GapSuspected)}},
		{"up-one-more-is-a-new-round", []int{1, 2}, 10003, 2, nil},
		{"down-exactly-ten-thousand-is-a-gap", []int{20000}, 10000, 1, []logsync.Gap{gap(1, 10001, 19999, logsync.GapSuspected)}},
		{"down-one-more-is-a-new-round", []int{20000}, 9999, 2, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s1 := logsync.FindGaps(records(stream, "v", c.first...), false, logsync.GapState{})
			s2 := logsync.FindGaps(records(stream, "v", c.next), false, s1)
			if got := s2.Streams[stream].Round; got != c.round {
				t.Fatalf("round = %d, want %d", got, c.round)
			}
			if !reflect.DeepEqual(s2.Gaps, c.gaps) {
				t.Fatalf("Gaps = %+v, want %+v", s2.Gaps, c.gaps)
			}
		})
	}
}

func TestFindGaps_MoreThanFiveHundredGaps_DropsTheOldestAndSaysSo(t *testing.T) {
	// Catches: an unbounded gap list (the state grows in the database), the wrong end dropped, and
	// no report of the drop. The odd numbers 1..1999 leave 999 single gaps 2, 4, ..., 1998. The
	// lowest 499 go, so the list starts at 1000.
	var numbers []int
	for number := 1; number < 2000; number += 2 {
		numbers = append(numbers, number)
	}
	got := logsync.FindGaps(records(stream, "v", numbers...), false, logsync.GapState{})
	if len(got.Gaps) != 500 || got.Dropped != 499 {
		t.Fatalf("%d gaps and %d dropped, want 500 and 499", len(got.Gaps), got.Dropped)
	}
	if got.Gaps[0].From != 1000 || got.Gaps[499].To != 1998 {
		t.Fatalf("kept %d..%d, want 1000..1998", got.Gaps[0].From, got.Gaps[499].To)
	}
}

func TestFindGaps_ExactlyFiveHundredGaps_DropsNothing(t *testing.T) {
	// Catches: an off-by-one at the limit (n-1, n, n+1): odd numbers 1..1001 leave 500 gaps.
	var numbers []int
	for number := 1; number <= 1001; number += 2 {
		numbers = append(numbers, number)
	}
	got := logsync.FindGaps(records(stream, "v", numbers...), false, logsync.GapState{})
	if len(got.Gaps) != 500 || got.Dropped != 0 {
		t.Fatalf("%d gaps and %d dropped, want 500 and 0", len(got.Gaps), got.Dropped)
	}
	more := logsync.FindGaps(records(stream, "v", append(numbers, 1003)...), false, logsync.GapState{})
	if len(more.Gaps) != 500 || more.Dropped != 1 {
		t.Fatalf("with one more: %d gaps and %d dropped, want 500 and 1", len(more.Gaps), more.Dropped)
	}
}

func TestFindGaps_Streams_AreIndependent(t *testing.T) {
	// Catches: numbers of two streams that are mixed (a gap in one stream filled by the other),
	// and a round change in one stream that resets the other.
	other := "SDL002_100"
	listing := append(records(stream, "v", 1, 3), records(other, "v", 1, 2, 3)...)
	s1 := logsync.FindGaps(listing, false, logsync.GapState{})
	requireGaps(t, "two streams", s1, []logsync.Gap{gap(1, 2, 2, logsync.GapSuspected)}, []logsync.Gap{gap(1, 2, 2, logsync.GapSuspected)})
	s2 := logsync.FindGaps(records(other, "w", 1), false, s1)
	if s2.Streams[other].Round != 2 || s2.Streams[stream].Round != 1 {
		t.Fatalf("rounds = %d and %d, want 2 and 1", s2.Streams[other].Round, s2.Streams[stream].Round)
	}
}

func TestFindGaps_Previous_IsNotChanged(t *testing.T) {
	// Catches: a pure function that shares slices or maps with the state it was given.
	s1 := logsync.FindGaps(records(stream, "v1", 1, 2, 4), false, logsync.GapState{})
	snapshot := logsync.FindGaps(records(stream, "v1", 1, 2, 4), false, logsync.GapState{})
	logsync.FindGaps(records(stream, "v2", 1, 5, 9), true, s1)
	if !reflect.DeepEqual(s1, snapshot) {
		t.Fatalf("FindGaps changed its input\nnow  %+v\nwas %+v", s1, snapshot)
	}
}

func TestHorizon_Table_IsFilesKeptDividedByTheRate(t *testing.T) {
	// Catches: an inverted rate, a division by zero, a fallback that is not used when nothing can
	// be measured, and a wrong unit. 60 new files in 10 minutes are 10 s per file, 250 files kept
	// give 2500 s. The odd case: 10 s / 3 files = 3.333333333 s per file (integer nanoseconds),
	// times 30 files = 99.99999999 s.
	const fallback = 10 * time.Minute
	cases := []struct {
		name    string
		kept    int
		added   int
		elapsed time.Duration
		want    time.Duration
	}{
		{"measured", 250, 60, 10 * time.Minute, 2500 * time.Second},
		{"one-file-per-second", 100, 600, 10 * time.Minute, 100 * time.Second},
		{"truncated-division", 30, 3, 10 * time.Second, 99999999990 * time.Nanosecond},
		{"nothing-added", 250, 0, 10 * time.Minute, fallback},
		{"negative-added", 250, -1, 10 * time.Minute, fallback},
		{"no-files-kept", 0, 60, 10 * time.Minute, fallback},
		{"negative-kept", -5, 60, 10 * time.Minute, fallback},
		{"no-time", 250, 60, 0, fallback},
		{"negative-time", 250, 60, -time.Second, fallback},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := logsync.Horizon(c.kept, c.added, c.elapsed, fallback); got != c.want {
				t.Fatalf("Horizon(%d, %d, %s) = %s, want %s", c.kept, c.added, c.elapsed, got, c.want)
			}
		})
	}
}

func TestSDLAlarm_Thresholds_WarnAboveHalfAndErrorAboveEightyPercent(t *testing.T) {
	// Catches: thresholds at the wrong percentage or inclusive instead of "above" (n-1, n, n+1 at
	// 50 % and 80 % of a 10-minute horizon), an alarm for a short horizon alone, and no alarm when
	// the file waited longer than the horizon.
	const horizon = 10 * time.Minute
	cases := []struct {
		name    string
		age     time.Duration
		horizon time.Duration
		want    logsync.Alarm
	}{
		{"nothing-waits", 0, horizon, logsync.AlarmOK},
		{"below-half", 5*time.Minute - time.Nanosecond, horizon, logsync.AlarmOK},
		{"exactly-half", 5 * time.Minute, horizon, logsync.AlarmOK},
		{"above-half", 5*time.Minute + time.Nanosecond, horizon, logsync.AlarmWarning},
		{"exactly-eighty", 8 * time.Minute, horizon, logsync.AlarmWarning},
		{"above-eighty", 8*time.Minute + time.Nanosecond, horizon, logsync.AlarmError},
		{"older-than-the-horizon", 11 * time.Minute, horizon, logsync.AlarmError},
		{"short-horizon-alone", 0, 30 * time.Second, logsync.AlarmOK},
		{"short-horizon-with-waiting-file", 20 * time.Second, 30 * time.Second, logsync.AlarmWarning},
		{"unknown-horizon", time.Hour, 0, logsync.AlarmOK},
		{"negative-horizon", time.Hour, -time.Minute, logsync.AlarmOK},
		{"negative-age", -time.Minute, horizon, logsync.AlarmOK},
		{"a-day-against-a-day", 24 * time.Hour, 24 * time.Hour, logsync.AlarmError},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := logsync.SDLAlarm(c.age, c.horizon); got != c.want {
				t.Fatalf("SDLAlarm(%s, %s) = %q, want %q", c.age, c.horizon, got, c.want)
			}
		})
	}
}

func TestFindGaps_DroppedGaps_DoNotComeBackAndKeptGapsStillConfirm(t *testing.T) {
	// Catches: a gap dropped past the limit of 500 that is found missing again on the next call and
	// reported as a new suspected gap (it could never be confirmed, and the warning repeats at every
	// listing), the wrong end dropped later, and kept gaps that no longer confirm. The odd numbers
	// 1..1999 leave the gaps 2, 4, ..., 1998. The oldest 499 are dropped, so 1000..1998 stay.
	var numbers []int
	for number := 1; number < 2000; number += 2 {
		numbers = append(numbers, number)
	}
	listing := records(stream, "v", numbers...)
	first := logsync.FindGaps(listing, false, logsync.GapState{})
	if len(first.Gaps) != 500 || first.Dropped != 499 {
		t.Fatalf("first call: %d gaps, %d dropped", len(first.Gaps), first.Dropped)
	}
	second := logsync.FindGaps(listing, false, first)
	if len(second.Gaps) != 500 || second.Dropped != 0 || len(second.Fresh) != 0 ||
		second.Gaps[0].From != 1000 || second.Gaps[499].To != 1998 {
		t.Fatalf("second call: %d gaps from %d, %d dropped, %d fresh; want the same 500 and nothing new",
			len(second.Gaps), second.Gaps[0].From, second.Dropped, len(second.Fresh))
	}
	if sus, con := second.Counts(); sus != 500 || con != 0 {
		t.Fatalf("counts = %d/%d, want 500/0", sus, con)
	}
	third := logsync.FindGaps(listing, true, second)
	if sus, con := third.Counts(); sus != 0 || con != 500 || third.Dropped != 0 || len(third.Fresh) != 500 {
		t.Fatalf("full listing: counts %d/%d, %d dropped, %d fresh; want 0/500, 0, 500", sus, con, third.Dropped, len(third.Fresh))
	}
	// One more gap (2000) pushes the oldest kept gap (1000) out: oldest go first.
	more := logsync.FindGaps(records(stream, "v", append(numbers, 2001)...), false, third)
	if len(more.Gaps) != 500 || more.Dropped != 1 || more.Gaps[0].From != 1002 || more.Gaps[499].From != 2000 ||
		more.Gaps[499].Status != logsync.GapSuspected || more.Gaps[0].Status != logsync.GapConfirmed {
		t.Fatalf("after one more gap: %d gaps, first %+v, last %+v, %d dropped", len(more.Gaps), more.Gaps[0], more.Gaps[499], more.Dropped)
	}
	again := logsync.FindGaps(records(stream, "v", append(numbers, 2001)...), false, more)
	if again.Dropped != 0 || len(again.Fresh) != 0 || again.Gaps[0].From != 1002 {
		t.Fatalf("a repeat brought back dropped gaps: %d dropped, %d fresh", again.Dropped, len(again.Fresh))
	}
}
