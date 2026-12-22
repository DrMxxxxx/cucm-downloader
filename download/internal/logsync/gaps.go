package logsync

import (
	"cmp"
	"maps"
	"slices"
	"time"
)

const (
	// maxGapSpan is the largest jump of sequence numbers that counts as missing files. A larger jump
	// is read as the step between two rounds, which is logged and not counted.
	maxGapSpan = 10000
	// maxRecent bounds the file versions remembered per stream. CUCM keeps only a few hundred files
	// per node, so this is far above what a listing can hold.
	maxRecent = 5000
	// maxGaps bounds the stored gap list. The oldest entries go first.
	maxGaps = 500
	// keptRounds is the number of rounds before the current one whose gaps are kept. Older gaps age
	// out, because their files are long gone from the node.
	keptRounds = 1

	firstRound = 1

	// The thresholds of the SDL alarm, as a share of the overwrite horizon.
	warnPercent  = 50
	errorPercent = 80
	percentBase  = 100
)

// GapStatus is the state of a gap in the SDL sequence.
type GapStatus string

// The states of a gap. A suspected gap is missing in one listing. It is confirmed if the next full
// listing lacks it too, and resolved if the files arrive later.
const (
	GapSuspected GapStatus = "suspected"
	GapConfirmed GapStatus = "confirmed"
	GapResolved  GapStatus = "resolved"
)

// SequenceRecord is one listed SDL file: the stream of its name (SDL<a>_<b>), its sequence number,
// and the identity of the listed version (modifiedDate and size).
type SequenceRecord struct {
	Stream  string
	Number  int
	Version string
}

// NumberRange is a closed range of sequence numbers.
type NumberRange struct {
	From int
	To   int
}

// Entry is a remembered file version and the round it belongs to.
type Entry struct {
	Number  int
	Version string
	Round   int
}

// StreamState is what is known of one SDL stream. Seen holds the numbers of the current round as
// sorted, merged ranges, and Recent the latest versions in the order they arrived.
type StreamState struct {
	Round  int
	Seen   []NumberRange
	Recent []Entry
}

// Gap is a range of missing sequence numbers within one round of a stream.
type Gap struct {
	Stream string
	Round  int
	From   int
	To     int
	Status GapStatus
}

// GapState is the persisted state of the gap detection of one node. Fresh, Added, Aged and Dropped
// describe the latest FindGaps call only: the gaps that changed status, the number of file versions
// that were new, the numbers of gaps of old rounds that aged out, and the number of gap entries
// that were removed because the list was full. The next call replaces them.
type GapState struct {
	Streams map[string]StreamState
	Gaps    []Gap
	Fresh   []Gap
	Added   int
	Aged    int
	Dropped int
}

// FindGaps applies one listing to the gap state. It is pure: no I/O and no clock.
//
// CUCM can reuse a file name, so a new version of a number that was seen in the current round
// starts a new round, and numbers are compared only within a round. A number missing inside a round
// is suspected. It is confirmed if a full listing lacks it again, and resolved if it arrives later.
// A jump larger than maxGapSpan also starts a new round.
//
// seen holds the SDL files of the listing, full says whether the listing was a full one without
// date filter, and prev is the state of the previous call, which is not changed.
//
// It returns the new state.
func FindGaps(seen []SequenceRecord, full bool, prev GapState) GapState {
	next := GapState{Streams: cloneStreams(prev.Streams), Gaps: slices.Clone(prev.Gaps)}
	byStream := make(map[string][]SequenceRecord)
	for _, record := range seen {
		byStream[record.Stream] = append(byStream[record.Stream], record)
	}
	for _, stream := range slices.Sorted(maps.Keys(byStream)) {
		state := next.Streams[stream]
		next.Added += applyRecords(&state, uniqueSorted(byStream[stream]))
		next.Streams[stream] = state
	}
	for _, stream := range slices.Sorted(maps.Keys(next.Streams)) {
		next.updateGaps(stream, full)
	}
	if excess := len(next.Gaps) - maxGaps; excess > 0 {
		dropped := slices.Clone(next.Gaps[:excess])
		next.Gaps = slices.Delete(next.Gaps, 0, excess)
		next.Dropped = excess
		next.forget(dropped)
	}
	return next
}

// forget marks the numbers of dropped gaps of the current round as covered. Without this the next
// call would find them missing again and report them as new suspected gaps, which no later listing
// could confirm. A dropped gap stays dropped.
func (s *GapState) forget(dropped []Gap) {
	for _, gap := range dropped {
		state := s.Streams[gap.Stream]
		if gap.Status == GapResolved || gap.Round != state.Round {
			continue
		}
		state.Seen = addRange(state.Seen, gap.From, gap.To)
		s.Streams[gap.Stream] = state
	}
}

// Counts returns the number of missing sequence numbers that are suspected and confirmed.
func (s GapState) Counts() (suspected, confirmed int) {
	for _, gap := range s.Gaps {
		switch gap.Status {
		case GapSuspected:
			suspected += gap.To - gap.From + 1
		case GapConfirmed:
			confirmed += gap.To - gap.From + 1
		}
	}
	return suspected, confirmed
}

func cloneStreams(streams map[string]StreamState) map[string]StreamState {
	clone := make(map[string]StreamState, len(streams))
	for name, state := range streams {
		state.Seen = slices.Clone(state.Seen)
		state.Recent = slices.Clone(state.Recent)
		clone[name] = state
	}
	return clone
}

// uniqueSorted orders records by number and drops exact repeats, so that a round change is found in
// ascending order.
func uniqueSorted(records []SequenceRecord) []SequenceRecord {
	sorted := slices.Clone(records)
	slices.SortFunc(sorted, func(a, b SequenceRecord) int {
		return cmp.Or(cmp.Compare(a.Number, b.Number), cmp.Compare(a.Version, b.Version))
	})
	return slices.CompactFunc(sorted, func(a, b SequenceRecord) bool {
		return a.Number == b.Number && a.Version == b.Version
	})
}

// applyRecords adds the records to a stream and returns how many were new versions.
func applyRecords(state *StreamState, records []SequenceRecord) int {
	if state.Round == 0 {
		state.Round = firstRound
	}
	latest := make(map[int]Entry, len(state.Recent))
	for _, entry := range state.Recent {
		latest[entry.Number] = entry
	}
	added := 0
	for _, record := range records {
		known, found := latest[record.Number]
		if found && known.Version == record.Version {
			continue
		}
		if (found && known.Round == state.Round) || jumps(state.Seen, record.Number) {
			state.Round++
			state.Seen = nil
		}
		state.Seen = addNumber(state.Seen, record.Number)
		entry := Entry{Number: record.Number, Version: record.Version, Round: state.Round}
		state.Recent = append(state.Recent, entry)
		latest[record.Number] = entry
		added++
	}
	if excess := len(state.Recent) - maxRecent; excess > 0 {
		state.Recent = slices.Delete(state.Recent, 0, excess)
	}
	return added
}

// jumps reports whether number lies further than maxGapSpan from every seen number.
func jumps(seen []NumberRange, number int) bool {
	if len(seen) == 0 {
		return false
	}
	lowest, highest := seen[0].From, seen[len(seen)-1].To
	return number > highest+maxGapSpan || number < lowest-maxGapSpan
}

// addNumber inserts a number and merges ranges that now touch.
func addNumber(ranges []NumberRange, number int) []NumberRange {
	return addRange(ranges, number, number)
}

// addRange inserts a closed range and merges ranges that now touch.
func addRange(ranges []NumberRange, from, to int) []NumberRange {
	ranges = append(ranges, NumberRange{From: from, To: to})
	slices.SortFunc(ranges, func(a, b NumberRange) int { return cmp.Compare(a.From, b.From) })
	merged := ranges[:1]
	for _, next := range ranges[1:] {
		last := &merged[len(merged)-1]
		if next.From <= last.To+1 {
			last.To = max(last.To, next.To)
			continue
		}
		merged = append(merged, next)
	}
	return merged
}

// missingNumbers returns the numbers between the seen ranges of the current round that no remembered
// file version of any round covers, in ascending order.
func missingNumbers(state StreamState) []int {
	known := make(map[int]bool, len(state.Recent))
	for _, entry := range state.Recent {
		known[entry.Number] = true
	}
	var missing []int
	for index := 1; index < len(state.Seen); index++ {
		for number := state.Seen[index-1].To + 1; number < state.Seen[index].From; number++ {
			if !known[number] {
				missing = append(missing, number)
			}
		}
	}
	return missing
}

// updateGaps recomputes the gaps of the current round of one stream and moves the older ones along
// on a full listing.
func (s *GapState) updateGaps(stream string, full bool) {
	round := s.Streams[stream].Round
	parts := partitionGaps(s.Gaps, stream, round, full)
	s.Aged += parts.aged
	s.Fresh = append(s.Fresh, parts.confirmed...)
	missing := missingNumbers(s.Streams[stream])
	statuses, changed := classifyMissing(missing, parts.previous, full)
	for _, status := range []GapStatus{GapSuspected, GapConfirmed, GapResolved} {
		s.Fresh = append(s.Fresh, runs(stream, round, changed[status], func(int) GapStatus { return status })...)
	}
	kept := append(parts.kept, runs(stream, round, changed[GapResolved], func(int) GapStatus { return GapResolved })...)
	s.Gaps = append(kept, runs(stream, round, missing, func(n int) GapStatus { return statuses[n] })...)
}

// gapPartition is the stored gaps of a node sorted by what updateGaps does with them.
type gapPartition struct {
	// kept stays in the list unchanged, except that a suspected gap of an older round may be confirmed.
	kept []Gap
	// previous holds the status of every number in the gaps of the current round of the stream.
	previous map[int]GapStatus
	// confirmed lists the gaps of older rounds that a full listing confirmed.
	confirmed []Gap
	// aged is the number of missing numbers in gaps that are too old to keep.
	aged int
}

// partitionGaps sorts the stored gaps for one stream: gaps of other streams and resolved gaps stay,
// gaps older than keptRounds age out, gaps of older rounds stay (and are confirmed on a full
// listing), and gaps of the current round are replaced by a fresh computation.
func partitionGaps(gaps []Gap, stream string, round int, full bool) gapPartition {
	parts := gapPartition{previous: make(map[int]GapStatus)}
	for _, gap := range gaps {
		switch {
		case gap.Stream == stream && gap.Round < round-keptRounds:
			parts.aged += gap.To - gap.From + 1
		case gap.Stream != stream || gap.Status == GapResolved:
			parts.kept = append(parts.kept, gap)
		case gap.Round != round:
			if full && gap.Status == GapSuspected {
				gap.Status = GapConfirmed
				parts.confirmed = append(parts.confirmed, gap)
			}
			parts.kept = append(parts.kept, gap)
		default:
			for number := gap.From; number <= gap.To; number++ {
				parts.previous[number] = gap.Status
			}
		}
	}
	return parts
}

// classifyMissing gives every missing number its new status and lists the numbers whose status
// changed, by new status. A number that was a gap before and is no longer missing is resolved. A
// suspected number becomes confirmed on a full listing, and a confirmed one stays confirmed.
//
// previous is the status of the numbers before the listing. It is not changed.
func classifyMissing(missing []int, previous map[int]GapStatus, full bool) (statuses map[int]GapStatus, changed map[GapStatus][]int) {
	statuses = make(map[int]GapStatus, len(missing))
	changed = make(map[GapStatus][]int)
	gone := maps.Clone(previous)
	for _, number := range missing {
		old, had := previous[number]
		status := GapSuspected
		if had && (old == GapConfirmed || full) {
			status = GapConfirmed
		}
		statuses[number] = status
		if !had || old != status {
			changed[status] = append(changed[status], number)
		}
		delete(gone, number)
	}
	changed[GapResolved] = slices.Sorted(maps.Keys(gone))
	return statuses, changed
}

// runs groups ascending numbers of equal status into gaps.
func runs(stream string, round int, numbers []int, status func(int) GapStatus) []Gap {
	var gaps []Gap
	for _, number := range numbers {
		current := status(number)
		if last := len(gaps) - 1; last >= 0 && gaps[last].To == number-1 && gaps[last].Status == current {
			gaps[last].To = number
			continue
		}
		gaps = append(gaps, Gap{Stream: stream, Round: round, From: number, To: number, Status: current})
	}
	return gaps
}

// Horizon estimates how long CUCM keeps a file before it overwrites it: the files kept on the node
// divided by the rate at which new files arrive (section 9).
//
// filesKept is the number of SDL files in a full listing, added the number of new SDL file versions
// seen over elapsed, and fallback is returned when no rate can be measured yet.
func Horizon(filesKept, added int, elapsed, fallback time.Duration) time.Duration {
	if filesKept <= 0 || added <= 0 || elapsed <= 0 {
		return fallback
	}
	perFile := elapsed / time.Duration(added)
	return perFile * time.Duration(filesKept)
}

// Alarm is the level of the SDL queue age against the overwrite horizon.
type Alarm string

// The alarm levels.
const (
	AlarmOK      Alarm = "ok"
	AlarmWarning Alarm = "warning"
	AlarmError   Alarm = "error"
)

// SDLAlarm compares the age of the oldest waiting SDL file with the overwrite horizon. It
// warns above 50 % of the horizon and reports an error above 80 %. A short horizon alone raises no
// alarm, because only a waiting file can be lost.
//
// queueAge is the age of the oldest waiting SDL file, 0 if none waits, and horizon is the measured
// horizon or sdl_deadline.
func SDLAlarm(queueAge, horizon time.Duration) Alarm {
	switch {
	case horizon <= 0 || queueAge <= 0:
		return AlarmOK
	case queueAge*percentBase > horizon*errorPercent:
		return AlarmError
	case queueAge*percentBase > horizon*warnPercent:
		return AlarmWarning
	default:
		return AlarmOK
	}
}
