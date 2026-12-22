package live

import (
	"errors"
	"time"
)

// The reasons why a generation starts and why the current one is closed.
const (
	ReasonFirst     = "first"
	ReasonRewritten = "rewritten"
	ReasonExpired   = "expired"
	ReasonMissing   = "missing"
)

// ErrGzipContent reports a live file whose content starts with the gzip magic bytes. Tolerant
// unpacking is not built.
var ErrGzipContent = errors.New("live file is gzip, not supported")

// Generation is what Decide needs to know of the current generation file. A zero time stands for
// an unset time.
type Generation struct {
	Size         int64
	CreatedAt    time.Time
	LastAppendAt time.Time
	ClosedAt     time.Time
	RemovedAt    time.Time
}

// Entry is what the state knows of a remote file: the bytes taken so far, the hash of them, and the
// current generation, or nil if there is none yet.
type Entry struct {
	Offset       int64
	PrefixSHA256 string
	Generation   *Generation
	Sealed       bool
}

// Local is what the disk shows of the current generation: whether its file exists and its size.
type Local struct {
	Present bool
	Size    int64
}

// Step says what one refresh or seal does. With Err set, nothing else is valid. A
// Step with Seal and Mismatch says that the closed content does not continue the live copy, and
// nothing is appended.
//
// CloseCurrent is the reason to close the current generation, or empty. NewGeneration starts a
// generation for Reason, and the bytes [AppendFrom, AppendTo) of the content are appended to the
// generation in use, followed by one line feed if FinalLineFeed is true. NewOffset is the offset
// afterwards, and KeepPrefix says that the stored prefix hash is still the hash of [0, NewOffset).
// Seal is true for a seal, which also ends the generation in use. Unseal says that a sealed entry is
// written again, so it is not sealed afterwards.
type Step struct {
	Err           error
	Mismatch      bool
	CloseCurrent  string
	NewGeneration bool
	Reason        string
	AppendFrom    int64
	AppendTo      int64
	FinalLineFeed bool
	NewOffset     int64
	KeepPrefix    bool
	Seal          bool
	Unseal        bool
}

// Decide says what a refresh does with a freshly fetched file, or, if final is true, what the seal
// by its closed successor does. It is pure: it reads no clock and no file.
//
// A refresh of a sealed entry does not append. If the entry has taken no bytes (offset 0) or the
// prefix differs, a new generation starts at 0 and the step has Unseal set, so that the entry is
// mirrored again. If the prefix matches, the entry stays sealed and nothing changes.
//
// e is the state of the entry, c the sum of the fetched bytes, local the state of the current
// generation on disk, now the time, and maxAge the time without change after which a generation
// expires.
//
// A refresh appends the complete lines after the offset. A new generation starts at the first sight,
// after a rewrite (the content is shorter or its prefix differs, so it starts at 0), after the
// current generation expired or was removed, or if there is none although bytes were taken (it
// starts at the offset), and when the current file is missing or has another size than recorded (it
// starts at the offset). A seal appends everything after the offset and a line feed if the content
// has none at its end. A refresh of gzip content returns ErrGzipContent.
func Decide(e Entry, c Content, local Local, final bool, now time.Time, maxAge time.Duration) Step {
	if c.Gzip && !final {
		return Step{Err: ErrGzipContent}
	}
	if e.Sealed && !final {
		return decideSealed(e, c)
	}
	step := Step{Seal: final}
	offset := e.Offset
	switch {
	case e.Generation == nil && e.Offset == 0:
		offset = 0
		step.NewGeneration, step.Reason = true, ReasonFirst
	case prefixDiffers(e, c):
		if final {
			return Step{Seal: true, Mismatch: true}
		}
		offset = 0
		step.Mismatch = true
		step.NewGeneration, step.Reason, step.CloseCurrent = true, ReasonRewritten, closeReason(e, ReasonRewritten)
	case e.Generation == nil || !e.Generation.RemovedAt.IsZero() || Expired(*e.Generation, now, maxAge):
		step.NewGeneration, step.Reason, step.CloseCurrent = true, ReasonExpired, closeReason(e, ReasonExpired)
	case !local.Present || local.Size != e.Generation.Size:
		step.NewGeneration, step.Reason, step.CloseCurrent = true, ReasonMissing, ReasonMissing
	}
	return appendRange(step, offset, e.Offset, c, final)
}

// decideSealed says what a refresh does for a sealed entry whose active path is listed with a new
// version. A prefix that differs means the file was rewritten: a new generation starts at 0 and the
// entry is unsealed. Bytes that continue the sealed content are not appended, because that case does
// not occur and the entry stays sealed.
func decideSealed(e Entry, c Content) Step {
	switch {
	case e.Offset == 0:
		step := Step{NewGeneration: true, Reason: ReasonFirst, Unseal: true, CloseCurrent: closeReason(e, ReasonFirst)}
		return appendRange(step, 0, e.Offset, c, false)
	case prefixDiffers(e, c):
		step := Step{
			Mismatch: true, NewGeneration: true, Reason: ReasonRewritten, Unseal: true,
			CloseCurrent: closeReason(e, ReasonRewritten),
		}
		return appendRange(step, 0, e.Offset, c, false)
	}
	return Step{AppendFrom: e.Offset, AppendTo: e.Offset, NewOffset: e.Offset, KeepPrefix: true}
}

// prefixDiffers reports whether the content is shorter than the offset or does not start with the
// bytes taken.
func prefixDiffers(e Entry, c Content) bool {
	return c.Size < e.Offset || c.PrefixSHA256 != e.PrefixSHA256
}

// closeReason returns the reason to close the current generation, or empty if there is none.
func closeReason(e Entry, reason string) string {
	if e.Generation == nil {
		return ""
	}
	return reason
}

// appendRange fills in what is appended: the complete lines, or everything for a seal.
func appendRange(step Step, offset, storedOffset int64, c Content, final bool) Step {
	end := c.LastLineEnd
	if final {
		end = c.Size
	}
	end = max(end, offset)
	step.AppendFrom, step.AppendTo, step.NewOffset = offset, end, end
	step.FinalLineFeed = final && end > offset && c.LastLineEnd != c.Size
	step.KeepPrefix = offset == storedOffset && end == storedOffset
	return step
}

// Expired reports whether a generation reached the time without change after which it is removed.
// The last change is the latest of its creation, its last append and its close.
//
// g is the generation, now the time, and maxAge the allowed time without change.
func Expired(g Generation, now time.Time, maxAge time.Duration) bool {
	last := g.CreatedAt
	for _, change := range []time.Time{g.LastAppendAt, g.ClosedAt} {
		if change.After(last) {
			last = change
		}
	}
	return !now.Before(last.Add(maxAge))
}
