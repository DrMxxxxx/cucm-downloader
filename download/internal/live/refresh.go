package live

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"path"
	"strings"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/errkind"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// The reasons why a closed call log is not absorbed, as logged with the seal.
const (
	causeTooLarge     = "too_large"
	causeCorrupt      = "corrupt"
	causeSizeMismatch = "size_mismatch"
	causePrefix       = "prefix"
	causeInvalidName  = "invalid_name"
)

// Refresh fetches a live file and appends its new complete lines. The fetch happens
// outside the lock of the entry.
//
// job is the due file, fetch opens its content, and now is the time of the refresh.
//
// It returns what happened. The error is not nil only for a cancelled context and for the errors
// that say something about the node, which the caller handles and nothing was recorded for:
// cucm.ErrAuth, cucm.ErrThrottled and cucm.ErrUnavailable. Every other failure is recorded on the
// entry or logged, and shows in the Outcome.
func (m *Mirror) Refresh(ctx context.Context, job Job, fetch Fetch, now time.Time) (Outcome, error) {
	entry, ok := m.readEntry(ctx, job)
	if !ok {
		return Outcome{Dropped: true, Retry: true}, nil
	}
	if job.ListedSize > m.deps.MaxContentBytes {
		return m.tooLarge(ctx, entry, job, now), nil
	}
	staged, content, err := m.stage(ctx, fetch, entry.Offset, spool.StageOptions{
		Encoding: spool.EncodingPlain, ExpectedSourceSize: spool.SizeNotSet, MinSourceSize: max(job.ListedSize, 0),
	})
	if err != nil {
		return m.refreshFailed(ctx, entry, job, err, now)
	}
	defer m.closeStaged(staged, m.jobLog(job))
	version := &state.LiveVersion{Modified: job.ListedModified, Size: job.ListedSize, ContentSize: staged.Size}
	return m.apply(ctx, change{entry: entry, job: job, staged: staged, content: content, version: version}, now), nil
}

// Absorb fetches the closed .gz of an active call log, appends the rest of its decoded content if it
// continues the live copy, seals the entry, and records the closed version as a pending file in the
// same commit. It then hands the staged, decoded bytes to store, so that the caller
// stores the closed file in logs/ without a second fetch. The staged file is removed on every path.
//
// store is called for every seal that has staged content and a new pending row: the file continues
// the live copy, its prefix does not match, or the live name is invalid. It is not called if the
// closed version was known already, because the bulk lane or its row owns the file then (a second
// store would be reused or get a collision suffix). It is not called either if the file is unusable
// (corrupt, wrong size, too large): the pending row then goes to the bulk lane. store runs after the
// entry lock is released and must not keep the reader.
//
// job names the active file, successor is the closed version with its listed size, fetch opens its
// content, and now is the time.
//
// It returns what happened. The error is as for Refresh. A file that is gone records nothing and
// leaves the entry unsealed.
func (m *Mirror) Absorb(ctx context.Context, job Job, successor state.DiscoveredFile, fetch Fetch, store StoreClosed, now time.Time) (Outcome, error) {
	entry, ok := m.openEntry(ctx, job)
	if !ok {
		return Outcome{Dropped: true, Retry: true}, nil
	}
	c := change{entry: entry, job: job, successor: &successor}
	if successor.Key.RemoteSize > m.deps.MaxContentBytes {
		return m.sealOnError(ctx, c, causeTooLarge, now), nil
	}
	staged, content, err := m.stage(ctx, fetch, entry.Offset, spool.StageOptions{
		Encoding: spool.EncodingGzip, ExpectedSourceSize: successor.Key.RemoteSize, MinSourceSize: spool.SizeNotSet,
	})
	if err != nil {
		return m.absorbFailed(ctx, c, err, now)
	}
	defer m.closeStaged(staged, m.jobLog(job))
	c.staged, c.content = staged, content
	outcome := m.apply(ctx, c, now)
	if outcome.Sealed && outcome.ClosedNew {
		store(ctx, staged.Section(0, staged.Size), staged.Size)
	}
	return outcome, nil
}

// change is one fetched file on its way to the live copy. version is the listed version of a refresh,
// and successor is set for a seal. A seal on an error has no staged file.
type change struct {
	entry     state.LiveEntry
	job       Job
	staged    *spool.Staged
	content   Content
	version   *state.LiveVersion
	successor *state.DiscoveredFile
}

// refreshFailed handles an error of the fetch or the transfer of a refresh.
func (m *Mirror) refreshFailed(ctx context.Context, entry state.LiveEntry, job Job, err error, now time.Time) (Outcome, error) {
	if ctx.Err() != nil {
		return Outcome{Dropped: true}, ctx.Err()
	}
	kind := errkind.Of(err)
	switch {
	case kind == errkind.Auth || kind == errkind.NodeFault:
		return Outcome{Retry: true}, err
	case kind == errkind.TooLarge:
		return m.tooLarge(ctx, entry, job, now), nil
	case kind == errkind.FileGone && !entry.SealedAt.IsZero():
		return m.settleGone(ctx, entry, job)
	}
	m.jobLog(job).Warn("live refresh failed, will be tried again", "error", err)
	if recordErr := m.deps.Store.RecordLiveError(ctx, entry.ID, err, now); recordErr != nil {
		m.jobLog(job).Error("live error not recorded", "error", recordErr)
	}
	return Outcome{Retry: true}, nil
}

// settleGone handles a listed version of a sealed entry that is gone again, which happens when a
// reused active path vanishes after one listing. Nothing is recorded: the entry takes its fetched
// version as the listed one, so that it is not due and not fetched at every listing.
func (m *Mirror) settleGone(ctx context.Context, entry state.LiveEntry, job Job) (Outcome, error) {
	m.jobLog(job).Debug("listed version of a sealed live file is gone")
	if err := m.deps.Store.SettleLive(ctx, entry.ID); err != nil {
		m.jobLog(job).Error("live state not settled", "error", err)
		return Outcome{Retry: true}, nil
	}
	return Outcome{}, nil
}

// tooLarge records that the file is above the limit and not mirrored. The listed version
// counts as taken, so the file is not fetched again before it changes. It reads the entry again
// under its lock, so that it does not write an offset that an append changed meanwhile.
func (m *Mirror) tooLarge(ctx context.Context, snapshot state.LiveEntry, job Job, now time.Time) Outcome {
	unlock := m.lock(snapshot.ID)
	defer unlock()
	entry, ok := m.readEntry(ctx, job)
	if !ok {
		return Outcome{Dropped: true, Retry: true}
	}
	log := m.jobLog(job)
	if entry.TooLargeAt.IsZero() {
		log.Warn("live file too large, not mirrored", "listed_size", job.ListedSize, "limit", m.deps.MaxContentBytes)
	}
	err := m.commit(ctx, state.LiveCommit{
		EntryID: entry.ID, Now: now, Offset: entry.Offset, PrefixSHA256: entry.PrefixSHA256,
		Version:  &state.LiveVersion{Modified: job.ListedModified, Size: job.ListedSize, ContentSize: entry.ContentSize},
		TooLarge: true, Error: spool.ErrTooLarge,
	})
	if err != nil {
		log.Error("live state not committed", "error", err)
		return Outcome{Retry: true}
	}
	return Outcome{}
}

// absorbFailed handles an error of the fetch or the transfer of a closed call log.
func (m *Mirror) absorbFailed(ctx context.Context, c change, err error, now time.Time) (Outcome, error) {
	if ctx.Err() != nil {
		return Outcome{Dropped: true}, ctx.Err()
	}
	switch errkind.Of(err) {
	case errkind.Auth, errkind.NodeFault:
		return Outcome{Retry: true}, err
	case errkind.FileGone:
		return Outcome{Retry: true}, nil
	case errkind.Corrupt:
		return m.sealOnError(ctx, c, causeCorrupt, now), nil
	case errkind.SizeMismatch:
		return m.sealOnError(ctx, c, causeSizeMismatch, now), nil
	case errkind.TooLarge:
		return m.sealOnError(ctx, c, causeTooLarge, now), nil
	}
	m.jobLog(c.job).Warn("closed call log not fetched, will be tried again", "error", err)
	return Outcome{Retry: true}, nil
}

// sealOnError seals the entry as not continued, under its lock, after a closed file that cannot be
// absorbed. c has no staged file, so the caller does not store the closed file: its pending row goes
// to the bulk lane.
func (m *Mirror) sealOnError(ctx context.Context, c change, reason string, now time.Time) Outcome {
	unlock := m.lock(c.entry.ID)
	defer unlock()
	current, ok := m.openEntry(ctx, c.job)
	if !ok {
		return Outcome{Dropped: true, Retry: true}
	}
	return m.sealMismatch(ctx, current, c, reason, now)
}

// sealMismatch seals an entry whose closed successor does not continue it, and records the closed
// version as a pending file in the same commit. The caller holds the lock of the entry. c
// carries the successor and, unless the file was unusable, the staged file.
func (m *Mirror) sealMismatch(ctx context.Context, current state.LiveEntry, c change, reason string, now time.Time) Outcome {
	log := m.entryLog(current.Cluster, current.Node, current.Service, current.RemotePath)
	var closedNew bool
	commit := state.LiveCommit{
		EntryID: current.ID, Now: now, Offset: current.Offset, PrefixSHA256: current.PrefixSHA256,
		Seal: state.SealSuccessorMismatch, Mismatch: true, Closed: closedRow(*c.successor), ClosedNew: &closedNew,
	}
	if c.staged != nil {
		commit.Fetched, commit.FetchBytes = true, c.staged.SourceSize
		commit.Unterminated = endsWithoutLineFeed(c.content)
	}
	if err := m.commit(ctx, commit); err != nil {
		log.Error("live state not committed", "error", err)
		return Outcome{Retry: true}
	}
	m.logUnterminated(c, commit)
	log.Warn("closed call log does not continue the live copy, stored in full", "reason", reason)
	return Outcome{Sealed: true, ClosedNew: closedNew}
}

// closedRow returns the closed version as the pending row that a seal records. The rename prefix
// stays empty, so that the row is not skipped as the rename of a known file.
func closedRow(successor state.DiscoveredFile) *state.DiscoveredFile {
	successor.RenamePrefix = ""
	return &successor
}

// endsWithoutLineFeed reports whether non-empty content ends without a line feed.
func endsWithoutLineFeed(content Content) bool {
	return content.Size > 0 && content.LastLineEnd != content.Size
}

// logUnterminated logs a closed call log that ends without a line feed after the commit that sealed
// it, so that it appears once per closed version.
func (m *Mirror) logUnterminated(c change, commit state.LiveCommit) {
	if !commit.Unterminated {
		return
	}
	m.deps.Log.Info("closed call log ends without line feed",
		"cluster", c.job.Cluster, "node", c.job.Node, "remote_path", c.successor.Key.RemotePath,
		"live_path", c.job.RemotePath)
}

// apply decides under the lock of the entry what a fetched file does and does it. It drops the work
// if the entry changed since it was read, because the fetch was checked against an older prefix. A
// refresh may meet a sealed entry (a rewritten file unseals it), an absorb may not.
func (m *Mirror) apply(ctx context.Context, c change, now time.Time) Outcome {
	unlock := m.lock(c.entry.ID)
	defer unlock()
	current, ok := m.readEntry(ctx, c.job)
	if !ok || (c.successor != nil && !current.SealedAt.IsZero()) {
		return Outcome{Dropped: true, Retry: true}
	}
	if current.Offset != c.entry.Offset || current.PrefixSHA256 != c.entry.PrefixSHA256 {
		return Outcome{Dropped: true}
	}
	log := m.entryLog(current.Cluster, current.Node, current.Service, current.RemotePath)
	local, err := m.localState(current.Generation)
	if err != nil {
		log.Error("live file not read", "error", err)
		return Outcome{Retry: true}
	}
	step := Decide(toEntry(current), c.content, local, c.successor != nil, now, m.maxAge(current.Cluster))
	switch {
	case step.Err != nil:
		return m.recordRefusal(ctx, current, c, step.Err, ErrGzipContent.Error(), now)
	case step.Seal && step.Mismatch:
		return m.sealMismatch(ctx, current, c, causePrefix, now)
	}
	return m.execute(ctx, c, current, step, now)
}

// localState reads the size of the current generation file.
func (m *Mirror) localState(g *state.LiveGeneration) (Local, error) {
	if g == nil {
		return Local{}, nil
	}
	size, err := m.deps.Files.LiveSize(g.RelPath)
	if errors.Is(err, fs.ErrNotExist) {
		return Local{}, nil
	}
	return Local{Present: err == nil, Size: size}, err
}

// recordRefusal records a file that is not mirrored for a reason in the file itself: the listed
// version counts as taken, so the warning appears once per version. The cause goes to the state; attrs
// are the attributes of the warning, so that a message that says the cause is not repeated.
func (m *Mirror) recordRefusal(ctx context.Context, current state.LiveEntry, c change, cause error, message string, now time.Time, attrs ...any) Outcome {
	log := m.entryLog(current.Cluster, current.Node, current.Service, current.RemotePath)
	err := m.commit(ctx, state.LiveCommit{
		EntryID: current.ID, Now: now, Offset: current.Offset, PrefixSHA256: current.PrefixSHA256,
		Version: c.version, Error: cause, Fetched: true, FetchBytes: c.staged.SourceSize,
	})
	if err != nil {
		log.Error("live state not committed", "error", err)
		return Outcome{Retry: true}
	}
	log.Warn(message, attrs...)
	return Outcome{}
}

// execute carries out a step: it creates or appends to the generation file, then commits. Bytes are
// on disk before the state says so, and the prefix hash is settled before anything is written.
func (m *Mirror) execute(ctx context.Context, c change, current state.LiveEntry, step Step, now time.Time) Outcome {
	log := m.entryLog(current.Cluster, current.Node, current.Service, current.RemotePath)
	relPath, err := generationPath(log, c.job, current, step, now)
	if err != nil {
		if c.successor != nil {
			return m.sealMismatch(ctx, current, c, causeInvalidName, now)
		}
		return m.recordRefusal(ctx, current, c, err, "live file name is invalid, not mirrored", now, "error", err)
	}
	hash, err := prefixHash(c.content, current, step)
	if err != nil {
		// Guards an internal invariant: Decide only produces offsets that the scanner hashed.
		log.Error("no prefix hash for the step offset", "error", err)
		return Outcome{Retry: true}
	}
	appended, err := m.appendStep(relPath, c.staged, step)
	if err != nil {
		return appendFailed(log, relPath, err)
	}
	commit := commitOf(c, current, step, now, relPath, appended, hash)
	if err := m.commit(ctx, commit); err != nil {
		log.Error("live state not committed, lines may repeat", "rel_path", relPath, "error", err)
		return Outcome{Retry: true}
	}
	m.logUnterminated(c, commit)
	outcome := reportStep(log, step, relPath, appended)
	outcome.ClosedNew = commit.ClosedNew != nil && *commit.ClosedNew
	return outcome
}

// generationPath returns the file that receives the bytes: the current generation, or the new one a
// step starts.
func generationPath(log *slog.Logger, job Job, current state.LiveEntry, step Step, now time.Time) (string, error) {
	if !step.NewGeneration {
		if current.Generation == nil {
			return "", nil
		}
		return current.Generation.RelPath, nil
	}
	ref := spool.FileRef{
		Cluster: job.Cluster, Node: job.Node, Service: job.Service, Name: path.Base(job.RemotePath),
		RemotePath: job.RemotePath,
	}
	relPath, dropped, err := spool.LiveRelPath(ref, now)
	if dropped {
		log.Warn("folder of the file breaks the buffer contract, stored without it")
	}
	return relPath, err
}

// prefixHash returns the SHA-256 of the remote content [0, new offset). The scanner already took
// the hash at every offset a step can end at, so the staged file is not read again.
//
// It returns an error for an offset that has no hash, which no step of Decide produces.
func prefixHash(content Content, current state.LiveEntry, step Step) (string, error) {
	switch {
	case step.KeepPrefix:
		return current.PrefixSHA256, nil
	case step.NewOffset == content.LastLineEnd:
		return content.LineEndSHA256, nil
	case step.NewOffset == content.Size:
		return content.SHA256, nil
	case step.NewOffset == current.Offset && current.Offset <= content.Size:
		return content.PrefixSHA256, nil
	}
	return "", fmt.Errorf("no hash of the first %d bytes", step.NewOffset)
}

// appendStep writes the bytes of a step. Nothing is written if there is nothing to add and no file
// to create.
func (m *Mirror) appendStep(relPath string, staged *spool.Staged, step Step) (int64, error) {
	if !step.NewGeneration && step.AppendTo == step.AppendFrom && !step.FinalLineFeed {
		return 0, nil
	}
	var src io.Reader = staged.Section(step.AppendFrom, step.AppendTo)
	if step.FinalLineFeed {
		src = io.MultiReader(src, strings.NewReader(finalLineFeed))
	}
	return m.deps.Files.AppendLive(relPath, src, step.NewGeneration)
}

// appendFailed handles a failed write. A file that exists already is never appended to, because the
// state does not own it. A partial write leaves a file of another size than recorded, which the next
// refresh turns into a new generation.
func appendFailed(log *slog.Logger, relPath string, err error) Outcome {
	if errors.Is(err, spool.ErrExists) {
		log.Warn("live file exists, refresh dropped", "rel_path", relPath)
	} else {
		log.Warn("live file not appended, will be tried again", "rel_path", relPath, "error", err)
	}
	return Outcome{Retry: true}
}

// commitOf collects what one step changes in the state.
func commitOf(c change, current state.LiveEntry, step Step, now time.Time, relPath string, appended int64, hash string) state.LiveCommit {
	commit := state.LiveCommit{
		EntryID: current.ID, Now: now, Version: c.version, Offset: step.NewOffset, PrefixSHA256: hash,
		Fetched: true, FetchBytes: c.staged.SourceSize, CloseCurrent: step.CloseCurrent,
		Appended: appended, Mismatch: step.Mismatch, Unseal: step.Unseal,
	}
	if step.NewGeneration {
		commit.NewGeneration = &state.LiveNewGeneration{RelPath: relPath, StartOffset: step.AppendFrom}
	}
	if step.Seal {
		commit.Seal = state.SealSuccessor
		commit.Closed = closedRow(*c.successor)
		commit.ClosedNew = new(bool)
		commit.Unterminated = endsWithoutLineFeed(c.content)
	}
	return commit
}

// reportStep logs what a committed step did and returns the outcome.
func reportStep(log *slog.Logger, step Step, relPath string, appended int64) Outcome {
	outcome := Outcome{Appended: appended, Sealed: step.Seal}
	if step.NewGeneration {
		outcome.Started = step.Reason
		log.Info("live generation started", "rel_path", relPath, "reason", step.Reason)
	}
	if step.Seal {
		log.Info("live file sealed", "rel_path", relPath, "reason", state.SealSuccessor)
	}
	return outcome
}
