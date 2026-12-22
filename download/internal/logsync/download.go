package logsync

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/errkind"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	reasonFileGone    = "file_gone"
	reasonTooLarge    = "too_large"
	reasonInvalidName = "invalid_name"
)

// errPathLookup marks a failure of the state to say whether a stored path records other content. It
// is no fault of the file or of the node, so it never counts as an attempt.
var errPathLookup = errors.New("stored path lookup failed")

// dispatch starts downloads for the due tasks of the node, as many as the node, the cluster and the
// instance limits allow. A running download stays pending in the database, so tasks that are already
// in flight, and files that wait for their retry time, are skipped. They are added to the query
// limit, so that they cannot block the files behind them.
func (n *nodeRun) dispatch(ctx context.Context, now time.Time) error {
	free := n.downloadLimit(now) - int(n.running.Load())
	if free <= 0 {
		return nil
	}
	limit := free + n.inflightCount() + n.deferredCount(now)
	tasks, err := n.syncer.deps.Store.NextTasks(ctx, n.syncer.cluster.Name, n.node, limit, now)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n.syncer.deps.Log.Error("task query failed", "cluster", n.syncer.cluster.Name, "node", n.node, "error", err)
		n.hold(now)
		return nil
	}
	for _, task := range tasks {
		if free == 0 {
			break
		}
		if n.isInflight(task.Key) || n.isDeferred(task.Key, now) {
			continue
		}
		if !n.syncer.tryAcquire() {
			break
		}
		n.start(ctx, task)
		free--
	}
	return nil
}

func (s *Syncer) tryAcquire() bool {
	if !s.clusterSlots.TryAcquire() {
		return false
	}
	if !s.deps.TotalSlots.TryAcquire() {
		s.clusterSlots.Release()
		return false
	}
	return true
}

func (s *Syncer) release() {
	s.deps.TotalSlots.Release()
	s.clusterSlots.Release()
}

func (n *nodeRun) inflightCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.inflight)
}

func (n *nodeRun) isInflight(key state.FileKey) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.inflight[key]
}

// claimInflight marks the key as in flight and reports whether it did. It returns false if a download
// of the key runs already, which then keeps its own flag.
func (n *nodeRun) claimInflight(key state.FileKey) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.inflight[key] {
		return false
	}
	n.inflight[key] = true
	return true
}

func (n *nodeRun) setInflight(key state.FileKey, value bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if value {
		n.inflight[key] = true
		return
	}
	delete(n.inflight, key)
}

// start runs one download in its own goroutine. The caller holds the slots, and the goroutine
// releases them. A panic stays inside the goroutine: it is logged, the file is deferred and the
// node is held, so that no other cluster and no other file is affected.
func (n *nodeRun) start(ctx context.Context, task state.Task) {
	n.setInflight(task.Key, true)
	n.running.Add(1)
	n.downloads.Go(func() {
		defer func() {
			n.running.Add(-1)
			n.setInflight(task.Key, false)
			n.syncer.release()
			n.signal()
		}()
		defer n.recoverJob("download crashed", func(now time.Time) {
			n.deferFile(task.Key, now, fileRetryMax)
			n.hold(now)
		}, "cluster", task.Key.Cluster, "file", task.Name)
		n.download(ctx, task)
	})
}

// recoverJob is deferred by a job goroutine. It stops a panic, logs it with its stack, and calls
// react with the current time, so that the job reacts as its kind requires. It must be deferred
// directly, because recover only works in the deferred function itself.
//
// message is the log message, and attrs are further log attributes. The node is added to them.
func (n *nodeRun) recoverJob(message string, react func(now time.Time), attrs ...any) {
	recovered := recover()
	if recovered == nil {
		return
	}
	attrs = append(attrs, "node", n.node, "panic", fmt.Sprint(recovered), "stack", string(debug.Stack()))
	n.syncer.deps.Log.Error(message, attrs...)
	react(n.syncer.deps.Now())
}

// download fetches a file version into the spool and records the result.
func (n *nodeRun) download(ctx context.Context, task state.Task) {
	deps := n.syncer.deps
	log := deps.Log.With("cluster", task.Key.Cluster, "node", n.node, "file", task.Name)
	started := deps.Now()
	body, err := deps.Remote.GetOneFile(ctx, n.node, task.Key.RemotePath)
	if err != nil {
		n.failed(ctx, task, err, true, log)
		return
	}
	stored, err := n.put(ctx, task, body)
	if err != nil {
		n.failed(ctx, task, err, false, log)
		return
	}
	n.recordStored(ctx, task, stored, started, log)
}

// recordStored logs what the stored file says about its name and path, and records it. It is the end
// of the bulk lane and of the store of a closed call log that the live lane absorbed.
func (n *nodeRun) recordStored(ctx context.Context, task state.Task, stored spool.Stored, started time.Time, log *slog.Logger) {
	if stored.Empty {
		n.record(ctx, task, stored, started, log)
		return
	}
	if config.IsSDLName(task.Name) && !stored.Stamped {
		// Without a stamp the records of this file get an estimated date. Only names, never content.
		log.Warn("sdl file stored without head stamp, timestamps are estimated")
	}
	if stored.FolderDropped {
		// The folder broke a rule of the buffer contract, so its origin is not in the stored path.
		log.Warn("folder of the file breaks the buffer contract, stored without it", "remote_path", task.Key.RemotePath)
	}
	n.record(ctx, task, stored, started, log)
}

// put streams one file of the task into the spool and closes the stream. The encoding comes from the
// listed name.
func (n *nodeRun) put(ctx context.Context, task state.Task, body io.ReadCloser) (spool.Stored, error) {
	defer body.Close()
	return n.putContent(ctx, task, body, spool.EncodingFor(task.Name), task.Key.RemoteSize)
}

// putContent streams src into the spool under the name and the remote path of the task. The day of
// the path is the UTC storage date, which is when the file is stored (section 7.6). sourceSize is
// the exact number of bytes src delivers. The bulk lane and the store of an absorbed closed call log
// both call it, so that they cannot name a file differently.
//
// A file without content is not stored, and a path that the state records with other content is not
// used, even if a reader deleted the file there. A failed lookup in the state wraps errPathLookup.
func (n *nodeRun) putContent(ctx context.Context, task state.Task, src io.Reader, encoding spool.Encoding, sourceSize int64) (spool.Stored, error) {
	deps := n.syncer.deps
	ref := spool.FileRef{
		Cluster: task.Key.Cluster, Node: n.node, Service: task.Service, Name: task.Name, Day: deps.Now(),
		RemotePath: task.Key.RemotePath,
	}
	return deps.Files.Put(ref, src, spool.PutOptions{
		Encoding:           encoding,
		ExpectedSourceSize: sourceSize,
		MaxContentBytes:    n.syncer.maxContentBytes,
		SkipEmpty:          true,
		PathTaken: func(relPath, sha256 string) (bool, error) {
			taken, err := deps.Store.RecordsOtherContent(ctx, relPath, sha256)
			if err != nil {
				return false, fmt.Errorf("%w: %w", errPathLookup, err)
			}
			return taken, nil
		},
	})
}

// record writes the row of a file that is complete on disk. It runs even while the service shuts
// down, within a time limit, so that a visible file is not left without a row. If the store fails,
// the file is deferred and the node held, so that the file is not fetched again at full speed. The
// repeat then finds the file and reuses it.
func (n *nodeRun) record(ctx context.Context, task state.Task, stored spool.Stored, started time.Time, log *slog.Logger) {
	deps := n.syncer.deps
	bookkeeping, cancel := state.BookkeepingContext(ctx)
	defer cancel()
	finished := deps.Now()
	if err := n.mark(bookkeeping, task, stored, finished); err != nil {
		log.Error("stored file not recorded", "error", err)
		n.bookkeepingFailed(task.Key, finished)
		return
	}
	n.clearFile(task.Key)
	if err := deps.Store.RecordDownload(bookkeeping, task.Key.Cluster, n.node, stored.Size, finished.Sub(started)); err != nil {
		log.Error("download counter not recorded", "error", err)
	}
	if stored.Empty {
		log.Info("empty file not stored", "source_bytes", stored.SourceSize)
		return
	}
	log.Debug("file stored", "bytes", stored.Size, "reused", stored.Reused)
}

// mark writes the row of a file: handled without a file if its content is empty, stored otherwise.
func (n *nodeRun) mark(ctx context.Context, task state.Task, stored spool.Stored, now time.Time) error {
	if stored.Empty {
		return n.syncer.deps.Store.MarkEmpty(ctx, task.Key, now)
	}
	info := state.StoredInfo{RelPath: stored.RelPath, SHA256: stored.SHA256, Size: stored.Size}
	return n.syncer.deps.Store.MarkStored(ctx, task.Key, info, now)
}

// bookkeepingFailed reacts to a failed database write: the file waits and the node is held.
func (n *nodeRun) bookkeepingFailed(key state.FileKey, now time.Time) {
	n.deferFile(key, now, fileRetryMax)
	n.hold(now)
}

// failed reacts to a failed download. Only a failure that belongs to the file counts as an attempt.
// A transfer failure changes nothing in the row and defers the file with a growing
// wait, so that it leaves the head of the queue. Only a failure before the first byte arrived, which
// says something about the node, also slows the node down. Nothing is ever marked stored on a
// failure.
//
// nodeLevel is true if the failure came from the request itself, before the file stream began.
func (n *nodeRun) failed(ctx context.Context, task state.Task, err error, nodeLevel bool, log *slog.Logger) {
	now := n.syncer.deps.Now()
	if ctx.Err() != nil {
		// Shutdown. The row stays pending and the next start repeats the download.
		return
	}
	if errors.Is(err, errPathLookup) {
		log.Error("stored paths not checked, download will be retried", "error", err)
		n.bookkeepingFailed(task.Key, now)
		return
	}
	switch errkind.Of(err) {
	case errkind.Auth:
		// The guard has stopped the cluster, and the node loop returns the error.
	case errkind.NodeFault:
		n.deferFile(task.Key, now, fileRetryMax)
		if nodeLevel {
			n.penalise(now)
		}
		log.Warn("download interrupted, will be retried", "node_level", nodeLevel, "error", err)
	case errkind.BufferUnwritable:
		n.deferFile(task.Key, now, fileRetryMax)
		n.penalise(now)
		log.Error("buffer not writable, download will be retried", "error", err)
	case errkind.FileGone:
		n.lose(ctx, task, reasonFileGone, now, log)
	case errkind.TooLarge:
		n.lose(ctx, task, reasonTooLarge, now, log)
	case errkind.InvalidName:
		n.lose(ctx, task, reasonInvalidName, now, log)
	default:
		// Corrupt, SizeMismatch, Protocol and Other: a failure of the file itself, which counts.
		n.countAttempt(ctx, task, err, now, log)
	}
}

func (n *nodeRun) lose(ctx context.Context, task state.Task, reason string, now time.Time, log *slog.Logger) {
	if err := n.syncer.deps.Store.MarkLost(ctx, task.Key, reason, now); err != nil {
		log.Error("file not marked lost", "reason", reason, "error", err)
		n.bookkeepingFailed(task.Key, now)
		return
	}
	n.clearFile(task.Key)
	log.Error("file lost", "reason", reason)
}

func (n *nodeRun) countAttempt(ctx context.Context, task state.Task, cause error, now time.Time, log *slog.Logger) {
	status, err := n.syncer.deps.Store.MarkFailed(ctx, task.Key, cause, now)
	if err != nil {
		log.Error("failed attempt not recorded", "error", err)
		n.bookkeepingFailed(task.Key, now)
		return
	}
	n.clearFile(task.Key)
	if status == state.StatusLost {
		log.Error("file lost", "reason", "attempts_exhausted", "error", cause)
		return
	}
	log.Warn("download failed, will be retried", "attempt", task.Attempts+1, "error", cause)
}
