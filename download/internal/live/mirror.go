package live

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	// purgeAfter keeps removed generations and idle entries this long before their rows are deleted.
	purgeAfter = 14 * 24 * time.Hour

	// finalLineFeed is what a seal adds if the closed content does not end with a line feed.
	finalLineFeed = "\n"
)

// Fetch opens the content of one remote file. The Mirror closes the result.
type Fetch func(ctx context.Context) (io.ReadCloser, error)

// Store is the part of the state store the Mirror needs.
type Store interface {
	LiveEntryFor(ctx context.Context, cluster, node, remotePath string) (state.LiveEntry, bool, error)
	CommitLive(ctx context.Context, c state.LiveCommit) error
	RecordLiveError(ctx context.Context, entryID int64, cause error, now time.Time) error
	SettleLive(ctx context.Context, entryID int64) error
	LiveGenerations(ctx context.Context) ([]state.LiveGenerationInfo, error)
	MarkLiveRemoved(ctx context.Context, id int64, reason string, now time.Time) error
	PurgeLive(ctx context.Context, cutoff time.Time) (int64, error)
	RecordLiveCounter(ctx context.Context, cluster, node, name string, files, bytes int64) error
}

// Files is the part of the spool the Mirror needs.
type Files interface {
	Stage(src io.Reader, o spool.StageOptions) (*spool.Staged, error)
	AppendLive(relPath string, src io.Reader, create bool) (int64, error)
	LiveSize(relPath string) (int64, error)
	LiveUnterminated(relPath string) (bool, error)
	RemoveLive(relPath string) error
	ListLive() ([]spool.LiveFile, error)
}

// MirrorDeps holds what a Mirror works with. Store, Files and Log must not be nil and
// MaxContentBytes must be positive. MaxAges is the live_max_age of each cluster, and
// MaxAges.Default must be positive.
type MirrorDeps struct {
	Store           Store
	Files           Files
	MaxContentBytes int64
	MaxAges         config.MaxAges
	Log             *slog.Logger
}

// Job is one remote file that is due. RemotePath is the absolute path of the active file, and
// ListedModified and ListedSize are its listed version, which a refresh records as taken.
type Job struct {
	Cluster        string
	Node           string
	Service        string
	RemotePath     string
	ListedModified string
	ListedSize     int64
}

// Outcome says what a refresh or absorb did. Appended is the number of bytes appended, and Started
// the reason of a generation that began, or empty. Sealed is true if the entry was sealed. Dropped
// means nothing was committed. Retry means the version stays due and should wait for the next
// listing, and a Dropped outcome without Retry, which happens when the entry changed meanwhile, can
// be repeated at once.
type Outcome struct {
	Appended int64
	Started  string
	Sealed   bool
	Dropped  bool
	Retry    bool
	// ClosedNew is true if a seal recorded the closed version as a new pending row. It is false if
	// the version was known, so that its file belongs to the bulk lane.
	ClosedNew bool
}

// StoreClosed stores the closed file of an absorb in logs/. content is the staged, decoded file and
// size its length. The reader is valid only during the call, and the callback must not keep it. It
// has no result: the callback handles its own failures, because a failed store leaves the pending
// row for the bulk lane. live never builds a logs/ path.
type StoreClosed func(ctx context.Context, content io.Reader, size int64)

// Mirror keeps the live files and their state in step with the remote files. It is safe for
// concurrent use. It holds one lock per live entry, so that no removal hits a file during an append.
type Mirror struct {
	deps MirrorDeps

	mu sync.Mutex
	// locks holds one mutex per live entry that was locked during the lifetime of the process. It
	// grows by one small mutex per such entry and is not pruned, not even when the purge
	// deletes the entry.
	locks    map[int64]*sync.Mutex
	reported map[string]bool
}

// NewMirror returns a mirror.
//
// d holds the dependencies. It panics if d.MaxAges.Default is not positive: a zero default would
// treat every file as expired, and a validated configuration never yields one.
func NewMirror(d MirrorDeps) *Mirror {
	if d.MaxAges.Default <= 0 {
		panic("live.NewMirror: MaxAges.Default must be positive")
	}
	return &Mirror{deps: d, locks: make(map[int64]*sync.Mutex), reported: make(map[string]bool)}
}

// lock takes the lock of a live entry and returns the function that releases it.
func (m *Mirror) lock(id int64) (unlock func()) {
	m.mu.Lock()
	entryLock := m.locks[id]
	if entryLock == nil {
		entryLock = new(sync.Mutex)
		m.locks[id] = entryLock
	}
	m.mu.Unlock()
	entryLock.Lock()
	return entryLock.Unlock
}

// maxAge returns the live_max_age of a cluster.
func (m *Mirror) maxAge(cluster string) time.Duration {
	return m.deps.MaxAges.For(cluster)
}

// entryLog returns the logger with the attributes of an entry.
func (m *Mirror) entryLog(cluster, node, service, remotePath string) *slog.Logger {
	return m.deps.Log.With("cluster", cluster, "node", node, "service", service, "remote_path", remotePath)
}

// jobLog returns the logger with the attributes of a job.
func (m *Mirror) jobLog(job Job) *slog.Logger {
	return m.entryLog(job.Cluster, job.Node, job.Service, job.RemotePath)
}

// readEntry reads the entry of a job. It returns false, after logging a state error, if there is no
// entry.
func (m *Mirror) readEntry(ctx context.Context, job Job) (state.LiveEntry, bool) {
	entry, found, err := m.deps.Store.LiveEntryFor(ctx, job.Cluster, job.Node, job.RemotePath)
	if err != nil {
		m.jobLog(job).Error("live state not read", "error", err)
		return state.LiveEntry{}, false
	}
	return entry, found
}

// openEntry reads the entry of a job like readEntry, and returns false if it is sealed, because a
// closed file is absorbed only by an entry that is not sealed.
func (m *Mirror) openEntry(ctx context.Context, job Job) (state.LiveEntry, bool) {
	entry, found := m.readEntry(ctx, job)
	return entry, found && entry.SealedAt.IsZero()
}

// commit writes a commit even while the service shuts down, within a time limit, so that no
// appended bytes are left without their state.
func (m *Mirror) commit(ctx context.Context, c state.LiveCommit) error {
	bookkeeping, cancel := state.BookkeepingContext(ctx)
	defer cancel()
	return m.deps.Store.CommitLive(bookkeeping, c)
}

// closeStaged removes a staged file and logs a failure to do so.
func (m *Mirror) closeStaged(staged *spool.Staged, log *slog.Logger) {
	if err := staged.Close(); err != nil {
		log.Error("staged file not removed", "error", err)
	}
}

// stage streams a remote file into the temporary area and sums its content up. The scanner hashes
// the first offset bytes for the prefix check.
func (m *Mirror) stage(ctx context.Context, fetch Fetch, offset int64, o spool.StageOptions) (*spool.Staged, Content, error) {
	body, err := fetch(ctx)
	if err != nil {
		return nil, Content{}, err
	}
	defer body.Close()
	scanner := NewScanner(offset)
	o.Observer = scanner
	o.MaxContentBytes = m.deps.MaxContentBytes
	staged, err := m.deps.Files.Stage(body, o)
	if err != nil {
		return nil, Content{}, err
	}
	return staged, scanner.Result(), nil
}

// toEntry converts the state of an entry for Decide.
func toEntry(entry state.LiveEntry) Entry {
	converted := Entry{Offset: entry.Offset, PrefixSHA256: entry.PrefixSHA256, Sealed: !entry.SealedAt.IsZero()}
	if entry.Generation != nil {
		generation := toGeneration(*entry.Generation)
		converted.Generation = &generation
	}
	return converted
}

// toGeneration converts the state of a generation for Decide and Expired.
func toGeneration(g state.LiveGeneration) Generation {
	return Generation{
		Size: g.Size, CreatedAt: g.CreatedAt, LastAppendAt: g.LastAppendAt, ClosedAt: g.ClosedAt, RemovedAt: g.RemovedAt,
	}
}
