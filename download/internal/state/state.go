// Package state persists file versions and service status in SQLite.
//
// A row exists per file version, not per file name, because CUCM may reuse a name. Time always
// arrives as a parameter and is stored as UTC Unix milliseconds, so the store reads no clock.
package state

import (
	"errors"
	"time"
)

// Status is the persisted state of a file version. A running download is not a state: it stays
// pending, so a crash can never leave a file that merely looks done.
type Status string

// The states of a file version.
const (
	StatusPending  Status = "pending"
	StatusFailed   Status = "failed"
	StatusStored   Status = "stored"
	StatusLost     Status = "lost"
	StatusIngested Status = "ingested"
	// StatusEvicting records the intent to delete an unread file. It is set before the delete, so
	// that a crash or a failed write afterwards can never make the file count as ingested.
	StatusEvicting Status = "evicting"
	StatusEvicted  Status = "evicted"
)

// The reasons for deleting a file the Agent has not read.
const (
	// EvictMaxAge marks a file that passed its maximum age in the buffer.
	EvictMaxAge = "max_age"
	// EvictBufferFull marks a file deleted to free disk space.
	EvictBufferFull = "buffer_full"
)

// MaxAttempts is the number of failed attempts after which a file version becomes lost.
const MaxAttempts = 10

const (
	reasonSuperseded        = "superseded"
	reasonAttemptsExhausted = "attempts_exhausted"
)

var (
	// ErrNotFound reports a file version the store does not hold.
	ErrNotFound = errors.New("file version not found")
	// ErrInvalidTransition reports a state change the file version's status does not allow.
	ErrInvalidTransition = errors.New("invalid state transition")
	// ErrNotWritable reports a database that cannot be opened for writing.
	ErrNotWritable = errors.New("state database not writable")
)

// FileKey identifies a file version. The name alone never does, because CUCM may reuse it.
// RemoteModified is the raw text from CUCM and is never parsed.
type FileKey struct {
	Cluster        string
	Node           string
	RemotePath     string
	RemoteModified string
	RemoteSize     int64
}

// DiscoveredFile is one entry of a listing.
type DiscoveredFile struct {
	Key      FileKey
	Service  string
	Name     string
	Priority int
	// RenamePrefix is the rotation family of the file: its path up to and including the dot before
	// the trailing number, such as /var/log/active/audit/vos/vos-audit.log. Empty if the name is
	// not a numbered rotated file.
	RenamePrefix string
}

// DiscoverResult counts what one Discover call changed. Renamed counts the files that were not
// recorded because the same content is already known under another number of their family.
type DiscoverResult struct {
	New        int
	Superseded int
	Renamed    int
}

// Task is a file version that is due for a download attempt.
type Task struct {
	Key         FileKey
	Service     string
	Name        string
	Priority    int
	Attempts    int
	FirstSeenAt time.Time
}

// StoredInfo describes a file after the spool committed it.
type StoredInfo struct {
	RelPath string
	SHA256  string
	Size    int64
}

// StoredFile is a file version in status stored or evicting. EvictReason is empty for stored.
type StoredFile struct {
	ID          int64
	Key         FileKey
	RelPath     string
	Size        int64
	StoredAt    time.Time
	EvictReason string
}

// DiskStatus is the latest result of the disk check.
type DiskStatus struct {
	Level     string
	FreeBytes uint64
	Since     time.Time
	CheckedAt time.Time
	Error     string
}

// SweepStatus is the latest result of a retention sweep.
type SweepStatus struct {
	At         time.Time
	Ingested   int
	Evicted    int
	Failed     int
	PurgedRows int64
	PrunedDirs int
	Error      string
}

// ClusterReport sums up the file versions of one cluster.
type ClusterReport struct {
	Cluster         string
	Pending         int64
	Failed          int64
	Stored          int64
	Lost            int64
	Ingested        int64
	Evicting        int64
	Evicted         int64
	StoredBytes     int64
	OldestOpenAge   time.Duration
	OldestStoredAge time.Duration
	// TopologyAt is the last successful refresh of the node list. A non-empty TopologyError means
	// the stored list is stale.
	TopologyAt    time.Time
	TopologyError string
	// PausedUntil is set while the cluster waits after a rejected login or a missing right.
	PausedUntil time.Time
	PauseReason string
	// InsecureSkipVerify is not stored in the database. The status command fills it in from the
	// configuration, so that a cluster without TLS verification is visible.
	InsecureSkipVerify bool
}

// Counter is a cumulative count with the bytes and milliseconds that belong to it.
type Counter struct {
	Files  int64
	Bytes  int64
	Millis int64
}

// NodeReport sums up one node. The counters are cumulative and survive a restart. Queue counts the
// pending and failed file versions, and OldestSDLQueueAge is the age of the oldest of them that is
// an SDL file.
type NodeReport struct {
	Cluster           string
	Node              string
	Usage             string
	Reachable         bool
	Error             string
	LastListingAt     time.Time
	Queue             int64
	OldestSDLQueueAge time.Duration
	GapsSuspected     int
	GapsConfirmed     int
	SDLHorizon        time.Duration
	// Services are the last known service states by service name, ServicesCheckedAt is the time of
	// the latest AST check, and ServicesError says why that check had no current data, or is empty.
	Services          []ServiceState
	ServicesCheckedAt time.Time
	ServicesError     string
	// SDLAlarm is not stored in the database. The status command fills it in from the horizon and
	// the configured sdl_deadline.
	SDLAlarm  string
	Stored    Counter
	Failed    Counter
	Lost      Counter
	Ingested  Counter
	Empty     Counter
	Evicted   Counter
	Downloads Counter
	// Live sums up the live mode of the node.
	Live LiveReport
}

// LiveError is the last error of a live entry that has one.
type LiveError struct {
	RemotePath string
	Error      string
}

// LiveReport sums up the live mode of one node. Files counts the entries that are not sealed,
// Generations and Bytes the generation files still on disk. The other fields are cumulative counters
// that survive a restart. Errors lists the entries with an error.
type LiveReport struct {
	Files              int64
	Generations        int64
	Bytes              int64
	Fetches            int64
	FetchedBytes       int64
	AppendedBytes      int64
	GenerationsStarted int64
	Mismatches         int64
	Removed            int64
	Vanished           int64
	Orphans            int64
	Unterminated       int64
	Incomplete         int64
	Errors             []LiveError
}

// Report is the operational overview shown by the status command.
type Report struct {
	GeneratedAt time.Time
	Heartbeat   time.Time
	Disk        DiskStatus
	Sweep       SweepStatus
	Clusters    []ClusterReport
	Nodes       []NodeReport
}
