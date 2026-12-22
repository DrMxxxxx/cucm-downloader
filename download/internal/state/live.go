package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// migrationLive adds the live mode for growing files: the entries of the remote files, their
// generation files, and the column of a closed file that a live file absorbed. Table files is not
// rebuilt, so its rows, indexes and triggers stay as they are. The column "offset" is quoted because
// OFFSET is a keyword of SQL.
const migrationLive = `
	ALTER TABLE files ADD COLUMN merged_into TEXT;
	CREATE TABLE live_files (
		id                    INTEGER PRIMARY KEY,
		cluster               TEXT    NOT NULL,
		node                  TEXT    NOT NULL,
		service               TEXT    NOT NULL,
		remote_path           TEXT    NOT NULL,
		listed_modified       TEXT    NOT NULL DEFAULT '',
		listed_size           INTEGER NOT NULL DEFAULT -1,
		fetched_modified      TEXT    NOT NULL DEFAULT '',
		fetched_size          INTEGER NOT NULL DEFAULT -1,
		content_size          INTEGER NOT NULL DEFAULT 0,
		too_large_at          INTEGER,
		missing_full_listings INTEGER NOT NULL DEFAULT 0,
		"offset"              INTEGER NOT NULL DEFAULT 0,
		prefix_sha256         TEXT    NOT NULL,
		current_generation    INTEGER,
		sealed_at             INTEGER,
		seal_reason           TEXT    NOT NULL DEFAULT '',
		first_seen_at         INTEGER NOT NULL,
		last_seen_full_at     INTEGER,
		last_error            TEXT    NOT NULL DEFAULT '',
		last_error_at         INTEGER,
		UNIQUE (cluster, node, remote_path)
	);
	CREATE INDEX live_files_due ON live_files (cluster, node, missing_full_listings, id);
	CREATE TABLE live_generations (
		id             INTEGER PRIMARY KEY,
		live_id        INTEGER NOT NULL REFERENCES live_files (id),
		rel_path       TEXT    NOT NULL UNIQUE,
		start_offset   INTEGER NOT NULL,
		size           INTEGER NOT NULL,
		created_at     INTEGER NOT NULL,
		last_append_at INTEGER,
		closed_at      INTEGER,
		close_reason   TEXT    NOT NULL DEFAULT '',
		removed_at     INTEGER,
		remove_reason  TEXT    NOT NULL DEFAULT ''
	);
	CREATE INDEX live_generations_live ON live_generations (live_id);
	CREATE INDEX live_generations_open ON live_generations (id) WHERE removed_at IS NULL;`

// migrationNoMerge drops the column merged_into and its index: a closed call log is stored
// in logs/ like any closed file and is never absorbed. Rows that were merged keep their status and
// ingested_at, so they are not fetched again. No trigger, view or other index names the column. The
// index goes first, because SQLite refuses to drop a column that an index uses.
const migrationNoMerge = `
	DROP INDEX files_merged;
	ALTER TABLE files DROP COLUMN merged_into;`

// migrationRelPath indexes the stored path, so that the check whether a path records other content
// does not scan the table. The index of stored rows stays.
const migrationRelPath = `
	CREATE INDEX files_rel_path ON files (rel_path) WHERE rel_path IS NOT NULL;`

// Counter names of the live mode in node_counters. live_fetch counts fetches and the bytes
// transferred, live_append the appends and the bytes appended, and the others count events.
// live_unterminated counts the closed call logs that end without a line feed. live_incomplete
// counts the abandoned live files that ended with an incomplete line when they were removed.
const (
	CounterLiveFetch        = "live_fetch"
	CounterLiveAppend       = "live_append"
	CounterLiveGeneration   = "live_generation"
	CounterLiveMismatch     = "live_mismatch"
	CounterLiveVanished     = "live_vanished"
	CounterLiveRemoved      = "live_removed"
	CounterLiveOrphan       = "live_orphan"
	CounterLiveUnterminated = "live_unterminated"
	CounterLiveIncomplete   = "live_incomplete"
)

// The reasons why a live entry is sealed.
const (
	SealSuccessor         = "successor"
	SealSuccessorMismatch = "successor_mismatch"
)

// The reasons why a generation is closed. SealSuccessorMismatch is one of them too.
const (
	CloseRewritten = "rewritten"
	CloseExpired   = "expired"
	CloseMissing   = "missing"
	CloseSealed    = "sealed"
)

const (
	// EmptySHA256 is the SHA-256 of no bytes, the prefix hash of a file of which nothing was taken.
	EmptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

	// vanishedAfter is the number of consecutive full listings without a path after which an
	// unsealed entry counts as vanished.
	vanishedAfter = 2

	liveColumns = `e.id, e.cluster, e.node, e.service, e.remote_path, e.listed_modified, e.listed_size,
		e.fetched_modified, e.fetched_size, e.content_size, e.too_large_at, e.missing_full_listings,
		e."offset", e.prefix_sha256, e.sealed_at, e.seal_reason, e.first_seen_at, e.last_seen_full_at,
		e.last_error, e.last_error_at,
		g.id, g.rel_path, g.start_offset, g.size, g.created_at, g.last_append_at, g.closed_at,
		g.close_reason, g.removed_at, g.remove_reason`

	liveSelectSQL = `SELECT ` + liveColumns + `
		FROM live_files e LEFT JOIN live_generations g ON g.id = e.current_generation `

	liveEntrySQL = liveSelectSQL + `WHERE e.cluster = ? AND e.node = ? AND e.remote_path = ?`

	liveDueSQL = liveSelectSQL + `
		WHERE e.cluster = ? AND e.node = ? AND e.missing_full_listings = 0
			AND (e.fetched_modified <> e.listed_modified OR e.fetched_size <> e.listed_size)
		ORDER BY e.id`

	liveUpsertSQL = `
		INSERT INTO live_files (cluster, node, service, remote_path, listed_modified, listed_size,
			prefix_sha256, first_seen_at, last_seen_full_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (cluster, node, remote_path) DO UPDATE SET service = excluded.service,
			listed_modified = excluded.listed_modified, listed_size = excluded.listed_size,
			missing_full_listings = 0,
			last_seen_full_at = COALESCE(excluded.last_seen_full_at, live_files.last_seen_full_at)`

	liveUnsealedSQL = `
		SELECT id, remote_path, missing_full_listings FROM live_files
		WHERE cluster = ? AND node = ? AND service = ? AND sealed_at IS NULL`

	liveMissingSQL = `UPDATE live_files SET missing_full_listings = ? WHERE id = ?`

	liveSuccessorSQL = `SELECT 1 FROM live_files
		WHERE cluster = ? AND node = ? AND remote_path = ? AND sealed_at IS NULL`

	liveCurrentSQL = `SELECT cluster, node, current_generation FROM live_files WHERE id = ?`

	liveCloseSQL = `UPDATE live_generations SET closed_at = ?, close_reason = ?
		WHERE id = ? AND closed_at IS NULL`

	liveNewGenerationSQL = `
		INSERT INTO live_generations (live_id, rel_path, start_offset, size, created_at)
		VALUES (?, ?, ?, 0, ?)`

	liveAppendedSQL = `UPDATE live_generations SET size = size + ?, last_append_at = ? WHERE id = ?`

	liveEntryUpdateSQL = `
		UPDATE live_files SET fetched_modified = COALESCE(?, fetched_modified),
			fetched_size = COALESCE(?, fetched_size), content_size = COALESCE(?, content_size),
			too_large_at = ?, "offset" = ?, prefix_sha256 = ?, current_generation = ?,
			last_error = ?, last_error_at = ?
		WHERE id = ?`

	// A seal takes the fetched version as the listed one, so that the entry is due again only when a
	// later listing shows the active path with another version.
	liveSealSQL = `UPDATE live_files SET sealed_at = ?, seal_reason = ?,
		listed_modified = fetched_modified, listed_size = fetched_size WHERE id = ?`

	liveUnsealSQL = `UPDATE live_files SET sealed_at = NULL, seal_reason = '' WHERE id = ?`

	// A sealed entry whose listed version is gone takes the fetched version as the listed one again,
	// so that it is not due any more.
	liveSettleSQL = `UPDATE live_files SET listed_modified = fetched_modified, listed_size = fetched_size
		WHERE id = ? AND sealed_at IS NOT NULL`

	liveErrorSQL = `UPDATE live_files SET last_error = ?, last_error_at = ? WHERE id = ?`

	liveOpenGenerationsSQL = `
		SELECT g.id, g.live_id, g.rel_path, g.start_offset, g.size, g.created_at, g.last_append_at,
			g.closed_at, g.close_reason, e.cluster, e.node, e.remote_path, e.sealed_at IS NOT NULL,
			COALESCE(e.current_generation = g.id, 0)
		FROM live_generations g JOIN live_files e ON e.id = g.live_id
		WHERE g.removed_at IS NULL ORDER BY g.id`

	liveRemoveSQL = `UPDATE live_generations SET removed_at = ?, remove_reason = ?
		WHERE id = ? AND removed_at IS NULL`

	liveOwnerSQL = `SELECT e.cluster, e.node FROM live_generations g
		JOIN live_files e ON e.id = g.live_id WHERE g.id = ?`

	livePurgeable = `COALESCE(last_seen_full_at, first_seen_at) < ?1 AND NOT EXISTS (
		SELECT 1 FROM live_generations g WHERE g.live_id = live_files.id AND g.removed_at IS NULL)`

	// A removed generation that an entry still names as its current one stays, because a refresh
	// would otherwise take the entry for one without a generation. The generations of an entry that is
	// purged itself all go.
	purgeGenerationsSQL = `DELETE FROM live_generations
		WHERE (removed_at IS NOT NULL AND removed_at < ?1 AND id NOT IN (
				SELECT current_generation FROM live_files WHERE current_generation IS NOT NULL))
			OR live_id IN (SELECT id FROM live_files WHERE ` + livePurgeable + `)`

	purgeEntriesSQL = `DELETE FROM live_files WHERE ` + livePurgeable

	addCounterSQL = `
		INSERT INTO node_counters (cluster, node, name, files, bytes) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (cluster, node, name) DO UPDATE SET files = files + excluded.files,
			bytes = bytes + excluded.bytes`
)

// LiveGeneration is one generation file of a live entry. The zero time stands for an unset
// time.
type LiveGeneration struct {
	ID           int64
	RelPath      string
	StartOffset  int64
	Size         int64
	CreatedAt    time.Time
	LastAppendAt time.Time
	ClosedAt     time.Time
	CloseReason  string
	RemovedAt    time.Time
	RemoveReason string
}

// LiveEntry is the state of one remote file in the live mode. Generation is the current
// generation, or nil if there is none yet. FetchedSize is -1 and FetchedModified empty while nothing
// was taken. Offset is the number of remote bytes taken, always at a line end, and PrefixSHA256 the
// SHA-256 of those bytes.
type LiveEntry struct {
	ID                  int64
	Cluster             string
	Node                string
	Service             string
	RemotePath          string
	ListedModified      string
	ListedSize          int64
	FetchedModified     string
	FetchedSize         int64
	ContentSize         int64
	TooLargeAt          time.Time
	MissingFullListings int
	Offset              int64
	PrefixSHA256        string
	Generation          *LiveGeneration
	SealedAt            time.Time
	SealReason          string
	FirstSeenAt         time.Time
	LastSeenFullAt      time.Time
	LastError           string
	LastErrorAt         time.Time
}

// LiveListed is one active file of a listing.
type LiveListed struct {
	RemotePath string
	Modified   string
	Size       int64
}

// LiveDiscovery says what a listing changed. Vanished holds the paths that reached the limit of
// full listings without the file.
type LiveDiscovery struct {
	Vanished []string
}

// Route is what a successor candidate leads to.
type Route string

// The routes of a successor candidate.
const (
	// RouteKnown means a row of this version exists, so nothing happens.
	RouteKnown Route = "known"
	// RouteAbsorb means a live entry of the active path exists and is not sealed: the live lane appends
	// the tail, seals, and stores the closed file in logs/.
	RouteAbsorb Route = "absorb"
	// RouteClosed means the version is stored in logs/ as any closed file.
	RouteClosed Route = "closed"
)

// LiveVersion is the listing a fetch belongs to and the bytes it delivered.
type LiveVersion struct {
	Modified    string
	Size        int64
	ContentSize int64
}

// LiveNewGeneration starts a generation file.
type LiveNewGeneration struct {
	RelPath     string
	StartOffset int64
}

// LiveCommit is everything one refresh or absorb changes, committed in one transaction. Offset and
// PrefixSHA256 are always set; the other parts are optional. Version nil leaves the fetched version
// untouched. TooLarge sets too_large_at, otherwise it is cleared. Error is the new last_error, nil
// clears it. FetchBytes counts one fetch with that many transferred bytes if Fetched is true.
// CloseCurrent closes the current generation with that reason. NewGeneration starts a generation,
// which then receives Appended. Seal seals the entry and closes the generation that was used, with
// the reason that belongs to the seal. Mismatch counts a prefix mismatch. Closed records the closed
// version as a pending row of files, on every seal that carries it; if ClosedNew is not nil,
// CommitLive sets it to true when that row is new and to false when the version was known, so that
// its file belongs to the bulk lane. Unterminated counts a closed call log that ends without a line
// feed. Unseal makes a sealed entry open again, for a file that was rewritten after its seal.
type LiveCommit struct {
	EntryID       int64
	Now           time.Time
	Version       *LiveVersion
	Offset        int64
	PrefixSHA256  string
	TooLarge      bool
	Error         error
	Fetched       bool
	FetchBytes    int64
	CloseCurrent  string
	NewGeneration *LiveNewGeneration
	Appended      int64
	Seal          string
	Mismatch      bool
	Closed        *DiscoveredFile
	ClosedNew     *bool
	Unterminated  bool
	Unseal        bool
}

// LiveGenerationInfo is a generation that is still on disk, with the entry it belongs to.
type LiveGenerationInfo struct {
	LiveGeneration
	LiveID     int64
	Cluster    string
	Node       string
	RemotePath string
	Sealed     bool
	Current    bool
}

// DiscoverLive records the active files of one listing in a single transaction.
//
// cluster, node and service name the listing, files are its active files, and full marks it as a
// complete listing. now is the time of the listing.
//
// A listed path becomes an entry, or has its listed version updated and its missing count reset;
// in a full listing it counts as seen. In a full listing every unsealed entry of the service whose
// path is not listed gets its missing count raised. An entry that reaches two is counted as
// vanished once, in the same transaction.
//
// selected tells whether the configuration still selects the file of an entry. An entry that it does
// not select is left out of that accounting, because its file may still exist on the node while it
// is no longer listed here. A nil selected selects every entry.
//
// It returns the paths that vanished. On error nothing is changed.
func (s *Store) DiscoverLive(ctx context.Context, cluster, node, service string, files []LiveListed, full bool, now time.Time, selected func(remotePath string) bool) (LiveDiscovery, error) {
	var result LiveDiscovery
	err := withTx(ctx, s.db, func(tx *sql.Tx) error {
		seenFull := sql.NullInt64{}
		if full {
			seenFull = optionalMillis(now)
		}
		listed := make(map[string]bool, len(files))
		for _, file := range files {
			listed[file.RemotePath] = true
			if _, err := tx.ExecContext(ctx, liveUpsertSQL, cluster, node, service, file.RemotePath,
				file.Modified, file.Size, EmptySHA256, now.UnixMilli(), seenFull); err != nil {
				return err
			}
		}
		if !full {
			return nil
		}
		var err error
		result.Vanished, err = countMissing(ctx, tx, cluster, node, service, listed, selected)
		return err
	})
	if err != nil {
		return LiveDiscovery{}, fmt.Errorf("state: discover live: %w", err)
	}
	return result, nil
}

// missingEntry is an unsealed entry that a full listing did not show.
type missingEntry struct {
	id    int64
	path  string
	count int
}

// countMissing raises the missing count of the unsealed entries that a full listing did not show
// and returns the paths that just reached vanishedAfter.
func countMissing(ctx context.Context, tx *sql.Tx, cluster, node, service string, listed map[string]bool, selected func(string) bool) ([]string, error) {
	absent, err := absentEntries(ctx, tx, cluster, node, service, listed, selected)
	if err != nil {
		return nil, err
	}
	var vanished []string
	for _, entry := range absent {
		if _, err := tx.ExecContext(ctx, liveMissingSQL, entry.count+1, entry.id); err != nil {
			return nil, err
		}
		if entry.count+1 == vanishedAfter {
			vanished = append(vanished, entry.path)
		}
	}
	return vanished, addCounter(ctx, tx, cluster, node, CounterLiveVanished, int64(len(vanished)), 0)
}

func absentEntries(ctx context.Context, tx *sql.Tx, cluster, node, service string, listed map[string]bool, selected func(string) bool) ([]missingEntry, error) {
	var absent []missingEntry
	err := eachRow(ctx, tx, liveUnsealedSQL, []any{cluster, node, service}, func(rows *sql.Rows) error {
		var entry missingEntry
		if err := rows.Scan(&entry.id, &entry.path, &entry.count); err != nil {
			return err
		}
		if !listed[entry.path] && (selected == nil || selected(entry.path)) {
			absent = append(absent, entry)
		}
		return nil
	})
	return absent, err
}

// addCounter adds to a named counter of a node. Nothing is written for a zero change.
func addCounter(ctx context.Context, tx *sql.Tx, cluster, node, name string, files, bytes int64) error {
	if files == 0 && bytes == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, addCounterSQL, cluster, node, name, files, bytes)
	return err
}

// RecordLiveCounter adds to a live counter of a node outside a commit, for events that have no
// entry, such as an orphan file that was removed.
//
// name is one of the CounterLive names, and files and bytes are the amounts to add.
//
// It returns a database error, if any.
func (s *Store) RecordLiveCounter(ctx context.Context, cluster, node, name string, files, bytes int64) error {
	if _, err := s.db.ExecContext(ctx, addCounterSQL, cluster, node, name, files, bytes); err != nil {
		return fmt.Errorf("state: record live counter: %w", err)
	}
	return nil
}

// LiveEntryFor returns the entry of an active file.
//
// It returns false if the store holds no such entry, and a database error, if any.
func (s *Store) LiveEntryFor(ctx context.Context, cluster, node, remotePath string) (LiveEntry, bool, error) {
	entries, err := s.queryLive(ctx, liveEntrySQL, cluster, node, remotePath)
	if err != nil {
		return LiveEntry{}, false, fmt.Errorf("state: live entry: %w", err)
	}
	if len(entries) == 0 {
		return LiveEntry{}, false, nil
	}
	return entries[0], true, nil
}

// DueLive returns the entries of a node, sealed or not, whose listed version differs from the
// version last fetched, or that were never fetched, and that are not counted as missing, ordered by
// ID. After a restart it shows again which refreshes are due.
//
// It returns a database error, if any.
func (s *Store) DueLive(ctx context.Context, cluster, node string) ([]LiveEntry, error) {
	entries, err := s.queryLive(ctx, liveDueSQL, cluster, node)
	if err != nil {
		return nil, fmt.Errorf("state: due live: %w", err)
	}
	return entries, nil
}

func (s *Store) queryLive(ctx context.Context, query string, args ...any) ([]LiveEntry, error) {
	var entries []LiveEntry
	err := eachRow(ctx, s.db, query, args, func(rows *sql.Rows) error {
		entry, err := scanLive(rows)
		if err != nil {
			return err
		}
		entries = append(entries, entry)
		return nil
	})
	return entries, err
}

// liveTimes holds the nullable time columns of an entry.
type liveTimes struct {
	tooLarge, sealed, firstSeen, fullSeen, errorAt sql.NullInt64
}

func scanLive(rows *sql.Rows) (LiveEntry, error) {
	var (
		entry      LiveEntry
		times      liveTimes
		generation liveGenerationColumns
	)
	err := rows.Scan(&entry.ID, &entry.Cluster, &entry.Node, &entry.Service, &entry.RemotePath,
		&entry.ListedModified, &entry.ListedSize, &entry.FetchedModified, &entry.FetchedSize,
		&entry.ContentSize, &times.tooLarge, &entry.MissingFullListings, &entry.Offset,
		&entry.PrefixSHA256, &times.sealed, &entry.SealReason, &times.firstSeen, &times.fullSeen,
		&entry.LastError, &times.errorAt,
		&generation.id, &generation.relPath, &generation.start, &generation.size, &generation.created,
		&generation.lastAppend, &generation.closed, &generation.closeReason, &generation.removed,
		&generation.removeReason)
	if err != nil {
		return LiveEntry{}, err
	}
	entry.TooLargeAt = optionalTime(times.tooLarge)
	entry.SealedAt = optionalTime(times.sealed)
	entry.FirstSeenAt = optionalTime(times.firstSeen)
	entry.LastSeenFullAt = optionalTime(times.fullSeen)
	entry.LastErrorAt = optionalTime(times.errorAt)
	entry.Generation = generation.value()
	return entry, nil
}

// liveGenerationColumns holds the columns of the current generation, which are NULL without one.
type liveGenerationColumns struct {
	id                          sql.NullInt64
	relPath                     sql.NullString
	start, size                 sql.NullInt64
	created, lastAppend, closed sql.NullInt64
	closeReason                 sql.NullString
	removed                     sql.NullInt64
	removeReason                sql.NullString
}

func (c liveGenerationColumns) value() *LiveGeneration {
	if !c.id.Valid {
		return nil
	}
	return &LiveGeneration{
		ID:           c.id.Int64,
		RelPath:      c.relPath.String,
		StartOffset:  c.start.Int64,
		Size:         c.size.Int64,
		CreatedAt:    optionalTime(c.created),
		LastAppendAt: optionalTime(c.lastAppend),
		ClosedAt:     optionalTime(c.closed),
		CloseReason:  c.closeReason.String,
		RemovedAt:    optionalTime(c.removed),
		RemoveReason: c.removeReason.String,
	}
}

// RouteSuccessor decides what a closed file does that may be the successor of an active file. A row
// of the version makes it known, and in a full listing it then counts as seen exactly as Discover
// does, so that the purge keeps the row while CUCM lists the file. Otherwise an unsealed entry of
// activePath makes it an absorb, and everything else a closed file for logs/.
//
// key is the closed version, activePath the path of the active file, full says whether the listing
// is complete, and now is its time.
//
// It returns the route, or a database error.
func (s *Store) RouteSuccessor(ctx context.Context, key FileKey, activePath string, full bool, now time.Time) (Route, error) {
	route := RouteClosed
	err := withTx(ctx, s.db, func(tx *sql.Tx) error {
		known, err := rowExists(ctx, tx, fileExistsSQL, keyArgs(key)...)
		if err != nil {
			return err
		}
		if known {
			route = RouteKnown
			if !full {
				return nil
			}
			_, err = tx.ExecContext(ctx, seenInFullListingSQL, append([]any{now.UnixMilli()}, keyArgs(key)...)...)
			return err
		}
		absorb, err := rowExists(ctx, tx, liveSuccessorSQL, key.Cluster, key.Node, activePath)
		if absorb {
			route = RouteAbsorb
		}
		return err
	})
	if err != nil {
		return "", fmt.Errorf("state: route successor %s: %w", key.RemotePath, err)
	}
	return route, nil
}

// rowExists reports whether a query that selects the constant 1 finds a row.
func rowExists(ctx context.Context, tx *sql.Tx, query string, args ...any) (bool, error) {
	var found int
	err := tx.QueryRowContext(ctx, query, args...).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// CommitLive writes the result of one refresh or absorb in a single transaction: the offset
// and prefix hash, the generation rows, the counters, and for a seal the seal and the pending row
// of the closed file, which the bulk lane then fetches.
//
// c says what changes. An unknown entry returns ErrNotFound.
//
// It returns a database error, if any. On error nothing is changed.
func (s *Store) CommitLive(ctx context.Context, c LiveCommit) error {
	err := withTx(ctx, s.db, func(tx *sql.Tx) error {
		var cluster, node string
		var current sql.NullInt64
		err := tx.QueryRowContext(ctx, liveCurrentSQL, c.EntryID).Scan(&cluster, &node, &current)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		generation, err := commitGenerations(ctx, tx, c, current)
		if err != nil {
			return err
		}
		if err := updateLiveEntry(ctx, tx, c, generation); err != nil {
			return err
		}
		if err := commitSeal(ctx, tx, c, generation); err != nil {
			return err
		}
		if c.Unseal {
			if _, err := tx.ExecContext(ctx, liveUnsealSQL, c.EntryID); err != nil {
				return err
			}
		}
		return commitCounters(ctx, tx, c, cluster, node)
	})
	if err != nil {
		return fmt.Errorf("state: commit live: %w", err)
	}
	return nil
}

// commitGenerations closes the current generation, starts a new one and adds the appended bytes. It
// returns the ID of the generation that is current afterwards, or 0 for none.
func commitGenerations(ctx context.Context, tx *sql.Tx, c LiveCommit, current sql.NullInt64) (int64, error) {
	generation := current.Int64
	if c.CloseCurrent != "" && current.Valid {
		if _, err := tx.ExecContext(ctx, liveCloseSQL, c.Now.UnixMilli(), c.CloseCurrent, generation); err != nil {
			return 0, err
		}
	}
	if c.NewGeneration != nil {
		inserted, err := tx.ExecContext(ctx, liveNewGenerationSQL, c.EntryID, c.NewGeneration.RelPath,
			c.NewGeneration.StartOffset, c.Now.UnixMilli())
		if err != nil {
			return 0, err
		}
		if generation, err = inserted.LastInsertId(); err != nil {
			return 0, err
		}
	}
	if c.Appended > 0 && generation != 0 {
		_, err := tx.ExecContext(ctx, liveAppendedSQL, c.Appended, c.Now.UnixMilli(), generation)
		return generation, err
	}
	return generation, nil
}

func updateLiveEntry(ctx context.Context, tx *sql.Tx, c LiveCommit, generation int64) error {
	var modified, size, content, tooLarge, current, errorAt any
	if c.Version != nil {
		modified, size, content = c.Version.Modified, c.Version.Size, c.Version.ContentSize
	}
	if c.TooLarge {
		tooLarge = c.Now.UnixMilli()
	}
	if generation != 0 {
		current = generation
	}
	if c.Error != nil {
		errorAt = c.Now.UnixMilli()
	}
	_, err := tx.ExecContext(ctx, liveEntryUpdateSQL, modified, size, content, tooLarge, c.Offset,
		c.PrefixSHA256, current, errorText(c.Error), errorAt, c.EntryID)
	return err
}

// commitSeal seals the entry, closes the generation that was used and records the closed version as
// a pending row. discoverFile counts it in file_counts through the insert trigger.
func commitSeal(ctx context.Context, tx *sql.Tx, c LiveCommit, generation int64) error {
	if c.Seal == "" {
		return nil
	}
	reason := CloseSealed
	if c.Seal == SealSuccessorMismatch {
		reason = SealSuccessorMismatch
	}
	if generation != 0 {
		if _, err := tx.ExecContext(ctx, liveCloseSQL, c.Now.UnixMilli(), reason, generation); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, liveSealSQL, c.Now.UnixMilli(), c.Seal, c.EntryID); err != nil {
		return err
	}
	if c.Closed == nil {
		return nil
	}
	inserted, err := recordClosed(ctx, tx, c.Closed, c.Now)
	if c.ClosedNew != nil {
		*c.ClosedNew = inserted
	}
	return err
}

// recordClosed inserts the closed version as a pending row, like a listing would, and reports whether
// the row is new. A known version stays as it is.
func recordClosed(ctx context.Context, tx *sql.Tx, closed *DiscoveredFile, now time.Time) (bool, error) {
	statements, err := prepareDiscover(ctx, tx)
	if err != nil {
		return false, err
	}
	defer statements.close()
	var result DiscoverResult
	err = statements.discoverFile(ctx, closed, false, now, &result)
	return result.New > 0, err
}

func commitCounters(ctx context.Context, tx *sql.Tx, c LiveCommit, cluster, node string) error {
	steps := []struct {
		name         string
		files, bytes int64
	}{
		{CounterLiveFetch, boolCount(c.Fetched), c.FetchBytes},
		{CounterLiveAppend, boolCount(c.Appended > 0), c.Appended},
		{CounterLiveGeneration, boolCount(c.NewGeneration != nil), 0},
		{CounterLiveMismatch, boolCount(c.Mismatch), 0},
		{CounterLiveUnterminated, boolCount(c.Unterminated), 0},
	}
	for _, step := range steps {
		if err := addCounter(ctx, tx, cluster, node, step.name, step.files, step.bytes); err != nil {
			return err
		}
	}
	return nil
}

func boolCount(value bool) int64 {
	if value {
		return 1
	}
	return 0
}

// RecordLiveError records why a refresh failed, without changing the fetched version, so that the
// next listing tries again.
//
// entryID selects the entry, cause is the failure, of which at most 500 bytes are kept, and now is
// its time.
//
// It returns a database error, if any.
func (s *Store) RecordLiveError(ctx context.Context, entryID int64, cause error, now time.Time) error {
	if _, err := s.db.ExecContext(ctx, liveErrorSQL, errorText(cause), now.UnixMilli(), entryID); err != nil {
		return fmt.Errorf("state: record live error: %w", err)
	}
	return nil
}

// SettleLive makes a sealed entry take its fetched version as the listed one, so that it is not due
// until a later listing shows another version. It does nothing for an entry that is not sealed.
//
// entryID selects the entry.
//
// It returns a database error, if any.
func (s *Store) SettleLive(ctx context.Context, entryID int64) error {
	if _, err := s.db.ExecContext(ctx, liveSettleSQL, entryID); err != nil {
		return fmt.Errorf("state: settle live: %w", err)
	}
	return nil
}

// LiveGenerations returns the generations that are not removed yet, with the entry each belongs to,
// ordered by ID.
//
// It returns a database error, if any.
func (s *Store) LiveGenerations(ctx context.Context) ([]LiveGenerationInfo, error) {
	var generations []LiveGenerationInfo
	err := eachRow(ctx, s.db, liveOpenGenerationsSQL, nil, func(rows *sql.Rows) error {
		var info LiveGenerationInfo
		var created int64
		var lastAppend, closed sql.NullInt64
		err := rows.Scan(&info.ID, &info.LiveID, &info.RelPath, &info.StartOffset, &info.Size, &created,
			&lastAppend, &closed, &info.CloseReason, &info.Cluster, &info.Node, &info.RemotePath,
			&info.Sealed, &info.Current)
		if err != nil {
			return err
		}
		info.CreatedAt = fromMillis(created)
		info.LastAppendAt = optionalTime(lastAppend)
		info.ClosedAt = optionalTime(closed)
		generations = append(generations, info)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("state: live generations: %w", err)
	}
	return generations, nil
}

// MarkLiveRemoved records that the file of a generation is gone and counts it.
//
// id selects the generation, reason says why (sealed, superseded or idle), and now becomes
// removed_at. A generation that is already removed is left as it is and not counted again.
//
// It returns ErrNotFound for an unknown id, or a database error.
func (s *Store) MarkLiveRemoved(ctx context.Context, id int64, reason string, now time.Time) error {
	err := withTx(ctx, s.db, func(tx *sql.Tx) error {
		var cluster, node string
		err := tx.QueryRowContext(ctx, liveOwnerSQL, id).Scan(&cluster, &node)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		updated, err := tx.ExecContext(ctx, liveRemoveSQL, now.UnixMilli(), reason, id)
		if err != nil {
			return err
		}
		changed, err := updated.RowsAffected()
		if err != nil || changed == 0 {
			return err
		}
		return addCounter(ctx, tx, cluster, node, CounterLiveRemoved, 1, 0)
	})
	if err != nil {
		return fmt.Errorf("state: mark live removed %d: %w", id, err)
	}
	return nil
}

// PurgeLive deletes live rows that no longer serve a purpose: generations removed before
// the cutoff, and entries that no full listing showed since the cutoff and that have no generation
// on disk, with their generations.
//
// cutoff is exclusive.
//
// It returns the number of deleted rows, or a database error. On error nothing is changed.
func (s *Store) PurgeLive(ctx context.Context, cutoff time.Time) (int64, error) {
	var purged int64
	err := withTx(ctx, s.db, func(tx *sql.Tx) error {
		for _, statement := range []string{purgeGenerationsSQL, purgeEntriesSQL} {
			result, err := tx.ExecContext(ctx, statement, cutoff.UnixMilli())
			if err != nil {
				return err
			}
			count, err := result.RowsAffected()
			if err != nil {
				return err
			}
			purged += count
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("state: purge live: %w", err)
	}
	return purged, nil
}
