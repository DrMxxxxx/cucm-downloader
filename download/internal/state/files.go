package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	maxErrorBytes = 500

	keyCondition = `cluster = ? AND node = ? AND remote_path = ?
		AND remote_modified = ? AND remote_size = ?`

	insertFileSQL = `
		INSERT INTO files (cluster, node, remote_path, remote_modified, remote_size,
			service, name, priority, status, first_seen_at, next_attempt_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)
		ON CONFLICT (cluster, node, remote_path, remote_modified, remote_size) DO NOTHING`

	supersedeSQL = `
		UPDATE files SET status = 'lost', lost_reason = ?, lost_at = ?
		WHERE cluster = ? AND node = ? AND remote_path = ?
			AND status IN ('pending', 'failed')
			AND NOT (remote_modified = ? AND remote_size = ?)`

	seenInFullListingSQL = `UPDATE files SET last_seen_full_at = ? WHERE ` + keyCondition

	nextTasksSQL = `
		SELECT remote_path, remote_modified, remote_size, service, name, priority, attempts,
			first_seen_at
		FROM files
		WHERE cluster = ? AND node = ? AND status IN ('pending', 'failed') AND next_attempt_at <= ?
		ORDER BY priority, first_seen_at, id
		LIMIT ?`

	lookupFileSQL = `SELECT id, status, attempts, lost_reason FROM files WHERE ` + keyCondition

	markStoredSQL = `
		UPDATE files SET status = 'stored', rel_path = ?, sha256 = ?, stored_size = ?,
			stored_at = ?, lost_reason = NULL, lost_at = NULL
		WHERE id = ?`

	// An empty version has no file, so it holds no path and no hash. It is handled at once.
	markEmptySQL = `
		UPDATE files SET status = 'ingested', rel_path = NULL, sha256 = NULL, stored_size = 0,
			stored_at = ?1, ingested_at = ?1, lost_reason = NULL, lost_at = NULL
		WHERE id = ?2`

	markRetrySQL = `
		UPDATE files SET status = 'failed', attempts = ?, last_error = ?, next_attempt_at = ?
		WHERE id = ?`

	markExhaustedSQL = `
		UPDATE files SET status = 'lost', attempts = ?, last_error = ?, lost_reason = ?, lost_at = ?
		WHERE id = ?`

	fileExistsSQL = `SELECT 1 FROM files WHERE ` + keyCondition

	// familyRowsSQL finds rows of the same content under a path range. The range uses the unique index.
	familyRowsSQL = `
		SELECT remote_path FROM files
		WHERE cluster = ? AND node = ? AND remote_path >= ? AND remote_path < ?
			AND remote_modified = ? AND remote_size = ?
			AND status IN ('stored', 'ingested', 'evicting', 'evicted')`

	markLostSQL = `UPDATE files SET status = 'lost', lost_reason = ?, lost_at = ? WHERE id = ?`
)

// retryDelays holds the wait after the first, second and following failures. The last entry
// applies to every further failure.
var retryDelays = []time.Duration{
	1 * time.Minute,
	2 * time.Minute,
	4 * time.Minute,
	8 * time.Minute,
	16 * time.Minute,
	32 * time.Minute,
	60 * time.Minute,
}

// Discover records one listing in a single transaction.
//
// A key already known stays unchanged in every state, so nothing is resurrected. A new key becomes
// pending, and every pending or failed row of the same path with another key becomes lost with
// reason superseded. Stored rows are never touched.
//
// ctx cancels the transaction, files is the listing, and full marks it as a complete listing, which
// sets last_seen_full_at of every listed key. now is the time of the listing.
//
// A new key with a RenamePrefix is not recorded if a row of its family (same node, a path of the
// prefix plus digits, same modifiedDate and size) holds obtained content. That row counts as seen
// in a full listing, and the file counts as renamed.
//
// It returns the number of new, superseded and renamed rows. On error nothing is changed, and a
// RenamePrefix that does not fit the path is an error.
func (s *Store) Discover(ctx context.Context, files []DiscoveredFile, full bool, now time.Time) (DiscoverResult, error) {
	var result DiscoverResult
	err := withTx(ctx, s.db, func(tx *sql.Tx) error {
		statements, err := prepareDiscover(ctx, tx)
		if err != nil {
			return err
		}
		defer statements.close()
		for index := range files {
			if err := statements.discoverFile(ctx, &files[index], full, now, &result); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return DiscoverResult{}, fmt.Errorf("state: discover: %w", err)
	}
	return result, nil
}

// discoverStatements are the statements of one Discover call, prepared once per transaction so that
// a listing of thousands of files does not parse the same SQL for every file.
type discoverStatements struct {
	insert, supersede, seen, exists, family *sql.Stmt
}

// prepareDiscover prepares the statements in tx. It closes the ones already prepared if one fails.
func prepareDiscover(ctx context.Context, tx *sql.Tx) (*discoverStatements, error) {
	statements := &discoverStatements{}
	targets := []struct {
		statement **sql.Stmt
		query     string
	}{
		{&statements.insert, insertFileSQL},
		{&statements.supersede, supersedeSQL},
		{&statements.seen, seenInFullListingSQL},
		{&statements.exists, fileExistsSQL},
		{&statements.family, familyRowsSQL},
	}
	for _, target := range targets {
		statement, err := tx.PrepareContext(ctx, target.query)
		if err != nil {
			statements.close()
			return nil, err
		}
		*target.statement = statement
	}
	return statements, nil
}

// close releases every statement that was prepared. The transaction would release them as well, but
// closing them here keeps that independent of the transaction's end.
func (d *discoverStatements) close() {
	for _, statement := range []*sql.Stmt{d.insert, d.supersede, d.seen, d.exists, d.family} {
		if statement != nil {
			_ = statement.Close()
		}
	}
}

func (d *discoverStatements) discoverFile(ctx context.Context, file *DiscoveredFile, full bool, now time.Time, result *DiscoverResult) error {
	key := file.Key
	nowMillis := now.UnixMilli()
	renamed, err := d.renamedFile(ctx, file, full, nowMillis)
	if err != nil {
		return err
	}
	if renamed {
		result.Renamed++
		return nil
	}
	inserted, err := d.insert.ExecContext(ctx,
		key.Cluster, key.Node, key.RemotePath, key.RemoteModified, key.RemoteSize,
		file.Service, file.Name, file.Priority, nowMillis, nowMillis)
	if err != nil {
		return err
	}
	isNew, err := inserted.RowsAffected()
	if err != nil {
		return err
	}
	if isNew > 0 {
		result.New++
		superseded, err := d.supersedeOlder(ctx, key, nowMillis)
		if err != nil {
			return err
		}
		result.Superseded += superseded
	}
	if !full {
		return nil
	}
	_, err = d.seen.ExecContext(ctx, append([]any{nowMillis}, keyArgs(key)...)...)
	return err
}

// renamedFile reports whether file is a known content under another number, and marks the rows of
// that content as seen if the listing is full. A key that already exists is never renamed.
func (d *discoverStatements) renamedFile(ctx context.Context, file *DiscoveredFile, full bool, nowMillis int64) (bool, error) {
	key := file.Key
	if file.RenamePrefix == "" {
		return false, nil
	}
	if err := checkRenamePrefix(file); err != nil {
		return false, err
	}
	var known int
	err := d.exists.QueryRowContext(ctx, keyArgs(key)...).Scan(&known)
	if err == nil {
		return false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	paths, err := d.familyPaths(ctx, file)
	if err != nil || len(paths) == 0 {
		return false, err
	}
	if !full {
		return true, nil
	}
	for _, familyPath := range paths {
		familyKey := key
		familyKey.RemotePath = familyPath
		args := append([]any{nowMillis}, keyArgs(familyKey)...)
		if _, err := d.seen.ExecContext(ctx, args...); err != nil {
			return false, err
		}
	}
	return true, nil
}

// checkRenamePrefix rejects a prefix that is not the path up to a dot followed by only digits.
func checkRenamePrefix(file *DiscoveredFile) error {
	prefix := file.RenamePrefix
	number, found := strings.CutPrefix(file.Key.RemotePath, prefix)
	if !found || !strings.HasSuffix(prefix, ".") || !isDigits(number) {
		return fmt.Errorf("rename prefix %q does not fit path %q", prefix, file.Key.RemotePath)
	}
	return nil
}

// familyPaths returns the paths of the rows that hold the content of file under another number.
func (d *discoverStatements) familyPaths(ctx context.Context, file *DiscoveredFile) ([]string, error) {
	key := file.Key
	prefix := file.RenamePrefix
	// The prefix ends in a dot, and the slash is the next byte, so the range holds all paths of the prefix.
	upper := prefix[:len(prefix)-1] + "/"
	args := []any{key.Cluster, key.Node, prefix, upper, key.RemoteModified, key.RemoteSize}
	var paths []string
	err := eachRow(ctx, preparedQuery{d.family}, familyRowsSQL, args, func(rows *sql.Rows) error {
		var familyPath string
		if err := rows.Scan(&familyPath); err != nil {
			return err
		}
		if number, _ := strings.CutPrefix(familyPath, prefix); isDigits(number) {
			paths = append(paths, familyPath)
		}
		return nil
	})
	return paths, err
}

// isDigits reports whether text is one or more ASCII digits.
func isDigits(text string) bool {
	if text == "" {
		return false
	}
	for _, char := range text {
		if char < '0' || char > '9' {
			return false
		}
	}
	return true
}

func (d *discoverStatements) supersedeOlder(ctx context.Context, key FileKey, nowMillis int64) (int, error) {
	updated, err := d.supersede.ExecContext(ctx, reasonSuperseded, nowMillis,
		key.Cluster, key.Node, key.RemotePath, key.RemoteModified, key.RemoteSize)
	if err != nil {
		return 0, err
	}
	count, err := updated.RowsAffected()
	return int(count), err
}

func keyArgs(key FileKey) []any {
	return []any{key.Cluster, key.Node, key.RemotePath, key.RemoteModified, key.RemoteSize}
}

// NextTasks returns the file versions of one node that are due for a download attempt.
//
// cluster and node select the node, limit is the maximum number of tasks and must be at least 1,
// and now decides which retries are due.
//
// It returns pending and failed rows ordered by priority, first_seen_at and id. It fails on a
// limit below 1 or a database error.
func (s *Store) NextTasks(ctx context.Context, cluster, node string, limit int, now time.Time) ([]Task, error) {
	if err := checkLimit(limit); err != nil {
		return nil, err
	}
	var tasks []Task
	args := []any{cluster, node, now.UnixMilli(), limit}
	err := eachRow(ctx, s.db, nextTasksSQL, args, func(rows *sql.Rows) error {
		task := Task{Key: FileKey{Cluster: cluster, Node: node}}
		var firstSeen int64
		err := rows.Scan(&task.Key.RemotePath, &task.Key.RemoteModified, &task.Key.RemoteSize,
			&task.Service, &task.Name, &task.Priority, &task.Attempts, &firstSeen)
		if err != nil {
			return err
		}
		task.FirstSeenAt = fromMillis(firstSeen)
		tasks = append(tasks, task)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("state: next tasks: %w", err)
	}
	return tasks, nil
}

func checkLimit(limit int) error {
	if limit < 1 {
		return fmt.Errorf("state: limit %d is below 1", limit)
	}
	return nil
}

// currentFile is the part of a row that decides which transitions are allowed.
type currentFile struct {
	id         int64
	status     Status
	attempts   int
	lostReason sql.NullString
}

func (f currentFile) isOpen() bool {
	return f.status == StatusPending || f.status == StatusFailed
}

// canBeStored allows a superseded row, because a download that was already running when a newer
// version appeared still delivers a complete, valid file.
func (f currentFile) canBeStored() bool {
	superseded := f.status == StatusLost && f.lostReason.String == reasonSuperseded
	return f.isOpen() || superseded
}

// updateFile loads the row of key and runs update in the same transaction.
func (s *Store) updateFile(ctx context.Context, key FileKey, update func(*sql.Tx, currentFile) error) error {
	return withTx(ctx, s.db, func(tx *sql.Tx) error {
		var current currentFile
		err := tx.QueryRowContext(ctx, lookupFileSQL, keyArgs(key)...).
			Scan(&current.id, &current.status, &current.attempts, &current.lostReason)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		return update(tx, current)
	})
}

func invalidTransition(from, to Status) error {
	return fmt.Errorf("%w: %s to %s", ErrInvalidTransition, from, to)
}

// MarkStored records that a file version is final on disk.
//
// key selects the row, info describes the stored file, and now becomes stored_at. pending, failed
// and lost with reason superseded are accepted, and the lost fields are cleared.
//
// It returns ErrNotFound for an unknown key and ErrInvalidTransition for any other status.
func (s *Store) MarkStored(ctx context.Context, key FileKey, info StoredInfo, now time.Time) error {
	err := s.updateFile(ctx, key, func(tx *sql.Tx, current currentFile) error {
		if !current.canBeStored() {
			return invalidTransition(current.status, StatusStored)
		}
		_, err := tx.ExecContext(ctx, markStoredSQL,
			info.RelPath, info.SHA256, info.Size, now.UnixMilli(), current.id)
		return err
	})
	if err != nil {
		return fmt.Errorf("state: mark stored %s: %w", key.RemotePath, err)
	}
	return nil
}

// MarkEmpty records that a file version has no content, so nothing is stored for it. The row goes
// straight to status ingested, because no reader has anything to read. The node counter empty grows,
// and the status trigger also adds 1 to the node counter ingested (0 bytes), so an empty version is
// counted in ingested and in empty, never in stored.
//
// key selects the row and now becomes stored_at and ingested_at. pending, failed and lost with reason
// superseded are accepted, and the lost fields are cleared.
//
// It returns ErrNotFound for an unknown key and ErrInvalidTransition for any other status.
func (s *Store) MarkEmpty(ctx context.Context, key FileKey, now time.Time) error {
	err := s.updateFile(ctx, key, func(tx *sql.Tx, current currentFile) error {
		if !current.canBeStored() {
			return invalidTransition(current.status, StatusIngested)
		}
		if _, err := tx.ExecContext(ctx, markEmptySQL, now.UnixMilli(), current.id); err != nil {
			return err
		}
		return addCounter(ctx, tx, key.Cluster, key.Node, CounterEmpty, 1, 0)
	})
	if err != nil {
		return fmt.Errorf("state: mark empty %s: %w", key.RemotePath, err)
	}
	return nil
}

// MarkFailed records a failed download attempt.
//
// key selects the row, cause is the failure, of which at most 500 bytes are kept, and now is the
// time of the failure. pending and failed are accepted. The next attempt follows the backoff
// schedule, and attempt number MaxAttempts turns the row lost with reason attempts_exhausted.
//
// It returns the new status, or ErrNotFound for an unknown key and ErrInvalidTransition for any
// other status.
func (s *Store) MarkFailed(ctx context.Context, key FileKey, cause error, now time.Time) (Status, error) {
	var next Status
	err := s.updateFile(ctx, key, func(tx *sql.Tx, current currentFile) error {
		if !current.isOpen() {
			return invalidTransition(current.status, StatusFailed)
		}
		attempts := current.attempts + 1
		message := errorText(cause)
		if attempts >= MaxAttempts {
			next = StatusLost
			_, err := tx.ExecContext(ctx, markExhaustedSQL,
				attempts, message, reasonAttemptsExhausted, now.UnixMilli(), current.id)
			return err
		}
		next = StatusFailed
		nextAttempt := now.Add(retryDelay(attempts)).UnixMilli()
		_, err := tx.ExecContext(ctx, markRetrySQL, attempts, message, nextAttempt, current.id)
		return err
	})
	if err != nil {
		return "", fmt.Errorf("state: mark failed %s: %w", key.RemotePath, err)
	}
	return next, nil
}

func retryDelay(attempts int) time.Duration {
	return retryDelays[min(attempts, len(retryDelays))-1]
}

// errorText cuts at a rune boundary, because half a rune would be invalid UTF-8 in the database.
func errorText(cause error) string {
	if cause == nil {
		return ""
	}
	message := cause.Error()
	if len(message) <= maxErrorBytes {
		return message
	}
	end := maxErrorBytes
	for end > 0 && !utf8.RuneStart(message[end]) {
		end--
	}
	return message[:end]
}

// MarkLost records that a file version can no longer be fetched.
//
// key selects the row, reason says why, and now becomes lost_at. pending and failed are accepted.
//
// It returns ErrNotFound for an unknown key and ErrInvalidTransition for any other status.
func (s *Store) MarkLost(ctx context.Context, key FileKey, reason string, now time.Time) error {
	err := s.updateFile(ctx, key, func(tx *sql.Tx, current currentFile) error {
		if !current.isOpen() {
			return invalidTransition(current.status, StatusLost)
		}
		_, err := tx.ExecContext(ctx, markLostSQL, reason, now.UnixMilli(), current.id)
		return err
	})
	if err != nil {
		return fmt.Errorf("state: mark lost %s: %w", key.RemotePath, err)
	}
	return nil
}

func fromMillis(millis int64) time.Time {
	return time.UnixMilli(millis).UTC()
}
