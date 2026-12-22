package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

const (
	storedColumns = `id, cluster, node, remote_path, remote_modified, remote_size, rel_path,
		stored_size, stored_at, COALESCE(evict_reason, '')`

	// A row in status evicting still needs the sweep to finish its eviction.
	storedPageSQL = `SELECT ` + storedColumns + `
		FROM files WHERE status IN ('stored', 'evicting') AND id > ? ORDER BY id LIMIT ?`

	holdsFilesSQL = `SELECT EXISTS (SELECT 1 FROM files WHERE status IN ('stored', 'evicting'))`

	oldestStoredSQL = `SELECT ` + storedColumns + `
		FROM files WHERE status = 'stored' ORDER BY stored_at, id LIMIT ?`

	otherStoredRefsSQL = `
		SELECT COUNT(*) FROM files WHERE rel_path = ? AND status = 'stored' AND id <> ?`

	// A row of any status counts, as long as it still holds the path. A row without a hash records
	// unknown content, which is other content too.
	otherContentSQL = `
		SELECT EXISTS (SELECT 1 FROM files WHERE rel_path = ? AND sha256 IS NOT ?)`

	fileStatusSQL = `SELECT status FROM files WHERE id = ?`

	markIngestedSQL = `UPDATE files SET status = 'ingested', ingested_at = ? WHERE id = ?`

	// A pragma cannot run inside a transaction.
	synchronousFullSQL   = `PRAGMA synchronous = FULL`
	synchronousNormalSQL = `PRAGMA synchronous = NORMAL`

	markEvictingSQL = `UPDATE files SET status = 'evicting', evict_reason = ? WHERE id = ?`

	markEvictedSQL = `UPDATE files SET status = 'evicted', evicted_at = ? WHERE id = ?`

	// The batches page by id, so rows that stay are not scanned again by the next batch.
	purgeRowsSQL = `
		DELETE FROM files WHERE id IN (
			SELECT id FROM files
			WHERE id > ?2
				AND ((status = 'ingested' AND ingested_at < ?1)
					OR (status = 'evicted' AND evicted_at < ?1)
					OR (status = 'lost' AND lost_at < ?1))
				AND (last_seen_full_at IS NULL OR last_seen_full_at < ?1)
			ORDER BY id LIMIT ?3)
		RETURNING id`

	// purgeBatchSize bounds one DELETE of PurgeRows.
	purgeBatchSize = 1000
)

// StoredPage returns one page of the files of all clusters in status stored or evicting. Paging by
// ID lets a caller walk past rows that stay open because handling them failed.
//
// afterID is the last ID of the previous page or 0 for the first page, and limit is the page size
// and must be at least 1.
//
// It returns the rows ordered by ID. It fails on a limit below 1 or a database error.
func (s *Store) StoredPage(ctx context.Context, afterID int64, limit int) ([]StoredFile, error) {
	if err := checkLimit(limit); err != nil {
		return nil, err
	}
	files, err := s.queryStored(ctx, storedPageSQL, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("state: stored page: %w", err)
	}
	return files, nil
}

// OldestStored returns the stored files that have been waiting longest.
//
// limit is the maximum number of rows and must be at least 1.
//
// It returns the rows ordered by stored_at and id. It fails on a limit below 1 or a database error.
func (s *Store) OldestStored(ctx context.Context, limit int) ([]StoredFile, error) {
	if err := checkLimit(limit); err != nil {
		return nil, err
	}
	files, err := s.queryStored(ctx, oldestStoredSQL, limit)
	if err != nil {
		return nil, fmt.Errorf("state: oldest stored: %w", err)
	}
	return files, nil
}

func (s *Store) queryStored(ctx context.Context, query string, args ...any) ([]StoredFile, error) {
	var files []StoredFile
	err := eachRow(ctx, s.db, query, args, func(rows *sql.Rows) error {
		var file StoredFile
		var storedAt int64
		err := rows.Scan(&file.ID, &file.Key.Cluster, &file.Key.Node, &file.Key.RemotePath,
			&file.Key.RemoteModified, &file.Key.RemoteSize, &file.RelPath, &file.Size, &storedAt,
			&file.EvictReason)
		if err != nil {
			return err
		}
		file.StoredAt = fromMillis(storedAt)
		files = append(files, file)
		return nil
	})
	return files, err
}

// RecordsOtherContent reports whether any row records relPath with content other than sha256, in
// any status, so that a new file with other content must not take the path.
//
// relPath is the path in the format of a stored path and sha256 the hex SHA-256 of the new content.
//
// It returns false for a path that no row records, or that rows record only for the same content,
// and true for the rest, a row without a hash included. It fails on a database error.
func (s *Store) RecordsOtherContent(ctx context.Context, relPath, sha256 string) (bool, error) {
	var other bool
	if err := s.db.QueryRowContext(ctx, otherContentSQL, relPath, sha256).Scan(&other); err != nil {
		return false, fmt.Errorf("state: records other content %s: %w", relPath, err)
	}
	return other, nil
}

// OtherStoredRefs counts the other stored rows that point at the same file. Two versions share a
// file when the spool reused it because of identical content.
//
// relPath is the stored file and id the row to leave out.
//
// It returns the count, or a database error.
func (s *Store) OtherStoredRefs(ctx context.Context, relPath string, id int64) (int, error) {
	var count int
	if err := s.db.QueryRowContext(ctx, otherStoredRefsSQL, relPath, id).Scan(&count); err != nil {
		return 0, fmt.Errorf("state: other stored refs: %w", err)
	}
	return count, nil
}

// HoldsFiles reports whether any row is in status stored or evicting, which means the data volume
// is expected to hold files of this database.
//
// It returns a database error, if any.
func (s *Store) HoldsFiles(ctx context.Context) (bool, error) {
	var holds bool
	if err := s.db.QueryRowContext(ctx, holdsFilesSQL).Scan(&holds); err != nil {
		return false, fmt.Errorf("state: holds files: %w", err)
	}
	return holds, nil
}

// MarkIngested records that the Elastic Agent has read a file, which it signals by deleting it.
//
// id selects the row, and now becomes ingested_at.
//
// It returns ErrNotFound for an unknown id and ErrInvalidTransition unless the status is stored.
func (s *Store) MarkIngested(ctx context.Context, id int64, now time.Time) error {
	err := s.changeStatus(ctx, s.db, id, StatusStored, StatusIngested, markIngestedSQL, now.UnixMilli(), id)
	if err != nil {
		return fmt.Errorf("state: mark ingested %d: %w", id, err)
	}
	return nil
}

// MarkEvicting records the intent to delete a file before the Agent read it. It must run before
// the delete.
//
// id selects the row, and reason must be EvictMaxAge or EvictBufferFull.
//
// It returns an error for any other reason, ErrNotFound for an unknown id and ErrInvalidTransition
// unless the status is stored.
func (s *Store) MarkEvicting(ctx context.Context, id int64, reason string) error {
	failures, err := s.markEvicting(ctx, []int64{id}, reason)
	if err != nil {
		return fmt.Errorf("state: mark evicting %d: %w", id, err)
	}
	return failures[0]
}

// MarkEvictingAll records the intent to delete several files with one durable commit. It must run
// before the delete.
//
// ids select the rows, and reason must be EvictMaxAge or EvictBufferFull. A row that is unknown or
// not stored does not stop the others.
//
// It returns one error per id in the order of ids, nil for a row that is now evicting, wrapping
// ErrNotFound for an unknown id and ErrInvalidTransition unless the status is stored. The second
// result is a failure of the whole call, for an unknown reason or a database error. Then no row
// can be assumed marked, except that a failed restore leaves the rows evicting, and the next sweep
// finishes them. Without ids it returns nil and nil.
func (s *Store) MarkEvictingAll(ctx context.Context, ids []int64, reason string) ([]error, error) {
	failures, err := s.markEvicting(ctx, ids, reason)
	if err != nil {
		return nil, fmt.Errorf("state: mark evicting: %w", err)
	}
	return failures, nil
}

// markEvicting is the shared part of MarkEvicting and MarkEvictingAll. Its error is a failure of
// the whole call, without prefix, so each caller can name what it marked.
func (s *Store) markEvicting(ctx context.Context, ids []int64, reason string) ([]error, error) {
	if reason != EvictMaxAge && reason != EvictBufferFull {
		return nil, fmt.Errorf("unknown reason %q", reason)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	failures := make([]error, len(ids))
	if err := s.markEvictingDurably(ctx, ids, reason, failures); err != nil {
		return nil, err
	}
	return failures, nil
}

// markEvictingDurably commits with synchronous=FULL, because the delete that follows survives a
// power failure while a NORMAL commit in WAL mode may not, and the row would then look stored
// although its file is gone. The setting is per connection, so it is held on one connection and
// restored afterwards, on every path. A failed restore is returned: the rows are already evicting,
// and the next sweep finishes them. No s.db call may happen while conn is held, because the pool has
// a single connection.
func (s *Store) markEvictingDurably(ctx context.Context, ids []int64, reason string, failures []error) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = conn.ExecContext(ctx, synchronousFullSQL)
	if err == nil {
		err = withTx(ctx, conn, func(tx *sql.Tx) error {
			return markEvictingRows(ctx, tx, ids, reason, failures)
		})
	}
	// The restore must run even if ctx is cancelled, or the connection would stay on FULL.
	_, restoreErr := conn.ExecContext(context.WithoutCancel(ctx), synchronousNormalSQL)
	return errors.Join(err, restoreErr)
}

// markEvictingRows marks the stored rows evicting and records the failure of every other one.
func markEvictingRows(ctx context.Context, tx *sql.Tx, ids []int64, reason string, failures []error) error {
	for i, id := range ids {
		err := checkStatus(ctx, tx, id, StatusStored, StatusEvicting)
		if err == nil {
			_, err = tx.ExecContext(ctx, markEvictingSQL, reason, id)
			if err != nil {
				return err
			}
			continue
		}
		if !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrInvalidTransition) {
			return err
		}
		failures[i] = fmt.Errorf("state: mark evicting %d: %w", id, err)
	}
	return nil
}

// MarkEvicted records that the file of an evicting row is gone.
//
// id selects the row, and now becomes evicted_at.
//
// It returns ErrNotFound for an unknown id and ErrInvalidTransition unless the status is evicting.
func (s *Store) MarkEvicted(ctx context.Context, id int64, now time.Time) error {
	err := s.changeStatus(ctx, s.db, id, StatusEvicting, StatusEvicted, markEvictedSQL, now.UnixMilli(), id)
	if err != nil {
		return fmt.Errorf("state: mark evicted %d: %w", id, err)
	}
	return nil
}

// changeStatus runs statement if the row has status from.
func (s *Store) changeStatus(ctx context.Context, db txBeginner, id int64, from, target Status, statement string, args ...any) error {
	return withTx(ctx, db, func(tx *sql.Tx) error {
		if err := checkStatus(ctx, tx, id, from, target); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, statement, args...)
		return err
	})
}

// checkStatus returns ErrNotFound for an unknown row and ErrInvalidTransition unless the row has
// status from. target only names the refused transition.
func checkStatus(ctx context.Context, tx *sql.Tx, id int64, from, target Status) error {
	var status Status
	err := tx.QueryRowContext(ctx, fileStatusSQL, id).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if status != from {
		return invalidTransition(status, target)
	}
	return nil
}

// PurgeRows deletes finished rows that no longer serve a purpose. A row CUCM still lists stays,
// because without it the file would be fetched again. It deletes in batches, so one call never
// holds the database for the whole backlog.
//
// cutoff is exclusive: rows in status ingested, evicted or lost that reached this status before it
// are deleted, unless last_seen_full_at is at or after it.
//
// It returns the number of deleted rows, also together with a database error that ended the
// purge early.
func (s *Store) PurgeRows(ctx context.Context, cutoff time.Time) (int64, error) {
	var purged, lastID int64
	for {
		batch, highest, err := s.purgeBatch(ctx, cutoff, lastID)
		purged += batch
		if err != nil {
			return purged, fmt.Errorf("state: purge rows: %w", err)
		}
		if batch < purgeBatchSize {
			return purged, nil
		}
		lastID = highest
	}
}

// purgeBatch deletes the next batch of purgeable rows after lastID. It returns the number of
// deleted rows and the highest ID among them. A failure while reading the IDs back leaves the
// batch deleted, so the count stays correct only for what was read.
func (s *Store) purgeBatch(ctx context.Context, cutoff time.Time, lastID int64) (int64, int64, error) {
	var count, highest int64
	args := []any{cutoff.UnixMilli(), lastID, purgeBatchSize}
	err := eachRow(ctx, s.db, purgeRowsSQL, args, func(rows *sql.Rows) error {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return err
		}
		count++
		highest = max(highest, id)
		return nil
	})
	return count, highest, err
}
