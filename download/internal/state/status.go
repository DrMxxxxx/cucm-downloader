package state

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

const (
	heartbeatSQL     = `UPDATE service_status SET heartbeat_at = ?`
	lastHeartbeatSQL = `SELECT heartbeat_at FROM service_status`

	recordDiskSQL = `
		UPDATE service_status
		SET disk_level = ?, disk_free_bytes = ?, disk_since = ?, disk_checked_at = ?, disk_error = ?`

	recordSweepSQL = `
		UPDATE service_status
		SET sweep_at = ?, sweep_ingested = ?, sweep_evicted = ?, sweep_failed = ?,
			sweep_purged_rows = ?, sweep_pruned_dirs = ?, sweep_error = ?`

	volumeIDSQL    = `SELECT volume_id FROM service_status`
	setVolumeIDSQL = `UPDATE service_status SET volume_id = ?`

	serviceStatusSQL = `
		SELECT heartbeat_at, disk_level, disk_free_bytes, disk_since, disk_checked_at, disk_error,
			sweep_at, sweep_ingested, sweep_evicted, sweep_failed, sweep_purged_rows,
			sweep_pruned_dirs, sweep_error
		FROM service_status`

	// The counts come from file_counts, so Report does not read the files table. The oldest ages
	// are lookups of the minimum in the partial indexes files_open_age and files_stored_age. The
	// index condition is repeated literally, because SQLite only uses a partial index for a query
	// that holds the same condition.
	clusterCountsSQL = `
		SELECT c.cluster, c.status, c.files, c.bytes,
			COALESCE((SELECT MIN(f.first_seen_at) FROM files f
				WHERE f.cluster = c.cluster AND f.status = c.status
					AND f.status IN ('pending', 'failed')), 0),
			COALESCE((SELECT MIN(f.stored_at) FROM files f
				WHERE f.cluster = c.cluster AND f.status = 'stored' AND c.status = 'stored'), 0)
		FROM file_counts c
		WHERE c.files > 0
		ORDER BY c.cluster`
)

// migrationReportCounts keeps the number and stored bytes of the files per cluster and status in
// file_counts, so the report does not scan the files table every minute. The triggers
// update the counts in the same transaction as the change of a row, like files_count_status. A
// count that reaches 0 stays as a row. The migration creates three partial indexes: two of them serve
// the oldest ages of the report, and files_merged is dropped again in schema 6. The backfill counts
// the rows that exist.
const migrationReportCounts = `
	CREATE TABLE file_counts (
		cluster TEXT    NOT NULL,
		status  TEXT    NOT NULL,
		files   INTEGER NOT NULL DEFAULT 0,
		bytes   INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (cluster, status)
	) WITHOUT ROWID;
	INSERT INTO file_counts (cluster, status, files, bytes)
		SELECT cluster, status, COUNT(*), COALESCE(SUM(stored_size), 0) FROM files GROUP BY cluster, status;
	CREATE TRIGGER file_counts_insert AFTER INSERT ON files
	BEGIN
		INSERT INTO file_counts (cluster, status, files, bytes)
		VALUES (NEW.cluster, NEW.status, 1, COALESCE(NEW.stored_size, 0))
		ON CONFLICT (cluster, status)
		DO UPDATE SET files = files + 1, bytes = bytes + excluded.bytes;
	END;
	CREATE TRIGGER file_counts_delete AFTER DELETE ON files
	BEGIN
		UPDATE file_counts SET files = files - 1, bytes = bytes - COALESCE(OLD.stored_size, 0)
		WHERE cluster = OLD.cluster AND status = OLD.status;
	END;
	CREATE TRIGGER file_counts_update AFTER UPDATE OF cluster, status, stored_size ON files
	BEGIN
		UPDATE file_counts SET files = files - 1, bytes = bytes - COALESCE(OLD.stored_size, 0)
		WHERE cluster = OLD.cluster AND status = OLD.status;
		INSERT INTO file_counts (cluster, status, files, bytes)
		VALUES (NEW.cluster, NEW.status, 1, COALESCE(NEW.stored_size, 0))
		ON CONFLICT (cluster, status)
		DO UPDATE SET files = files + 1, bytes = bytes + excluded.bytes;
	END;
	CREATE INDEX files_open_age ON files (cluster, status, first_seen_at)
		WHERE status IN ('pending', 'failed');
	CREATE INDEX files_stored_age ON files (cluster, stored_at) WHERE status = 'stored';
	CREATE INDEX files_merged ON files (cluster) WHERE merged_into IS NOT NULL;`

// Heartbeat records that the service is alive.
//
// now is the time of the heartbeat.
//
// It returns a database error, if any.
func (s *Store) Heartbeat(ctx context.Context, now time.Time) error {
	if _, err := s.db.ExecContext(ctx, heartbeatSQL, now.UnixMilli()); err != nil {
		return fmt.Errorf("state: heartbeat: %w", err)
	}
	return nil
}

// LastHeartbeat returns the time of the latest heartbeat, or the zero time if there is none.
//
// It returns a database error, if any.
func (s *Store) LastHeartbeat(ctx context.Context) (time.Time, error) {
	var millis sql.NullInt64
	if err := s.db.QueryRowContext(ctx, lastHeartbeatSQL).Scan(&millis); err != nil {
		return time.Time{}, fmt.Errorf("state: last heartbeat: %w", err)
	}
	return optionalTime(millis), nil
}

// VolumeID returns the identity of the data volume this database belongs to, or "" if none has
// been recorded yet.
//
// It returns a database error, if any.
func (s *Store) VolumeID(ctx context.Context) (string, error) {
	var id string
	if err := s.db.QueryRowContext(ctx, volumeIDSQL).Scan(&id); err != nil {
		return "", fmt.Errorf("state: volume id: %w", err)
	}
	return id, nil
}

// SetVolumeID records the identity of the data volume, replacing the previous one.
//
// It returns a database error, if any.
func (s *Store) SetVolumeID(ctx context.Context, id string) error {
	if _, err := s.db.ExecContext(ctx, setVolumeIDSQL, id); err != nil {
		return fmt.Errorf("state: set volume id: %w", err)
	}
	return nil
}

// RecordDisk stores the latest disk check, replacing the previous one.
//
// It returns a database error, if any.
func (s *Store) RecordDisk(ctx context.Context, d DiskStatus) error {
	// SQLite integers are signed. The conversion keeps all bits and Report reverses it.
	_, err := s.db.ExecContext(ctx, recordDiskSQL, d.Level, int64(d.FreeBytes),
		optionalMillis(d.Since), optionalMillis(d.CheckedAt), d.Error)
	if err != nil {
		return fmt.Errorf("state: record disk: %w", err)
	}
	return nil
}

// RecordSweep stores the latest retention sweep, replacing the previous one.
//
// It returns a database error, if any.
func (s *Store) RecordSweep(ctx context.Context, w SweepStatus) error {
	_, err := s.db.ExecContext(ctx, recordSweepSQL, optionalMillis(w.At), w.Ingested, w.Evicted,
		w.Failed, w.PurgedRows, w.PrunedDirs, w.Error)
	if err != nil {
		return fmt.Errorf("state: record sweep: %w", err)
	}
	return nil
}

// Report returns the operational overview from one consistent read.
//
// now becomes GeneratedAt and is the reference for the ages. OldestOpenAge is now minus the oldest
// first_seen_at of pending or failed rows. OldestStoredAge is now minus the oldest stored_at of
// stored rows, which is how long the oldest unread file has been waiting. Both are 0 without rows.
//
// It returns the report with clusters in ascending order, or a database error.
func (s *Store) Report(ctx context.Context, now time.Time) (Report, error) {
	report := Report{GeneratedAt: now.UTC()}
	err := withTx(ctx, s.db, func(tx *sql.Tx) error {
		if err := readServiceStatus(ctx, tx, &report); err != nil {
			return err
		}
		clusters, err := readClusterReports(ctx, tx, now)
		report.Clusters = clusters
		if err != nil {
			return err
		}
		report.Clusters, err = readClusterStatus(ctx, tx, report.Clusters)
		if err != nil {
			return err
		}
		report.Nodes, err = readNodeReports(ctx, tx, now)
		return err
	})
	if err != nil {
		return Report{}, fmt.Errorf("state: report: %w", err)
	}
	return report, nil
}

func readServiceStatus(ctx context.Context, tx *sql.Tx, report *Report) error {
	var heartbeat, diskSince, diskChecked, sweepAt sql.NullInt64
	var freeBytes int64
	err := tx.QueryRowContext(ctx, serviceStatusSQL).Scan(
		&heartbeat, &report.Disk.Level, &freeBytes, &diskSince, &diskChecked, &report.Disk.Error,
		&sweepAt, &report.Sweep.Ingested, &report.Sweep.Evicted, &report.Sweep.Failed,
		&report.Sweep.PurgedRows, &report.Sweep.PrunedDirs, &report.Sweep.Error)
	if err != nil {
		return err
	}
	report.Heartbeat = optionalTime(heartbeat)
	report.Disk.FreeBytes = uint64(freeBytes)
	report.Disk.Since = optionalTime(diskSince)
	report.Disk.CheckedAt = optionalTime(diskChecked)
	report.Sweep.At = optionalTime(sweepAt)
	return nil
}

func readClusterReports(ctx context.Context, tx *sql.Tx, now time.Time) ([]ClusterReport, error) {
	reports := []ClusterReport{}
	err := eachRow(ctx, tx, clusterCountsSQL, nil, func(rows *sql.Rows) error {
		var cluster string
		var group statusGroup
		err := rows.Scan(&cluster, &group.status, &group.count, &group.storedBytes,
			&group.firstSeen, &group.storedAt)
		if err != nil {
			return err
		}
		if len(reports) == 0 || reports[len(reports)-1].Cluster != cluster {
			reports = append(reports, ClusterReport{Cluster: cluster})
		}
		reports[len(reports)-1].add(group, now)
		return nil
	})
	return reports, err
}

// statusGroup is one row of clusterCountsSQL: the rows of a cluster in one status.
type statusGroup struct {
	status      Status
	count       int64
	storedBytes int64
	firstSeen   int64
	storedAt    int64
}

func (r *ClusterReport) add(group statusGroup, now time.Time) {
	openAge := now.Sub(fromMillis(group.firstSeen))
	switch group.status {
	case StatusPending:
		r.Pending = group.count
		r.OldestOpenAge = max(r.OldestOpenAge, openAge)
	case StatusFailed:
		r.Failed = group.count
		r.OldestOpenAge = max(r.OldestOpenAge, openAge)
	case StatusStored:
		r.Stored = group.count
		r.StoredBytes = group.storedBytes
		r.OldestStoredAge = max(0, now.Sub(fromMillis(group.storedAt)))
	case StatusLost:
		r.Lost = group.count
	case StatusIngested:
		r.Ingested = group.count
	case StatusEvicting:
		r.Evicting = group.count
	case StatusEvicted:
		r.Evicted = group.count
	}
}

func optionalMillis(t time.Time) sql.NullInt64 {
	return sql.NullInt64{Int64: t.UnixMilli(), Valid: !t.IsZero()}
}

func optionalTime(millis sql.NullInt64) time.Time {
	if !millis.Valid {
		return time.Time{}
	}
	return fromMillis(millis.Int64)
}
