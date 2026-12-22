package state

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

const (
	// The services are bound as parameters, one placeholder each.
	captureFilesSQL = `
		SELECT id, cluster, node, remote_path, remote_modified, remote_size, service, name, status,
			COALESCE(rel_path, ''), COALESCE(stored_size, 0), first_seen_at
		FROM files
		WHERE cluster = ? AND (? = '' OR node = ?) AND first_seen_at >= ? AND first_seen_at <= ?
			AND service IN (%s)
		ORDER BY node, first_seen_at, id`

	servicePlaceholder = "?"
)

// FileRecord is a file version as the incident capture reads it. RelPath is "" and StoredSize is 0
// while the row holds no stored file.
type FileRecord struct {
	ID          int64
	Key         FileKey
	Service     string
	Name        string
	Status      Status
	RelPath     string
	StoredSize  int64
	FirstSeenAt time.Time
}

// FilesFirstSeen returns the file versions of one cluster that were first seen in a time range.
//
// cluster selects the cluster and node one node of it, or all nodes if node is "". services are the
// names of the services to read. from and to bound first_seen_at, both inclusive.
//
// It returns the rows of any status ordered by node, first_seen_at and id, and nothing for an empty
// services list. It fails on a database error.
func (s *Store) FilesFirstSeen(ctx context.Context, cluster, node string, services []string, from, to time.Time) ([]FileRecord, error) {
	if len(services) == 0 {
		return nil, nil
	}
	placeholders := strings.TrimSuffix(strings.Repeat(servicePlaceholder+",", len(services)), ",")
	args := []any{cluster, node, node, from.UnixMilli(), to.UnixMilli()}
	for _, service := range services {
		args = append(args, service)
	}
	var records []FileRecord
	err := eachRow(ctx, s.db, fmt.Sprintf(captureFilesSQL, placeholders), args, func(rows *sql.Rows) error {
		var (
			record    FileRecord
			firstSeen int64
		)
		key := &record.Key
		if err := rows.Scan(&record.ID, &key.Cluster, &key.Node, &key.RemotePath, &key.RemoteModified,
			&key.RemoteSize, &record.Service, &record.Name, &record.Status, &record.RelPath,
			&record.StoredSize, &firstSeen); err != nil {
			return err
		}
		record.FirstSeenAt = time.UnixMilli(firstSeen).UTC()
		records = append(records, record)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("state: files first seen: %w", err)
	}
	return records, nil
}
