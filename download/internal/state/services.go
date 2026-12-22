package state

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// migrationNodeServices adds the service states that AST reports per node. They sit in their
// own tables, so that the last known states stay visible while AST has no data. ReplaceNodes deletes
// the rows of a node that left the cluster.
const migrationNodeServices = `
	CREATE TABLE node_services (
		cluster TEXT    NOT NULL,
		node    TEXT    NOT NULL,
		service TEXT    NOT NULL,
		status  INTEGER NOT NULL,
		PRIMARY KEY (cluster, node, service)
	);
	CREATE TABLE node_service_checks (
		cluster    TEXT    NOT NULL,
		node       TEXT    NOT NULL,
		error      TEXT    NOT NULL DEFAULT '',
		checked_at INTEGER NOT NULL,
		PRIMARY KEY (cluster, node)
	);`

const (
	deleteNodeServicesSQL = `DELETE FROM node_services WHERE cluster = ? AND node = ?`
	insertNodeServiceSQL  = `INSERT INTO node_services (cluster, node, service, status) VALUES (?, ?, ?, ?)`

	nodeServiceCheckSQL = `
		INSERT INTO node_service_checks (cluster, node, error, checked_at) VALUES (?, ?, ?, ?)
		ON CONFLICT (cluster, node) DO UPDATE SET error = excluded.error, checked_at = excluded.checked_at`

	nodeServicesSQL      = `SELECT cluster, node, service, status FROM node_services ORDER BY cluster, node, service`
	nodeServiceChecksSQL = `SELECT cluster, node, error, checked_at FROM node_service_checks`
)

// ServiceState is the state of one service on a node. Name is the configured log service name, and
// Status is the raw AST ServiceStatus (0 down, 1 up, 2 not activated, 3 stopping, 4 starting, 5 down
// by admin).
type ServiceState struct {
	Name   string
	Status int
}

// RecordNodeServices stores the result of an AST service check for one node. Without a cause, the
// stored states of the node are replaced by services. With a cause, the stored states stay and only
// the check and its error are recorded.
//
// cluster and node name the node, services are the new states, cause is why there is no current
// data, or nil, and now is the time of the check.
//
// It returns a database error, if any. On error nothing is changed.
func (s *Store) RecordNodeServices(ctx context.Context, cluster, node string, services []ServiceState, cause error, now time.Time) error {
	err := withTx(ctx, s.db, func(tx *sql.Tx) error {
		if cause == nil {
			if _, err := tx.ExecContext(ctx, deleteNodeServicesSQL, cluster, node); err != nil {
				return err
			}
			for _, service := range services {
				if _, err := tx.ExecContext(ctx, insertNodeServiceSQL, cluster, node, service.Name, service.Status); err != nil {
					return err
				}
			}
		}
		_, err := tx.ExecContext(ctx, nodeServiceCheckSQL, cluster, node, errorText(cause), now.UnixMilli())
		return err
	})
	if err != nil {
		return fmt.Errorf("state: record node services: %w", err)
	}
	return nil
}

// addNodeServices fills the service fields of the node reports. A stored state of a node that is
// not in nodes is ignored.
func addNodeServices(ctx context.Context, tx *sql.Tx, nodes []NodeReport) error {
	index := nodeIndex(nodes)
	err := eachRow(ctx, tx, nodeServicesSQL, nil, func(rows *sql.Rows) error {
		var cluster, node string
		var service ServiceState
		if err := rows.Scan(&cluster, &node, &service.Name, &service.Status); err != nil {
			return err
		}
		if position, found := index[[2]string{cluster, node}]; found {
			nodes[position].Services = append(nodes[position].Services, service)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return addNodeServiceChecks(ctx, tx, nodes, index)
}

func addNodeServiceChecks(ctx context.Context, tx *sql.Tx, nodes []NodeReport, index map[[2]string]int) error {
	return eachRow(ctx, tx, nodeServiceChecksSQL, nil, func(rows *sql.Rows) error {
		var cluster, node, message string
		var checkedAt int64
		if err := rows.Scan(&cluster, &node, &message, &checkedAt); err != nil {
			return err
		}
		if position, found := index[[2]string{cluster, node}]; found {
			nodes[position].ServicesCheckedAt = fromMillis(checkedAt)
			nodes[position].ServicesError = message
		}
		return nil
	})
}
