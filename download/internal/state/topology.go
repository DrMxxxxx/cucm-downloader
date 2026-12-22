package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// migrationLogPath adds what the log path needs: topology, listing windows, SDL gap state, node
// health and cumulative counters. The two triggers keep the counters in the same transaction as the
// status change, so a restart or a purge of old rows never resets them. A version that a newer
// listing superseded is not a loss, so it is not counted as one. Migrations are released and must
// never change: every change is a new migration.
const migrationLogPath = `
	CREATE TABLE nodes (
		cluster TEXT NOT NULL,
		node    TEXT NOT NULL,
		usage   TEXT NOT NULL,
		PRIMARY KEY (cluster, node)
	);
	CREATE TABLE cluster_status (
		cluster        TEXT PRIMARY KEY,
		topology_at    INTEGER,
		topology_error TEXT NOT NULL DEFAULT '',
		paused_until   INTEGER,
		pause_reason   TEXT NOT NULL DEFAULT ''
	);
	CREATE TABLE listings (
		cluster    TEXT    NOT NULL,
		node       TEXT    NOT NULL,
		service    TEXT    NOT NULL,
		window_end INTEGER NOT NULL,
		listed_at  INTEGER NOT NULL,
		full_at    INTEGER,
		PRIMARY KEY (cluster, node, service)
	);
	CREATE TABLE node_status (
		cluster    TEXT    NOT NULL,
		node       TEXT    NOT NULL,
		reachable  INTEGER NOT NULL DEFAULT 0,
		error      TEXT    NOT NULL DEFAULT '',
		checked_at INTEGER,
		PRIMARY KEY (cluster, node)
	);
	CREATE TABLE sdl_state (
		cluster    TEXT    NOT NULL,
		node       TEXT    NOT NULL,
		gaps       BLOB    NOT NULL,
		suspected  INTEGER NOT NULL DEFAULT 0,
		confirmed  INTEGER NOT NULL DEFAULT 0,
		horizon_ms INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (cluster, node)
	);
	CREATE TABLE node_counters (
		cluster TEXT    NOT NULL,
		node    TEXT    NOT NULL,
		name    TEXT    NOT NULL,
		files   INTEGER NOT NULL DEFAULT 0,
		bytes   INTEGER NOT NULL DEFAULT 0,
		millis  INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (cluster, node, name)
	) WITHOUT ROWID;
	CREATE TRIGGER files_count_status AFTER UPDATE OF status ON files
	WHEN NEW.status <> OLD.status AND NEW.status IN ('stored', 'lost', 'ingested', 'evicted')
		AND NOT (NEW.status = 'lost' AND COALESCE(NEW.lost_reason, '') = 'superseded')
	BEGIN
		INSERT INTO node_counters (cluster, node, name, files, bytes)
		VALUES (NEW.cluster, NEW.node, NEW.status, 1, COALESCE(NEW.stored_size, 0))
		ON CONFLICT (cluster, node, name)
		DO UPDATE SET files = files + 1, bytes = bytes + excluded.bytes;
	END;
	CREATE TRIGGER files_count_attempts AFTER UPDATE OF attempts ON files
	WHEN NEW.attempts > OLD.attempts
	BEGIN
		INSERT INTO node_counters (cluster, node, name, files)
		VALUES (NEW.cluster, NEW.node, 'failed', 1)
		ON CONFLICT (cluster, node, name)
		DO UPDATE SET files = files + 1;
	END;`

// Counter names of node_counters. The first four are file states, failed counts failed attempts,
// and download holds the number, bytes and milliseconds of finished transfers.
const (
	CounterStored   = "stored"
	CounterFailed   = "failed"
	CounterLost     = "lost"
	CounterIngested = "ingested"
	CounterEmpty    = "empty"
	CounterEvicted  = "evicted"
	CounterDownload = "download"
)

const (
	replaceNodesDeleteSQL = `DELETE FROM nodes WHERE cluster = ?`
	insertNodeSQL         = `INSERT INTO nodes (cluster, node, usage) VALUES (?, ?, ?)`
	listNodesSQL          = `SELECT node, usage FROM nodes WHERE cluster = ? ORDER BY node`

	// The service rows of a node that left the cluster go with it.
	deleteGoneNodeServicesSQL = `DELETE FROM node_services
		WHERE cluster = ? AND node NOT IN (SELECT node FROM nodes WHERE cluster = ?)`
	deleteGoneNodeChecksSQL = `DELETE FROM node_service_checks
		WHERE cluster = ? AND node NOT IN (SELECT node FROM nodes WHERE cluster = ?)`

	topologyOKSQL = `
		INSERT INTO cluster_status (cluster, topology_at, topology_error) VALUES (?, ?, '')
		ON CONFLICT (cluster) DO UPDATE SET topology_at = excluded.topology_at, topology_error = ''`
	topologyFailedSQL = `
		INSERT INTO cluster_status (cluster, topology_error) VALUES (?, ?)
		ON CONFLICT (cluster) DO UPDATE SET topology_error = excluded.topology_error`
	pauseSQL = `
		INSERT INTO cluster_status (cluster, paused_until, pause_reason) VALUES (?, ?, ?)
		ON CONFLICT (cluster) DO UPDATE SET paused_until = excluded.paused_until,
			pause_reason = excluded.pause_reason`

	clusterPauseSQL = `SELECT paused_until FROM cluster_status WHERE cluster = ?`

	listingSQL = `SELECT window_end, listed_at, full_at FROM listings
		WHERE cluster = ? AND node = ? AND service = ?`
	recordListingSQL = `
		INSERT INTO listings (cluster, node, service, window_end, listed_at, full_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (cluster, node, service) DO UPDATE SET window_end = excluded.window_end,
			listed_at = excluded.listed_at, full_at = COALESCE(excluded.full_at, listings.full_at)`

	nodeStatusSQL = `
		INSERT INTO node_status (cluster, node, reachable, error, checked_at) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (cluster, node) DO UPDATE SET reachable = excluded.reachable,
			error = excluded.error, checked_at = excluded.checked_at`

	loadSDLSQL = `SELECT gaps, suspected, confirmed, horizon_ms FROM sdl_state
		WHERE cluster = ? AND node = ?`
	saveSDLSQL = `
		INSERT INTO sdl_state (cluster, node, gaps, suspected, confirmed, horizon_ms)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (cluster, node) DO UPDATE SET gaps = excluded.gaps,
			suspected = excluded.suspected, confirmed = excluded.confirmed,
			horizon_ms = excluded.horizon_ms`

	downloadSQL = `
		INSERT INTO node_counters (cluster, node, name, files, bytes, millis) VALUES (?, ?, ?, 1, ?, ?)
		ON CONFLICT (cluster, node, name) DO UPDATE SET files = files + 1,
			bytes = bytes + excluded.bytes, millis = millis + excluded.millis`
)

// NodeInfo is a node of a cluster. Usage is the CUCM node usage, for example Publisher.
type NodeInfo struct {
	Name  string
	Usage string
}

// Listing is the progress of the listings of one service on one node. WindowEnd is the end of the
// latest successful listing, and FullAt is the time of the latest full one.
type Listing struct {
	WindowEnd time.Time
	ListedAt  time.Time
	FullAt    time.Time
}

// SDLState is the SDL gap state of one node. Gaps is opaque to the store. Suspected and Confirmed
// count the missing numbers. Horizon is the measured overwrite horizon, or 0 if none exists.
type SDLState struct {
	Gaps      []byte
	Suspected int
	Confirmed int
	Horizon   time.Duration
}

// ReplaceNodes stores the node list of a cluster as the current topology and clears a topology
// failure.
//
// cluster names the cluster, nodes is the complete new list, and now is the refresh time.
//
// The service states and checks of a node that is not in nodes are deleted in the same transaction.
//
// It returns a database error, if any. On error nothing is changed.
func (s *Store) ReplaceNodes(ctx context.Context, cluster string, nodes []NodeInfo, now time.Time) error {
	err := withTx(ctx, s.db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, replaceNodesDeleteSQL, cluster); err != nil {
			return err
		}
		for _, node := range nodes {
			if _, err := tx.ExecContext(ctx, insertNodeSQL, cluster, node.Name, node.Usage); err != nil {
				return err
			}
		}
		for _, statement := range []string{deleteGoneNodeServicesSQL, deleteGoneNodeChecksSQL} {
			if _, err := tx.ExecContext(ctx, statement, cluster, cluster); err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(ctx, topologyOKSQL, cluster, now.UnixMilli())
		return err
	})
	if err != nil {
		return fmt.Errorf("state: replace nodes: %w", err)
	}
	return nil
}

// Nodes returns the stored nodes of a cluster ordered by name.
//
// It returns a database error, if any.
func (s *Store) Nodes(ctx context.Context, cluster string) ([]NodeInfo, error) {
	var nodes []NodeInfo
	err := eachRow(ctx, s.db, listNodesSQL, []any{cluster}, func(rows *sql.Rows) error {
		var node NodeInfo
		if err := rows.Scan(&node.Name, &node.Usage); err != nil {
			return err
		}
		nodes = append(nodes, node)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("state: nodes: %w", err)
	}
	return nodes, nil
}

// RecordTopologyFailure records that the node list could not be refreshed. The stored list stays,
// and status reports the topology as stale.
//
// It returns a database error, if any.
func (s *Store) RecordTopologyFailure(ctx context.Context, cluster string, cause error) error {
	if _, err := s.db.ExecContext(ctx, topologyFailedSQL, cluster, errorText(cause)); err != nil {
		return fmt.Errorf("state: record topology failure: %w", err)
	}
	return nil
}

// SetClusterPause records that a cluster is paused until a time, with the reason. A zero time
// clears the pause.
//
// It returns a database error, if any.
func (s *Store) SetClusterPause(ctx context.Context, cluster string, until time.Time, reason string) error {
	if _, err := s.db.ExecContext(ctx, pauseSQL, cluster, optionalMillis(until), reason); err != nil {
		return fmt.Errorf("state: set cluster pause: %w", err)
	}
	return nil
}

// ClusterPause returns the time until which a cluster is paused, or the zero time if it is not.
//
// It returns a database error, if any.
func (s *Store) ClusterPause(ctx context.Context, cluster string) (time.Time, error) {
	var until sql.NullInt64
	err := s.db.QueryRowContext(ctx, clusterPauseSQL, cluster).Scan(&until)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("state: cluster pause: %w", err)
	}
	return optionalTime(until), nil
}

// ListingState returns the listing progress of one service on one node, or the zero value if
// nothing was listed yet.
//
// It returns a database error, if any.
func (s *Store) ListingState(ctx context.Context, cluster, node, service string) (Listing, error) {
	var windowEnd, listedAt int64
	var fullAt sql.NullInt64
	err := s.db.QueryRowContext(ctx, listingSQL, cluster, node, service).Scan(&windowEnd, &listedAt, &fullAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Listing{}, nil
	}
	if err != nil {
		return Listing{}, fmt.Errorf("state: listing state: %w", err)
	}
	return Listing{WindowEnd: fromMillis(windowEnd), ListedAt: fromMillis(listedAt), FullAt: optionalTime(fullAt)}, nil
}

// RecordListing stores the progress after a successful listing. A zero FullAt keeps the stored one.
//
// It returns a database error, if any.
func (s *Store) RecordListing(ctx context.Context, cluster, node, service string, l Listing) error {
	_, err := s.db.ExecContext(ctx, recordListingSQL, cluster, node, service,
		l.WindowEnd.UnixMilli(), l.ListedAt.UnixMilli(), optionalMillis(l.FullAt))
	if err != nil {
		return fmt.Errorf("state: record listing: %w", err)
	}
	return nil
}

// RecordNodeStatus stores whether a node answered, with the error text of a failure.
//
// It returns a database error, if any.
func (s *Store) RecordNodeStatus(ctx context.Context, cluster, node string, reachable bool, cause error, now time.Time) error {
	_, err := s.db.ExecContext(ctx, nodeStatusSQL, cluster, node, reachable, errorText(cause), now.UnixMilli())
	if err != nil {
		return fmt.Errorf("state: record node status: %w", err)
	}
	return nil
}

// LoadSDL returns the SDL state of a node, or the zero value if none was saved.
//
// It returns a database error, if any.
func (s *Store) LoadSDL(ctx context.Context, cluster, node string) (SDLState, error) {
	var sdl SDLState
	var horizon int64
	err := s.db.QueryRowContext(ctx, loadSDLSQL, cluster, node).Scan(&sdl.Gaps, &sdl.Suspected, &sdl.Confirmed, &horizon)
	if errors.Is(err, sql.ErrNoRows) {
		return SDLState{}, nil
	}
	if err != nil {
		return SDLState{}, fmt.Errorf("state: load sdl: %w", err)
	}
	sdl.Horizon = time.Duration(horizon) * time.Millisecond
	return sdl, nil
}

// SaveSDL stores the SDL state of a node.
//
// It returns a database error, if any.
func (s *Store) SaveSDL(ctx context.Context, cluster, node string, sdl SDLState) error {
	_, err := s.db.ExecContext(ctx, saveSDLSQL, cluster, node, sdl.Gaps, sdl.Suspected, sdl.Confirmed,
		sdl.Horizon.Milliseconds())
	if err != nil {
		return fmt.Errorf("state: save sdl: %w", err)
	}
	return nil
}

// RecordDownload adds one finished transfer to the cumulative counters of a node.
//
// size is the number of stored bytes and elapsed the duration of the transfer.
//
// It returns a database error, if any.
func (s *Store) RecordDownload(ctx context.Context, cluster, node string, size int64, elapsed time.Duration) error {
	_, err := s.db.ExecContext(ctx, downloadSQL, cluster, node, CounterDownload, size, elapsed.Milliseconds())
	if err != nil {
		return fmt.Errorf("state: record download: %w", err)
	}
	return nil
}
