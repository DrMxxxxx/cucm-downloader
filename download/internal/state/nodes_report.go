package state

import (
	"context"
	"database/sql"
	"slices"
	"time"
)

const (
	clusterStatusSQL = `SELECT cluster, topology_at, topology_error, paused_until, pause_reason
		FROM cluster_status ORDER BY cluster`

	// A LIKE on the name is case-insensitive for ASCII, which matches SDL files in any case.
	nodeReportsSQL = `
		SELECT n.cluster, n.node, n.usage, COALESCE(s.reachable, 0), COALESCE(s.error, ''),
			(SELECT MAX(l.listed_at) FROM listings l WHERE l.cluster = n.cluster AND l.node = n.node),
			(SELECT COUNT(*) FROM files f WHERE f.cluster = n.cluster AND f.node = n.node
				AND f.status IN ('pending', 'failed')),
			(SELECT MIN(f.first_seen_at) FROM files f WHERE f.cluster = n.cluster AND f.node = n.node
				AND f.status IN ('pending', 'failed') AND f.name LIKE 'SDL%'),
			COALESCE(d.suspected, 0), COALESCE(d.confirmed, 0), COALESCE(d.horizon_ms, 0)
		FROM nodes n
		LEFT JOIN node_status s ON s.cluster = n.cluster AND s.node = n.node
		LEFT JOIN sdl_state d ON d.cluster = n.cluster AND d.node = n.node
		ORDER BY n.cluster, n.node`

	nodeCountersSQL = `SELECT cluster, node, name, files, bytes, millis FROM node_counters`
)

// readClusterStatus merges the topology and pause state into the cluster reports. A cluster that
// has no file rows yet gets its own report.
func readClusterStatus(ctx context.Context, tx *sql.Tx, reports []ClusterReport) ([]ClusterReport, error) {
	err := eachRow(ctx, tx, clusterStatusSQL, nil, func(rows *sql.Rows) error {
		var cluster string
		var topologyAt, pausedUntil sql.NullInt64
		var topologyError, pauseReason string
		if err := rows.Scan(&cluster, &topologyAt, &topologyError, &pausedUntil, &pauseReason); err != nil {
			return err
		}
		index := slices.IndexFunc(reports, func(r ClusterReport) bool { return r.Cluster == cluster })
		if index < 0 {
			reports = append(reports, ClusterReport{Cluster: cluster})
			index = len(reports) - 1
		}
		reports[index].TopologyAt = optionalTime(topologyAt)
		reports[index].TopologyError = topologyError
		reports[index].PausedUntil = optionalTime(pausedUntil)
		reports[index].PauseReason = pauseReason
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(reports, func(a, b ClusterReport) int {
		switch {
		case a.Cluster < b.Cluster:
			return -1
		case a.Cluster > b.Cluster:
			return 1
		default:
			return 0
		}
	})
	return reports, nil
}

func readNodeReports(ctx context.Context, tx *sql.Tx, now time.Time) ([]NodeReport, error) {
	nodes, err := queryNodes(ctx, tx, now)
	if err != nil {
		return nil, err
	}
	if err := addNodeCounters(ctx, tx, nodes); err != nil {
		return nil, err
	}
	if err := addNodeLive(ctx, tx, nodes); err != nil {
		return nil, err
	}
	return nodes, addNodeServices(ctx, tx, nodes)
}

func queryNodes(ctx context.Context, tx *sql.Tx, now time.Time) ([]NodeReport, error) {
	nodes := []NodeReport{}
	err := eachRow(ctx, tx, nodeReportsSQL, nil, func(rows *sql.Rows) error {
		var node NodeReport
		var listedAt, oldestSDL sql.NullInt64
		var horizon int64
		err := rows.Scan(&node.Cluster, &node.Node, &node.Usage, &node.Reachable, &node.Error,
			&listedAt, &node.Queue, &oldestSDL, &node.GapsSuspected, &node.GapsConfirmed, &horizon)
		if err != nil {
			return err
		}
		node.LastListingAt = optionalTime(listedAt)
		if oldestSDL.Valid {
			node.OldestSDLQueueAge = max(0, now.Sub(fromMillis(oldestSDL.Int64)))
		}
		node.SDLHorizon = time.Duration(horizon) * time.Millisecond
		nodes = append(nodes, node)
		return nil
	})
	return nodes, err
}

func addNodeCounters(ctx context.Context, tx *sql.Tx, nodes []NodeReport) error {
	index := nodeIndex(nodes)
	return eachRow(ctx, tx, nodeCountersSQL, nil, func(rows *sql.Rows) error {
		var cluster, node, name string
		var counter Counter
		if err := rows.Scan(&cluster, &node, &name, &counter.Files, &counter.Bytes, &counter.Millis); err != nil {
			return err
		}
		position, found := index[[2]string{cluster, node}]
		if !found {
			return nil
		}
		switch name {
		case CounterStored:
			nodes[position].Stored = counter
		case CounterFailed:
			nodes[position].Failed = counter
		case CounterLost:
			nodes[position].Lost = counter
		case CounterIngested:
			nodes[position].Ingested = counter
		case CounterEmpty:
			nodes[position].Empty = counter
		case CounterEvicted:
			nodes[position].Evicted = counter
		case CounterDownload:
			nodes[position].Downloads = counter
		default:
			nodes[position].Live.addCounter(name, counter)
		}
		return nil
	})
}
