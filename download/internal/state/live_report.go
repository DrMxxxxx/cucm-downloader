package state

import (
	"context"
	"database/sql"
)

const (
	liveEntryCountsSQL = `
		SELECT cluster, node, COUNT(*) FROM live_files WHERE sealed_at IS NULL GROUP BY cluster, node`

	liveGenerationCountsSQL = `
		SELECT e.cluster, e.node, COUNT(*), COALESCE(SUM(g.size), 0)
		FROM live_generations g JOIN live_files e ON e.id = g.live_id
		WHERE g.removed_at IS NULL GROUP BY e.cluster, e.node`

	liveErrorsSQL = `
		SELECT cluster, node, remote_path, last_error FROM live_files
		WHERE last_error <> '' ORDER BY cluster, node, remote_path`
)

// IsZero reports whether the node has no live data at all: no entry, no file and no counter. A
// node without live_include stays zero.
func (r LiveReport) IsZero() bool {
	return len(r.Errors) == 0 && r.Files == 0 && r.Generations == 0 && r.Bytes == 0 && r.Fetches == 0 &&
		r.FetchedBytes == 0 && r.AppendedBytes == 0 && r.GenerationsStarted == 0 && r.Mismatches == 0 &&
		r.Removed == 0 && r.Vanished == 0 && r.Orphans == 0 && r.Unterminated == 0 && r.Incomplete == 0
}

// addCounter puts one cumulative live counter into the report. A name that is no live counter is
// ignored.
func (r *LiveReport) addCounter(name string, counter Counter) {
	switch name {
	case CounterLiveFetch:
		r.Fetches, r.FetchedBytes = counter.Files, counter.Bytes
	case CounterLiveAppend:
		r.AppendedBytes = counter.Bytes
	case CounterLiveGeneration:
		r.GenerationsStarted = counter.Files
	case CounterLiveMismatch:
		r.Mismatches = counter.Files
	case CounterLiveRemoved:
		r.Removed = counter.Files
	case CounterLiveVanished:
		r.Vanished = counter.Files
	case CounterLiveOrphan:
		r.Orphans = counter.Files
	case CounterLiveUnterminated:
		r.Unterminated = counter.Files
	case CounterLiveIncomplete:
		r.Incomplete = counter.Files
	}
}

// addNodeLive fills the live fields of the node reports that the counters do not hold: the entries
// and generations that exist now, and the entries with an error.
func addNodeLive(ctx context.Context, tx *sql.Tx, nodes []NodeReport) error {
	for _, add := range []func(context.Context, *sql.Tx, []NodeReport) error{addLiveEntries, addLiveGenerations, addLiveErrors} {
		if err := add(ctx, tx, nodes); err != nil {
			return err
		}
	}
	return nil
}

// addLiveEntries fills the number of entries that are not sealed.
func addLiveEntries(ctx context.Context, tx *sql.Tx, nodes []NodeReport) error {
	index := nodeIndex(nodes)
	return eachRow(ctx, tx, liveEntryCountsSQL, nil, func(rows *sql.Rows) error {
		var cluster, node string
		var count int64
		if err := rows.Scan(&cluster, &node, &count); err != nil {
			return err
		}
		if position, found := index[[2]string{cluster, node}]; found {
			nodes[position].Live.Files = count
		}
		return nil
	})
}

// addLiveGenerations fills the number and size of the generation files still on disk.
func addLiveGenerations(ctx context.Context, tx *sql.Tx, nodes []NodeReport) error {
	index := nodeIndex(nodes)
	return eachRow(ctx, tx, liveGenerationCountsSQL, nil, func(rows *sql.Rows) error {
		var cluster, node string
		var count, size int64
		if err := rows.Scan(&cluster, &node, &count, &size); err != nil {
			return err
		}
		if position, found := index[[2]string{cluster, node}]; found {
			nodes[position].Live.Generations, nodes[position].Live.Bytes = count, size
		}
		return nil
	})
}

// addLiveErrors fills the entries that have an error.
func addLiveErrors(ctx context.Context, tx *sql.Tx, nodes []NodeReport) error {
	index := nodeIndex(nodes)
	return eachRow(ctx, tx, liveErrorsSQL, nil, func(rows *sql.Rows) error {
		var cluster, node string
		var failure LiveError
		if err := rows.Scan(&cluster, &node, &failure.RemotePath, &failure.Error); err != nil {
			return err
		}
		if position, found := index[[2]string{cluster, node}]; found {
			nodes[position].Live.Errors = append(nodes[position].Live.Errors, failure)
		}
		return nil
	})
}

// nodeIndex maps the cluster and node of each report to its position in nodes. A pair is unique
// because (cluster, node) is the primary key of the nodes table.
func nodeIndex(nodes []NodeReport) map[[2]string]int {
	index := make(map[[2]string]int, len(nodes))
	for position, node := range nodes {
		index[[2]string{node.Cluster, node.Node}] = position
	}
	return index
}
