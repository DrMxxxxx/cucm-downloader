package main

import (
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// The types below are the output of status --json. They are separate from state.Report so that the
// field names, the units and the empty cases of the JSON do not depend on the Go types of the
// store. Durations are seconds as float64 and times are RFC 3339 in UTC; a time that was never set
// is left out. Lists are never null.

type statusJSON struct {
	GeneratedAt string        `json:"generated_at,omitempty"`
	HeartbeatAt string        `json:"heartbeat_at,omitempty"`
	Disk        diskJSON      `json:"disk"`
	Sweep       sweepJSON     `json:"sweep"`
	Clusters    []clusterJSON `json:"clusters"`
	Nodes       []nodeJSON    `json:"nodes"`
}

type diskJSON struct {
	Level     string `json:"level"`
	FreeBytes uint64 `json:"free_bytes"`
	Since     string `json:"since,omitempty"`
	CheckedAt string `json:"checked_at,omitempty"`
	Error     string `json:"error"`
}

type sweepJSON struct {
	At         string `json:"at,omitempty"`
	Ingested   int    `json:"ingested"`
	Evicted    int    `json:"evicted"`
	Failed     int    `json:"failed"`
	PurgedRows int64  `json:"purged_rows"`
	PrunedDirs int    `json:"pruned_dirs"`
	Error      string `json:"error"`
}

type clusterJSON struct {
	Name                   string  `json:"name"`
	InsecureSkipVerify     bool    `json:"insecure_skip_verify"`
	Pending                int64   `json:"pending"`
	Failed                 int64   `json:"failed"`
	Stored                 int64   `json:"stored"`
	Lost                   int64   `json:"lost"`
	Ingested               int64   `json:"ingested"`
	Evicting               int64   `json:"evicting"`
	Evicted                int64   `json:"evicted"`
	StoredBytes            int64   `json:"stored_bytes"`
	OldestOpenAgeSeconds   float64 `json:"oldest_open_age_seconds"`
	OldestStoredAgeSeconds float64 `json:"oldest_stored_age_seconds"`
	TopologyAt             string  `json:"topology_at,omitempty"`
	TopologyError          string  `json:"topology_error"`
	PausedUntil            string  `json:"paused_until,omitempty"`
	PauseReason            string  `json:"pause_reason"`
}

type nodeJSON struct {
	Cluster                  string        `json:"cluster"`
	Name                     string        `json:"name"`
	Usage                    string        `json:"usage"`
	Reachable                bool          `json:"reachable"`
	Error                    string        `json:"error"`
	LastListingAt            string        `json:"last_listing_at,omitempty"`
	QueueLength              int64         `json:"queue_length"`
	OldestSDLQueueAgeSeconds float64       `json:"oldest_sdl_queue_age_seconds"`
	SDLAlarm                 string        `json:"sdl_alarm"`
	SDLGapsSuspected         int           `json:"sdl_gaps_suspected"`
	SDLGapsConfirmed         int           `json:"sdl_gaps_confirmed"`
	SDLHorizonSeconds        float64       `json:"sdl_horizon_seconds"`
	Services                 []serviceJSON `json:"services"`
	ServicesCheckedAt        string        `json:"services_checked_at,omitempty"`
	ServicesError            string        `json:"services_error"`
	Stored                   counterJSON   `json:"stored"`
	Lost                     counterJSON   `json:"lost"`
	Ingested                 counterJSON   `json:"ingested"`
	Empty                    counterJSON   `json:"empty"`
	Evicted                  counterJSON   `json:"evicted"`
	Downloads                counterJSON   `json:"downloads"`
	Failed                   int64         `json:"failed"`
	Live                     liveJSON      `json:"live"`
}

// counterJSON leaves out the milliseconds of state.Counter: they are bookkeeping, not an
// operational figure.
type counterJSON struct {
	Files int64 `json:"files"`
	Bytes int64 `json:"bytes"`
}

type serviceJSON struct {
	Name   string `json:"name"`
	Status int    `json:"status"`
}

type liveJSON struct {
	Files              int64           `json:"files"`
	Generations        int64           `json:"generations"`
	Bytes              int64           `json:"bytes"`
	Fetches            int64           `json:"fetches"`
	FetchedBytes       int64           `json:"fetched_bytes"`
	AppendedBytes      int64           `json:"appended_bytes"`
	GenerationsStarted int64           `json:"generations_started"`
	Mismatches         int64           `json:"mismatches"`
	Removed            int64           `json:"removed"`
	Vanished           int64           `json:"vanished"`
	Orphans            int64           `json:"orphans"`
	Unterminated       int64           `json:"unterminated"`
	Incomplete         int64           `json:"incomplete"`
	Errors             []liveErrorJSON `json:"errors"`
}

type liveErrorJSON struct {
	RemotePath string `json:"remote_path"`
	Error      string `json:"error"`
}

// statusJSONOf converts the report to its JSON output type. It does no I/O.
func statusJSONOf(report state.Report) statusJSON {
	out := statusJSON{
		GeneratedAt: jsonTime(report.GeneratedAt),
		HeartbeatAt: jsonTime(report.Heartbeat),
		Disk: diskJSON{
			Level:     report.Disk.Level,
			FreeBytes: report.Disk.FreeBytes,
			Since:     jsonTime(report.Disk.Since),
			CheckedAt: jsonTime(report.Disk.CheckedAt),
			Error:     report.Disk.Error,
		},
		Sweep: sweepJSON{
			At:         jsonTime(report.Sweep.At),
			Ingested:   report.Sweep.Ingested,
			Evicted:    report.Sweep.Evicted,
			Failed:     report.Sweep.Failed,
			PurgedRows: report.Sweep.PurgedRows,
			PrunedDirs: report.Sweep.PrunedDirs,
			Error:      report.Sweep.Error,
		},
		Clusters: make([]clusterJSON, 0, len(report.Clusters)),
		Nodes:    make([]nodeJSON, 0, len(report.Nodes)),
	}
	for _, cluster := range report.Clusters {
		out.Clusters = append(out.Clusters, clusterJSONOf(cluster))
	}
	for _, node := range report.Nodes {
		out.Nodes = append(out.Nodes, nodeJSONOf(node))
	}
	return out
}

func clusterJSONOf(cluster state.ClusterReport) clusterJSON {
	return clusterJSON{
		Name:                   cluster.Cluster,
		InsecureSkipVerify:     cluster.InsecureSkipVerify,
		Pending:                cluster.Pending,
		Failed:                 cluster.Failed,
		Stored:                 cluster.Stored,
		Lost:                   cluster.Lost,
		Ingested:               cluster.Ingested,
		Evicting:               cluster.Evicting,
		Evicted:                cluster.Evicted,
		StoredBytes:            cluster.StoredBytes,
		OldestOpenAgeSeconds:   cluster.OldestOpenAge.Seconds(),
		OldestStoredAgeSeconds: cluster.OldestStoredAge.Seconds(),
		TopologyAt:             jsonTime(cluster.TopologyAt),
		TopologyError:          cluster.TopologyError,
		PausedUntil:            jsonTime(cluster.PausedUntil),
		PauseReason:            cluster.PauseReason,
	}
}

func nodeJSONOf(node state.NodeReport) nodeJSON {
	services := make([]serviceJSON, 0, len(node.Services))
	for _, service := range node.Services {
		services = append(services, serviceJSON{Name: service.Name, Status: service.Status})
	}
	return nodeJSON{
		Cluster:                  node.Cluster,
		Name:                     node.Node,
		Usage:                    node.Usage,
		Reachable:                node.Reachable,
		Error:                    node.Error,
		LastListingAt:            jsonTime(node.LastListingAt),
		QueueLength:              node.Queue,
		OldestSDLQueueAgeSeconds: node.OldestSDLQueueAge.Seconds(),
		SDLAlarm:                 node.SDLAlarm,
		SDLGapsSuspected:         node.GapsSuspected,
		SDLGapsConfirmed:         node.GapsConfirmed,
		SDLHorizonSeconds:        node.SDLHorizon.Seconds(),
		Services:                 services,
		ServicesCheckedAt:        jsonTime(node.ServicesCheckedAt),
		ServicesError:            node.ServicesError,
		Stored:                   counterJSONOf(node.Stored),
		Lost:                     counterJSONOf(node.Lost),
		Ingested:                 counterJSONOf(node.Ingested),
		Empty:                    counterJSONOf(node.Empty),
		Evicted:                  counterJSONOf(node.Evicted),
		Downloads:                counterJSONOf(node.Downloads),
		Failed:                   node.Failed.Files,
		Live:                     liveJSONOf(node.Live),
	}
}

func counterJSONOf(counter state.Counter) counterJSON {
	return counterJSON{Files: counter.Files, Bytes: counter.Bytes}
}

func liveJSONOf(live state.LiveReport) liveJSON {
	failures := make([]liveErrorJSON, 0, len(live.Errors))
	for _, failure := range live.Errors {
		failures = append(failures, liveErrorJSON{RemotePath: failure.RemotePath, Error: failure.Error})
	}
	return liveJSON{
		Files:              live.Files,
		Generations:        live.Generations,
		Bytes:              live.Bytes,
		Fetches:            live.Fetches,
		FetchedBytes:       live.FetchedBytes,
		AppendedBytes:      live.AppendedBytes,
		GenerationsStarted: live.GenerationsStarted,
		Mismatches:         live.Mismatches,
		Removed:            live.Removed,
		Vanished:           live.Vanished,
		Orphans:            live.Orphans,
		Unterminated:       live.Unterminated,
		Incomplete:         live.Incomplete,
		Errors:             failures,
	}
}

// jsonTime returns the RFC 3339 text in UTC, or "" for a time that was never set, which omitempty
// then leaves out.
func jsonTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}
