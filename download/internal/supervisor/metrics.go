package supervisor

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	// metricsInterval is the period of the metrics event.
	metricsInterval = time.Minute

	metricsEvent = "metrics"
	eventKey     = "event"
)

// Counters are cumulative and come from the state database, so a restart does not reset them.
type counterMetrics struct {
	Files int64 `json:"files"`
	Bytes int64 `json:"bytes"`
}

type instanceMetrics struct {
	BufferFiles    int64  `json:"buffer_files"`
	BufferBytes    int64  `json:"buffer_bytes"`
	FreeBytes      uint64 `json:"free_bytes"`
	DiskLevel      string `json:"disk_level"`
	Paused         bool   `json:"paused"`
	VolumeVerified bool   `json:"volume_verified"`
	LiveBytes      int64  `json:"live_bytes"`
}

// liveMetrics is the live mode of one node. Files counts the entries not sealed, Generations
// and Bytes the files still on disk, and the rest are cumulative counters.
type liveMetrics struct {
	Files              int64 `json:"files"`
	Generations        int64 `json:"generations"`
	Bytes              int64 `json:"bytes"`
	Fetches            int64 `json:"fetches"`
	FetchedBytes       int64 `json:"fetched_bytes"`
	AppendedBytes      int64 `json:"appended_bytes"`
	GenerationsStarted int64 `json:"generations_started"`
	Mismatches         int64 `json:"mismatches"`
	Removed            int64 `json:"removed"`
	Vanished           int64 `json:"vanished"`
	Orphans            int64 `json:"orphans"`
	Unterminated       int64 `json:"unterminated"`
	Incomplete         int64 `json:"incomplete"`
}

type nodeMetrics struct {
	Name                 string         `json:"name"`
	Reachable            bool           `json:"reachable"`
	Stored               counterMetrics `json:"stored"`
	Failed               int64          `json:"failed"`
	Lost                 counterMetrics `json:"lost"`
	Ingested             counterMetrics `json:"ingested"`
	Empty                counterMetrics `json:"empty"`
	Evicted              counterMetrics `json:"evicted"`
	LastListingAt        string         `json:"last_listing_at,omitempty"`
	QueueLength          int64          `json:"queue_length"`
	OldestSDLQueueAgeSec float64        `json:"oldest_sdl_queue_age_seconds"`
	SDLGapsSuspected     int            `json:"sdl_gaps_suspected"`
	SDLGapsConfirmed     int            `json:"sdl_gaps_confirmed"`
	ActiveDownloads      int            `json:"active_downloads"`
	MeanDownloadMillis   int64          `json:"mean_download_millis"`
	Live                 liveMetrics    `json:"live"`
}

type clusterMetrics struct {
	Name               string        `json:"name"`
	NodesKnown         int           `json:"nodes_known"`
	NodesReachable     int           `json:"nodes_reachable"`
	EnabledServices    int           `json:"enabled_services"`
	InsecureSkipVerify bool          `json:"insecure_skip_verify"`
	TopologyStale      bool          `json:"topology_stale"`
	Paused             bool          `json:"paused"`
	Nodes              []nodeMetrics `json:"nodes"`
}

// emitMetrics writes the metrics event as one JSON line.
func (s *Service) emitMetrics(ctx context.Context, now time.Time, syncers map[string]*logsync.Syncer) error {
	report, err := s.deps.Sync.Store.Report(ctx, now)
	if err != nil {
		return fmt.Errorf("supervisor: metrics: %w", err)
	}
	instance, clusters := s.buildMetrics(report, now, syncers)
	s.deps.Log.Info(metricsEvent, slog.String(eventKey, metricsEvent),
		slog.Any("instance", instance), slog.Any("clusters", clusters))
	return nil
}

func (s *Service) buildMetrics(report state.Report, now time.Time, syncers map[string]*logsync.Syncer) (instanceMetrics, []clusterMetrics) {
	instance := instanceMetrics{
		FreeBytes:      report.Disk.FreeBytes,
		DiskLevel:      report.Disk.Level,
		Paused:         s.deps.Guard.Paused(),
		VolumeVerified: s.volumeVerified.Load(),
	}
	for _, cluster := range report.Clusters {
		instance.BufferFiles += cluster.Stored + cluster.Evicting
		instance.BufferBytes += cluster.StoredBytes
	}
	for _, node := range report.Nodes {
		instance.LiveBytes += node.Live.Bytes
	}
	clusters := make([]clusterMetrics, 0, len(s.deps.Sync.Clusters))
	for _, deps := range s.deps.Sync.Clusters {
		clusters = append(clusters, clusterOf(deps, report, now, syncers[deps.Config.Name]))
	}
	return instance, clusters
}

func clusterOf(deps ClusterDeps, report state.Report, now time.Time, syncer *logsync.Syncer) clusterMetrics {
	metrics := clusterMetrics{
		Name:               deps.Config.Name,
		EnabledServices:    len(deps.Config.Services),
		InsecureSkipVerify: deps.Config.InsecureSkipVerify,
		Nodes:              []nodeMetrics{},
	}
	for _, cluster := range report.Clusters {
		if cluster.Cluster == deps.Config.Name {
			metrics.TopologyStale = cluster.TopologyError != ""
			metrics.Paused = cluster.PausedUntil.After(now)
		}
	}
	for _, node := range report.Nodes {
		if node.Cluster != deps.Config.Name {
			continue
		}
		metrics.NodesKnown++
		if node.Reachable {
			metrics.NodesReachable++
		}
		metrics.Nodes = append(metrics.Nodes, nodeOf(node, syncer))
	}
	return metrics
}

func nodeOf(node state.NodeReport, syncer *logsync.Syncer) nodeMetrics {
	metrics := nodeMetrics{
		Name:                 node.Node,
		Reachable:            node.Reachable,
		Stored:               counterOf(node.Stored),
		Failed:               node.Failed.Files,
		Lost:                 counterOf(node.Lost),
		Ingested:             counterOf(node.Ingested),
		Empty:                counterOf(node.Empty),
		Evicted:              counterOf(node.Evicted),
		QueueLength:          node.Queue,
		OldestSDLQueueAgeSec: node.OldestSDLQueueAge.Seconds(),
		SDLGapsSuspected:     node.GapsSuspected,
		SDLGapsConfirmed:     node.GapsConfirmed,
		Live:                 liveOf(node.Live),
	}
	if !node.LastListingAt.IsZero() {
		metrics.LastListingAt = node.LastListingAt.UTC().Format(time.RFC3339)
	}
	if node.Downloads.Files > 0 {
		metrics.MeanDownloadMillis = node.Downloads.Millis / node.Downloads.Files
	}
	if syncer != nil {
		metrics.ActiveDownloads = syncer.ActiveDownloads(node.Node)
	}
	return metrics
}

func counterOf(c state.Counter) counterMetrics {
	return counterMetrics{Files: c.Files, Bytes: c.Bytes}
}

func liveOf(report state.LiveReport) liveMetrics {
	return liveMetrics{
		Files:              report.Files,
		Generations:        report.Generations,
		Bytes:              report.Bytes,
		Fetches:            report.Fetches,
		FetchedBytes:       report.FetchedBytes,
		AppendedBytes:      report.AppendedBytes,
		GenerationsStarted: report.GenerationsStarted,
		Mismatches:         report.Mismatches,
		Removed:            report.Removed,
		Vanished:           report.Vanished,
		Orphans:            report.Orphans,
		Unterminated:       report.Unterminated,
		Incomplete:         report.Incomplete,
	}
}
