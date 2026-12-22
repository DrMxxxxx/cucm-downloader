package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	maxHeartbeatAge = 2 * time.Minute
	neverText       = "never"
)

func openReadOnlyStore(opts options) (*state.Store, config.Config, error) {
	cfg, err := config.Load(opts.configPath)
	if err != nil {
		return nil, config.Config{}, err
	}
	store, err := state.OpenReadOnly(databasePath(cfg))
	return store, cfg, err
}

// annotate adds what only the configuration knows: the clusters without TLS verification and the
// SDL alarm, which compares the queue age with the horizon or with sdl_deadline.
func annotate(report *state.Report, cfg config.Config) {
	deadlines := make(map[string]time.Duration, len(cfg.Clusters))
	for _, cluster := range cfg.Clusters {
		deadlines[cluster.Name] = cluster.SDLDeadline
		if cluster.InsecureSkipVerify {
			markInsecure(report, cluster.Name)
		}
	}
	for index := range report.Nodes {
		node := &report.Nodes[index]
		horizon := node.SDLHorizon
		if horizon == 0 {
			horizon = deadlines[node.Cluster]
		}
		node.SDLAlarm = string(logsync.SDLAlarm(node.OldestSDLQueueAge, horizon))
	}
}

func markInsecure(report *state.Report, name string) {
	for index := range report.Clusters {
		if report.Clusters[index].Cluster == name {
			report.Clusters[index].InsecureSkipVerify = true
			return
		}
	}
	report.Clusters = append(report.Clusters, state.ClusterReport{Cluster: name, InsecureSkipVerify: true})
}

func runStatus(opts options, stdout, stderr io.Writer) int {
	store, cfg, err := openReadOnlyStore(opts)
	if err != nil {
		return fail(stderr, err)
	}
	defer closeStore(store, stderr)
	report, err := store.Report(context.Background(), time.Now())
	if err != nil {
		return fail(stderr, err)
	}
	annotate(&report, cfg)
	if err := printReport(stdout, report, opts.json); err != nil {
		return fail(stderr, err)
	}
	return exitOK
}

func printReport(stdout io.Writer, report state.Report, asJSON bool) error {
	if asJSON {
		encoder := json.NewEncoder(stdout)
		encoder.SetIndent("", "  ")
		return encoder.Encode(statusJSONOf(report))
	}
	_, err := io.WriteString(stdout, formatReport(report))
	return err
}

func formatReport(report state.Report) string {
	var text strings.Builder
	fmt.Fprintf(&text, "generated: %s\n", formatTime(report.GeneratedAt))
	fmt.Fprintf(&text, "heartbeat: %s\n", formatTime(report.Heartbeat))
	disk := report.Disk
	fmt.Fprintf(&text, "disk: level=%s free_bytes=%d since=%s checked=%s\n",
		disk.Level, disk.FreeBytes, formatTime(disk.Since), formatTime(disk.CheckedAt))
	if disk.Error != "" {
		fmt.Fprintf(&text, "disk error: %s\n", disk.Error)
	}
	sweep := report.Sweep
	fmt.Fprintf(&text, "sweep: at=%s ingested=%d evicted=%d failed=%d purged_rows=%d pruned_dirs=%d\n",
		formatTime(sweep.At), sweep.Ingested, sweep.Evicted, sweep.Failed, sweep.PurgedRows,
		sweep.PrunedDirs)
	if sweep.Error != "" {
		fmt.Fprintf(&text, "sweep error: %s\n", sweep.Error)
	}
	for _, cluster := range report.Clusters {
		fmt.Fprintf(&text,
			"cluster %s: pending=%d failed=%d stored=%d lost=%d ingested=%d evicting=%d evicted=%d "+
				"stored_bytes=%d oldest_open=%s oldest_stored=%s\n",
			cluster.Cluster, cluster.Pending, cluster.Failed, cluster.Stored, cluster.Lost,
			cluster.Ingested, cluster.Evicting, cluster.Evicted, cluster.StoredBytes, cluster.OldestOpenAge,
			cluster.OldestStoredAge)
		writeClusterDetails(&text, cluster)
	}
	for _, node := range report.Nodes {
		writeNode(&text, node)
	}
	return text.String()
}

// writeClusterDetails adds the lines that exist only when there is something to say, so that a
// cluster without a fault prints one line.
func writeClusterDetails(text *strings.Builder, cluster state.ClusterReport) {
	if cluster.InsecureSkipVerify {
		fmt.Fprintf(text, "cluster %s: TLS verification is OFF (insecure_skip_verify)\n", cluster.Cluster)
	}
	if cluster.TopologyError != "" {
		fmt.Fprintf(text, "cluster %s: topology_stale since=%s error=%s\n",
			cluster.Cluster, formatTime(cluster.TopologyAt), cluster.TopologyError)
	}
	if !cluster.PausedUntil.IsZero() {
		fmt.Fprintf(text, "cluster %s: paused until=%s reason=%s\n",
			cluster.Cluster, formatTime(cluster.PausedUntil), cluster.PauseReason)
	}
}

func writeNode(text *strings.Builder, node state.NodeReport) {
	fmt.Fprintf(text,
		"node %s/%s: reachable=%t last_listing=%s queue=%d oldest_sdl_queue=%s sdl_alarm=%s "+
			"sdl_gaps_suspected=%d sdl_gaps_confirmed=%d sdl_horizon=%s\n",
		node.Cluster, node.Node, node.Reachable, formatTime(node.LastListingAt), node.Queue,
		node.OldestSDLQueueAge, node.SDLAlarm, node.GapsSuspected, node.GapsConfirmed, node.SDLHorizon)
	fmt.Fprintf(text,
		"node %s/%s: stored=%d/%dB failed_attempts=%d lost=%d ingested=%d evicted=%d downloads=%d\n",
		node.Cluster, node.Node, node.Stored.Files, node.Stored.Bytes, node.Failed.Files,
		node.Lost.Files, node.Ingested.Files, node.Evicted.Files, node.Downloads.Files)
	if node.Error != "" {
		fmt.Fprintf(text, "node %s/%s: error=%s\n", node.Cluster, node.Node, node.Error)
	}
	writeNodeLive(text, node)
	writeNodeServices(text, node)
}

// writeNodeLive prints the live mode of a node and its entries with an error. A node
// without live data prints nothing.
func writeNodeLive(text *strings.Builder, node state.NodeReport) {
	live := node.Live
	if live.IsZero() {
		return
	}
	fmt.Fprintf(text, "live %s/%s: files=%d generations=%d bytes=%d appended=%d fetched=%d mismatches=%d vanished=%d\n",
		node.Cluster, node.Node, live.Files, live.Generations, live.Bytes, live.AppendedBytes, live.FetchedBytes,
		live.Mismatches, live.Vanished)
	for _, failure := range live.Errors {
		fmt.Fprintf(text, "live %s/%s %s: error=%s\n", node.Cluster, node.Node, failure.RemotePath, failure.Error)
	}
}

// writeNodeServices prints the service states that AST reported, and why the latest check had no
// current data, if so. A node that was never checked prints nothing.
func writeNodeServices(text *strings.Builder, node state.NodeReport) {
	if node.ServicesCheckedAt.IsZero() {
		return
	}
	fmt.Fprintf(text, "node %s/%s: services checked=%s", node.Cluster, node.Node, formatTime(node.ServicesCheckedAt))
	for _, service := range node.Services {
		fmt.Fprintf(text, " %s=%d", service.Name, service.Status)
	}
	text.WriteString("\n")
	if node.ServicesError != "" {
		fmt.Fprintf(text, "node %s/%s: services_stale error=%s\n", node.Cluster, node.Node, node.ServicesError)
	}
}

func formatTime(t time.Time) string {
	if t.IsZero() {
		return neverText
	}
	return t.UTC().Format(time.RFC3339)
}

func runHealth(opts options, stderr io.Writer) int {
	store, _, err := openReadOnlyStore(opts)
	if err != nil {
		return fail(stderr, err)
	}
	defer closeStore(store, stderr)
	heartbeat, err := store.LastHeartbeat(context.Background())
	if err != nil {
		return fail(stderr, err)
	}
	if err := checkHeartbeat(heartbeat, time.Now()); err != nil {
		return fail(stderr, err)
	}
	return exitOK
}

// checkHeartbeat returns the reason why the service counts as unhealthy, or nil. An age of exactly
// the limit is still healthy.
func checkHeartbeat(heartbeat, now time.Time) error {
	if heartbeat.IsZero() {
		return errors.New("no heartbeat recorded yet")
	}
	if age := now.Sub(heartbeat); age > maxHeartbeatAge {
		return fmt.Errorf("last heartbeat is %s old, the limit is %s", age, maxHeartbeatAge)
	}
	return nil
}
