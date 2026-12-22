package supervisor_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
	"github.com/drmxxxxx/cucm-downloader/download/internal/supervisor"
)

func keysOf(m map[string]any) []string { return slices.Sorted(maps.Keys(m)) }

func metricsLines(t *testing.T, r *svRig) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range decodeLines(t, r.jsonOut) {
		if line["msg"] == "metrics" {
			out = append(out, line)
		}
	}
	return out
}

func asMap(t *testing.T, value any) map[string]any {
	t.Helper()
	m, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("%v is not an object", value)
	}
	return m
}

// seedMetricsState fills the store with a known state for cluster c1: nodes n1 (reachable) and n2
// (not), and for n1 the files, counters, listing, SDL state and download counters named below.
func seedMetricsState(t *testing.T, r *svRig) {
	t.Helper()
	now := time.Now()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(r.store.ReplaceNodes(ctx, clusterA, []state.NodeInfo{{Name: "n1", Usage: "Publisher"}, {Name: "n2", Usage: "Subscriber"}}, now))
	key := func(path string) state.FileKey {
		return state.FileKey{Cluster: clusterA, Node: "n1", RemotePath: path, RemoteModified: "m", RemoteSize: 1}
	}
	discover := func(path, name string, at time.Time) {
		file := state.DiscoveredFile{Key: key(path), Service: "S", Name: name, Priority: 1}
		_, err := r.store.Discover(ctx, []state.DiscoveredFile{file}, false, at)
		check(err)
	}
	store := func(path, name string, size int64) {
		discover(path, name, now)
		check(r.store.MarkStored(ctx, key(path), state.StoredInfo{RelPath: "logs" + path, SHA256: "x", Size: size}, now))
	}
	store("/a", "a.gz", 100)
	store("/b", "b.gz", 200)
	store("/c", "c.gz", 50)
	discover("/l", "l.gz", now)
	check(r.store.MarkLost(ctx, key("/l"), "file_gone", now))
	discover("/p", "SDL001_1_1.txt.gz", now.Add(-90*time.Second))
	_, err := r.store.MarkFailed(ctx, key("/p"), errors.New("odd"), now)
	check(err)
	stored, err := r.store.StoredPage(ctx, 0, 10)
	check(err)
	for _, file := range stored {
		if file.Key.RemotePath == "/a" {
			check(r.store.MarkIngested(ctx, file.ID, now))
		}
	}
	// One version without content: ingested at once and counted as empty, with 0 bytes.
	discover("/e", "e.gz", now)
	check(r.store.MarkEmpty(ctx, key("/e"), now))
	check(r.store.RecordDownload(ctx, clusterA, "n1", 100, time.Second))
	check(r.store.RecordDownload(ctx, clusterA, "n1", 200, 3*time.Second))
	listed := time.Date(2026, 11, 6, 11, 59, 0, 0, time.UTC)
	check(r.store.RecordListing(ctx, clusterA, "n1", "S", state.Listing{WindowEnd: listed, ListedAt: listed}))
	check(r.store.SaveSDL(ctx, clusterA, "n1", state.SDLState{Gaps: []byte("{}"), Suspected: 2, Confirmed: 1}))
	check(r.store.RecordNodeStatus(ctx, clusterA, "n1", true, nil, now))
	check(r.store.RecordNodeStatus(ctx, clusterA, "n2", false, errors.New("refused"), now))
	check(r.store.RecordDisk(ctx, state.DiskStatus{Level: "warn", FreeBytes: 12345, Since: now, CheckedAt: now}))
	check(r.store.RecordTopologyFailure(ctx, clusterA, errors.New("publisher down")))
	check(r.store.SetClusterPause(ctx, clusterA, now.Add(time.Hour), "access rejected"))
}

func TestMetrics_Event_IsOneJSONLinePerMinuteWithTheFieldsOfSection9(t *testing.T) {
	// Catches: no event, more than one line per minute (one per node would be 7,200 lines a day
	// more than planned), a line that is not JSON or lacks event=metrics, a field of section 9
	// that is missing or wrong (buffer files and bytes, free disk, disk level, paused, volume
	// verified; nodes known and reachable, enabled services; per node files and bytes stored,
	// failed, lost, ingested, evicted, last listing, queue length, SDL age, SDL gaps, active
	// downloads, mean download time), insecure_skip_verify that is not visible, and any
	// secret in the line. Worked by hand from the seeds: one empty version (no file) is ingested and
	// empty, with 0 bytes, so ingested = 2 files (A and the empty one) and 100 bytes, empty = 1 file
	// and 0 bytes. Stored files A 100 (later ingested), B 200,
	// C 50 give 3 files and 350 bytes stored. B and C stay in the buffer: 2 files, 250 bytes. Two
	// downloads of 1 s and 3 s average 2000 ms. The SDL file waited 90 s at seeding, so 150 s at
	// t=60.
	inBubble(t, func(t *testing.T, r *svRig) {
		r.jsonOut = &bytes.Buffer{}
		withLogin := cucmfake.LoadCluster(t, cucmfake.ClusterOptions{Port: 8443, Insecure: true})
		remote := r.addCluster(clusterA, func(c *config.Cluster) {
			c.InsecureSkipVerify = true
			c.Credentials = withLogin.Credentials
			c.Services = append(c.Services, config.Service{Name: "Cisco Tomcat", ListInterval: 5 * time.Minute, Priority: 3})
		}, "n1", "n2")
		remote.listNodesHold = make(chan struct{}) // the cluster runner waits, so the seeded state stays as it is
		seedMetricsState(t, r)
		r.guard.setPaused(true)
		run := r.run(nil)
		settle(330 * time.Second)
		lines := metricsLines(t, r)
		if len(lines) != 6 {
			t.Fatalf("%d metrics lines in 330 s, want 6 (at 0, 60, ..., 300 s)", len(lines))
		}
		for index, line := range lines {
			at, err := time.Parse(time.RFC3339Nano, fmt.Sprint(line["time"]))
			if err != nil || !at.Equal(epoch.Add(time.Duration(index)*time.Minute)) || line["event"] != "metrics" || line["level"] != "INFO" {
				t.Fatalf("line %d: time %v event %v level %v (%v)", index, line["time"], line["event"], line["level"], err)
			}
		}
		line := lines[1]
		instance := asMap(t, line["instance"])
		wantInstance := map[string]any{"buffer_files": 2.0, "buffer_bytes": 250.0, "free_bytes": 12345.0,
			"disk_level": "warn", "paused": true, "volume_verified": true, "live_bytes": 0.0}
		if fmt.Sprint(instance) != fmt.Sprint(wantInstance) {
			t.Fatalf("instance = %v\nwant     %v", instance, wantInstance)
		}
		clusters := line["clusters"].([]any)
		if len(clusters) != 1 {
			t.Fatalf("%d clusters", len(clusters))
		}
		cluster := asMap(t, clusters[0])
		nodes := cluster["nodes"].([]any)
		delete(cluster, "nodes")
		wantCluster := map[string]any{"name": "c1", "nodes_known": 2.0, "nodes_reachable": 1.0, "enabled_services": 2.0,
			"insecure_skip_verify": true, "topology_stale": true, "paused": true}
		if fmt.Sprint(cluster) != fmt.Sprint(wantCluster) {
			t.Fatalf("cluster = %v\nwant      %v", cluster, wantCluster)
		}
		if len(nodes) != 2 {
			t.Fatalf("%d nodes", len(nodes))
		}
		n1, n2 := asMap(t, nodes[0]), asMap(t, nodes[1])
		wantN1 := map[string]any{
			"name": "n1", "reachable": true,
			"stored": map[string]any{"files": 3.0, "bytes": 350.0}, "failed": 1.0,
			"lost": map[string]any{"files": 1.0, "bytes": 0.0}, "ingested": map[string]any{"files": 2.0, "bytes": 100.0},
			"empty":   map[string]any{"files": 1.0, "bytes": 0.0},
			"evicted": map[string]any{"files": 0.0, "bytes": 0.0}, "last_listing_at": "2026-11-06T11:59:00Z",
			"queue_length": 1.0, "oldest_sdl_queue_age_seconds": 150.0, "sdl_gaps_suspected": 2.0, "sdl_gaps_confirmed": 1.0,
			"active_downloads": 0.0, "mean_download_millis": 2000.0,
			"live": map[string]any{"files": 0.0, "generations": 0.0, "bytes": 0.0, "fetches": 0.0, "fetched_bytes": 0.0,
				"appended_bytes": 0.0, "generations_started": 0.0, "mismatches": 0.0, "removed": 0.0, "vanished": 0.0, "orphans": 0.0, "unterminated": 0.0, "incomplete": 0.0},
		}
		if fmt.Sprint(n1) != fmt.Sprint(wantN1) {
			t.Fatalf("node n1 = %v\nwant      %v", n1, wantN1)
		}
		if n2["name"] != "n2" || n2["reachable"] != false || n2["queue_length"] != 0.0 || n2["mean_download_millis"] != 0.0 {
			t.Fatalf("node n2 = %v", n2)
		}
		if _, present := n2["last_listing_at"]; present {
			t.Fatalf("a node that was never listed carries a listing time: %v", n2["last_listing_at"])
		}
		raw := r.jsonOut.String()
		if strings.Contains(raw, "merged") {
			t.Fatalf("the metrics output still names \"merged\": %s", raw)
		}
		for _, secret := range []string{"axl-user", "S3cret-pw-Zq81", "password", "username"} {
			if strings.Contains(raw, secret) {
				t.Fatalf("the output contains %q", secret)
			}
		}
		run.stop(t)
	})
}

func TestMetrics_ActiveDownloads_ShowARunningTransfer(t *testing.T) {
	// Catches: an active downloads field that stays 0, or that is not tied to the node.
	inBubble(t, func(t *testing.T, r *svRig) {
		r.jsonOut = &bytes.Buffer{}
		remote := r.addCluster(clusterA, nil, "n1", "n2")
		slow := remote.addFile("slow.gz", "content\n")
		slow.blocked = make(chan struct{})
		run := r.run(nil)
		settle(65 * time.Second)
		lines := metricsLines(t, r)
		if len(lines) < 2 {
			t.Fatalf("%d metrics lines", len(lines))
		}
		cluster := asMap(t, lines[1]["clusters"].([]any)[0])
		for _, entry := range cluster["nodes"].([]any) {
			node := asMap(t, entry)
			if node["active_downloads"] != 1.0 {
				t.Fatalf("node %v has %v active downloads, want 1", node["name"], node["active_downloads"])
			}
		}
		run.stop(t)
	})
}

func TestMetrics_VolumeNotVerified_IsShownInTheEvent(t *testing.T) {
	// Catches: a volume_verified field that is always true. The sweep is held, so the first line
	// says false and a later one, after the check, says true.
	inBubble(t, func(t *testing.T, r *svRig) {
		r.jsonOut = &bytes.Buffer{}
		r.addCluster(clusterA, nil, "n1")
		sweeper := &blockingSweeper{release: make(chan struct{})}
		r.sweeper = sweeper
		run := r.run(nil)
		settle(65 * time.Second)
		before := asMap(t, metricsLines(t, r)[1]["instance"])
		close(sweeper.release)
		settle(60 * time.Second)
		lines := metricsLines(t, r)
		after := asMap(t, lines[len(lines)-1]["instance"])
		if before["volume_verified"] != false || after["volume_verified"] != true {
			t.Fatalf("volume_verified before %v and after %v the check, want false and true", before["volume_verified"], after["volume_verified"])
		}
		run.stop(t)
	})
}

func TestMetrics_JSONKeysOfTheEvent_AreTheDocumentedOnes(t *testing.T) {
	// Catches: a renamed or dropped key, which would silently break Kibana dashboards that read
	// the event, and a secret-bearing key.
	inBubble(t, func(t *testing.T, r *svRig) {
		r.jsonOut = &bytes.Buffer{}
		remote := r.addCluster(clusterA, nil, "n1")
		remote.listNodesHold = make(chan struct{})
		seedMetricsState(t, r)
		run := r.run(nil)
		settle(time.Second)
		line := metricsLines(t, r)[0]
		cluster := asMap(t, line["clusters"].([]any)[0])
		node := asMap(t, cluster["nodes"].([]any)[0])
		got := [][]string{keysOf(line), keysOf(asMap(t, line["instance"])), keysOf(cluster), keysOf(node)}
		want := [][]string{
			{"clusters", "event", "instance", "level", "msg", "time"},
			{"buffer_bytes", "buffer_files", "disk_level", "free_bytes", "live_bytes", "paused", "volume_verified"},
			{"enabled_services", "insecure_skip_verify", "name", "nodes", "nodes_known", "nodes_reachable", "paused", "topology_stale"},
			{"active_downloads", "empty", "evicted", "failed", "ingested", "last_listing_at", "live", "lost", "mean_download_millis", "name",
				"oldest_sdl_queue_age_seconds", "queue_length", "reachable", "sdl_gaps_confirmed", "sdl_gaps_suspected", "stored"},
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("keys =\n%v\nwant\n%v", got, want)
		}
		run.stop(t)
	})
}

// failingReport is a store whose Report fails or crashes.
type failingReport struct {
	supervisor.SyncStore
	crash bool
}

func (f failingReport) Report(context.Context, time.Time) (state.Report, error) {
	if f.crash {
		panic("report exploded")
	}
	return state.Report{}, errors.New("boom")
}

func TestMetrics_ReportFailsOrCrashes_IsLoggedAndTheServiceGoesOn(t *testing.T) {
	// Catches: a failing or panicking metrics read that ends the process or stops the heartbeat
	// and the downloads, and a failure that nobody can see in the log.
	for _, c := range []struct {
		name  string
		crash bool
		text  string
	}{{"error", false, "supervisor: metrics: boom"}, {"panic", true, "panic: report exploded"}} {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *svRig) {
				remote := r.addCluster(clusterA, nil, "n1")
				remote.addFile("f.gz", "content\n")
				run := r.run(func(d *supervisor.Deps) { d.Sync.Store = failingReport{SyncStore: d.Sync.Store, crash: c.crash} })
				settle(125 * time.Second)
				failures := r.logs.Find("metrics failed")
				if len(failures) != 3 || failures[0].Level.String() != "ERROR" || fmt.Sprint(failures[0].Attrs["error"]) != c.text {
					t.Fatalf("failures = %+v", failures)
				}
				stacks := r.logs.Find("panic recovered")
				if c.crash != (len(stacks) == 3) || (!c.crash && len(stacks) != 0) {
					t.Fatalf("panic logs = %d for crash=%v, want 3 for a panic and none for an error", len(stacks), c.crash)
				}
				if c.crash && !strings.Contains(fmt.Sprint(stacks[0].Attrs["stack"]), "goroutine") {
					t.Fatalf("stack = %v, want a goroutine stack", stacks[0].Attrs["stack"])
				}
				if got := r.clusterReport(clusterA).Stored; got != 1 {
					t.Fatalf("%d files stored, the downloads must go on", got)
				}
				beat, err := r.store.LastHeartbeat(ctx)
				if err != nil || !beat.Equal(epoch.Add(120*time.Second)) {
					t.Fatalf("last heartbeat %v, %v; want 120 s", beat, err)
				}
				run.stop(t)
			})
		})
	}
}
