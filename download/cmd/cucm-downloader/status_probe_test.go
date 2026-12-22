package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
	"github.com/drmxxxxx/cucm-downloader/download/internal/supervisor"
)

const loginPassword = "S3cret-pw-Zq81" // synthetic test value, allowlisted in .gitleaks.toml

func TestFormatReport_ClusterAndNodeLines_AreTheDocumentedOnes(t *testing.T) {
	// Catches: a status field that is not printed (insecure_skip_verify, topology_stale, the pause,
	// the SDL alarm, gaps, horizon, counters, the node error), a wrong duration or time format, and
	// lines for a fault that is not there. The second node has no fault, so it prints two lines
	// plus its error line, and the cluster prints its three detail lines.
	report := state.Report{
		GeneratedAt: t0, Heartbeat: t0.Add(-5 * time.Second),
		Disk:  state.DiskStatus{Level: "ok", FreeBytes: 1000, Since: t0.Add(-time.Hour), CheckedAt: t0},
		Sweep: state.SweepStatus{At: t0.Add(-30 * time.Second)},
		Clusters: []state.ClusterReport{{
			Cluster: "c1", Pending: 1, Failed: 2, Stored: 3, Lost: 4, Ingested: 5, Evicted: 6, StoredBytes: 700,
			OldestOpenAge: 90 * time.Second, OldestStoredAge: 2 * time.Minute,
			TopologyAt: t0.Add(-20 * time.Minute), TopologyError: "publisher down",
			PausedUntil: t0.Add(10 * time.Minute), PauseReason: "access rejected", InsecureSkipVerify: true,
		}, {Cluster: "c2", Stored: 1}},
		Nodes: []state.NodeReport{{
			Cluster: "c1", Node: "n1", Reachable: true, LastListingAt: t0.Add(-time.Minute), Queue: 7,
			OldestSDLQueueAge: 90 * time.Second, SDLAlarm: "warning", GapsSuspected: 1, GapsConfirmed: 2, SDLHorizon: 8 * time.Minute,
			Stored: state.Counter{Files: 3, Bytes: 350}, Failed: state.Counter{Files: 4}, Lost: state.Counter{Files: 5},
			Ingested: state.Counter{Files: 6}, Evicted: state.Counter{Files: 7}, Downloads: state.Counter{Files: 8},
		}, {Cluster: "c1", Node: "n2", SDLAlarm: "ok", Error: "refused"}},
	}
	want := "generated: 2026-11-06T12:00:00Z\n" +
		"heartbeat: 2026-11-06T11:59:55Z\n" +
		"disk: level=ok free_bytes=1000 since=2026-11-06T11:00:00Z checked=2026-11-06T12:00:00Z\n" +
		"sweep: at=2026-11-06T11:59:30Z ingested=0 evicted=0 failed=0 purged_rows=0 pruned_dirs=0\n" +
		"cluster c1: pending=1 failed=2 stored=3 lost=4 ingested=5 evicting=0 evicted=6 stored_bytes=700 oldest_open=1m30s oldest_stored=2m0s\n" +
		"cluster c1: TLS verification is OFF (insecure_skip_verify)\n" +
		"cluster c1: topology_stale since=2026-11-06T11:40:00Z error=publisher down\n" +
		"cluster c1: paused until=2026-11-06T12:10:00Z reason=access rejected\n" +
		"cluster c2: pending=0 failed=0 stored=1 lost=0 ingested=0 evicting=0 evicted=0 stored_bytes=0 oldest_open=0s oldest_stored=0s\n" +
		"node c1/n1: reachable=true last_listing=2026-11-06T11:59:00Z queue=7 oldest_sdl_queue=1m30s sdl_alarm=warning " +
		"sdl_gaps_suspected=1 sdl_gaps_confirmed=2 sdl_horizon=8m0s\n" +
		"node c1/n1: stored=3/350B failed_attempts=4 lost=5 ingested=6 evicted=7 downloads=8\n" +
		"node c1/n2: reachable=false last_listing=never queue=0 oldest_sdl_queue=0s sdl_alarm=ok " +
		"sdl_gaps_suspected=0 sdl_gaps_confirmed=0 sdl_horizon=0s\n" +
		"node c1/n2: stored=0/0B failed_attempts=0 lost=0 ingested=0 evicted=0 downloads=0\n" +
		"node c1/n2: error=refused\n"
	if got := formatReport(report); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestAnnotate_SDLAlarmAndInsecureCluster_ComeFromTheConfiguration(t *testing.T) {
	// Catches: an alarm computed against the wrong horizon (a measured horizon must beat
	// sdl_deadline, which is the fallback), thresholds that are off (50 % and 80 % of 10 minutes),
	// a node of an unknown cluster that raises an alarm, an insecure cluster that is not marked,
	// and an insecure cluster without file rows that disappears from the report.
	cfg := config.Config{Clusters: []config.Cluster{
		{Name: "c1", SDLDeadline: 10 * time.Minute},
		{Name: "c2", SDLDeadline: 10 * time.Minute, InsecureSkipVerify: true},
		{Name: "c3", SDLDeadline: 10 * time.Minute, InsecureSkipVerify: true},
	}}
	report := state.Report{
		Clusters: []state.ClusterReport{{Cluster: "c1"}, {Cluster: "c2"}},
		Nodes: []state.NodeReport{
			{Cluster: "c1", Node: "idle"},
			{Cluster: "c1", Node: "half", OldestSDLQueueAge: 5 * time.Minute},
			{Cluster: "c1", Node: "above-half", OldestSDLQueueAge: 5*time.Minute + time.Nanosecond},
			{Cluster: "c1", Node: "eighty", OldestSDLQueueAge: 8 * time.Minute},
			{Cluster: "c1", Node: "above-eighty", OldestSDLQueueAge: 8*time.Minute + time.Nanosecond},
			{Cluster: "c1", Node: "measured", OldestSDLQueueAge: 90 * time.Second, SDLHorizon: 2 * time.Minute},
			{Cluster: "unknown", Node: "x", OldestSDLQueueAge: time.Hour},
		},
	}
	annotate(&report, cfg)
	alarms := map[string]string{}
	for _, node := range report.Nodes {
		alarms[node.Node] = node.SDLAlarm
	}
	wantAlarms := map[string]string{
		"idle": "ok", "half": "ok", "above-half": "warning", "eighty": "warning", "above-eighty": "error",
		"measured": "warning", "x": "ok",
	}
	if fmt.Sprint(alarms) != fmt.Sprint(wantAlarms) {
		t.Fatalf("alarms = %v\nwant     %v", alarms, wantAlarms)
	}
	insecure := map[string]bool{}
	for _, cluster := range report.Clusters {
		insecure[cluster.Cluster] = cluster.InsecureSkipVerify
	}
	if fmt.Sprint(insecure) != fmt.Sprint(map[string]bool{"c1": false, "c2": true, "c3": true}) {
		t.Fatalf("insecure = %v, want c2 and c3 marked (c3 had no rows)", insecure)
	}
}

// writeStatusConfig writes a configuration with one disabled cluster that skips TLS verification
// and returns its path and state directory.
func writeStatusConfig(t *testing.T) (string, string) {
	t.Helper()
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	mustMkdir(t, stateDir)
	path := filepath.Join(dir, "config.yaml")
	mustWrite(t, path, "data_dir: "+filepath.Join(dir, "data")+"\nstate_dir: "+stateDir+`
clusters:
  - name: c1
    enabled: false
    publisher: cucm1.example.test
    insecure_skip_verify: true
    services:
      - name: SDL
        list_interval: 60s
        priority: 1
`)
	return path, stateDir
}

func seedNodes(t *testing.T, store *state.Store) {
	t.Helper()
	now := time.Now()
	var nodes []state.NodeInfo
	for _, name := range []string{"n1", "n2", "n3", "n4", "n5"} {
		nodes = append(nodes, state.NodeInfo{Name: name, Usage: "Subscriber"})
	}
	if err := store.ReplaceNodes(ctx, "c1", nodes, now); err != nil {
		t.Fatal(err)
	}
	waiting := map[string]time.Duration{"n1": 20 * time.Minute, "n2": 6 * time.Minute, "n3": time.Minute, "n5": 20 * time.Minute}
	for node, age := range waiting {
		key := state.FileKey{Cluster: "c1", Node: node, RemotePath: "/sdl", RemoteModified: "m", RemoteSize: 1}
		file := state.DiscoveredFile{Key: key, Service: "SDL", Name: "SDL001_1_1.txt.gz", Priority: 1}
		if _, err := store.Discover(ctx, []state.DiscoveredFile{file}, false, now.Add(-age)); err != nil {
			t.Fatal(err)
		}
	}
	// n5 has a measured horizon of 30 minutes, so 20 minutes of waiting is 66 %: a warning, while
	// the default deadline of 10 minutes would make it an error.
	if err := store.SaveSDL(ctx, "c1", "n5", state.SDLState{Gaps: []byte("{}"), Suspected: 3, Confirmed: 1, Horizon: 30 * time.Minute}); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordNodeStatus(ctx, "c1", "n4", false, fmt.Errorf("connection refused"), now); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordTopologyFailure(ctx, "c1", fmt.Errorf("publisher down")); err != nil {
		t.Fatal(err)
	}
	if err := store.SetClusterPause(ctx, "c1", now.Add(time.Hour), "access rejected"); err != nil {
		t.Fatal(err)
	}
}

func TestRun_Status_ShowsNodeAlarmTLSTopologyAndPauseInTextAndJSON(t *testing.T) {
	// Catches: a status that does not show the nodes, the SDL alarm computed from the stored horizon
	// or from sdl_deadline (n1 error, n2 warning, n3 ok, n4 ok, n5 warning through its horizon), the
	// insecure cluster, the stale topology and the pause, and a JSON output that lacks them. The
	// command uses the real clock, so each wait time is far from a threshold.
	configPath, stateDir := writeStatusConfig(t)
	store := openSeed(t, stateDir)
	seedNodes(t, store)

	code, stdout, stderr := execute("status", "--config", configPath)
	if code != exitOK || stderr != "" {
		t.Fatalf("status: code=%d stderr=%q", code, stderr)
	}
	for _, line := range []string{
		"cluster c1: TLS verification is OFF (insecure_skip_verify)",
		"cluster c1: paused until=",
		" reason=access rejected",
		"cluster c1: topology_stale since=",
		" error=publisher down",
		"node c1/n4: error=connection refused",
	} {
		if !strings.Contains(stdout, line) {
			t.Errorf("status lacks %q:\n%s", line, stdout)
		}
	}
	alarmOf := func(node string) string {
		for _, line := range strings.Split(stdout, "\n") {
			if strings.HasPrefix(line, "node c1/"+node+": reachable=") {
				return regexp.MustCompile(`sdl_alarm=(\w*)`).FindStringSubmatch(line)[1]
			}
		}
		return "<missing>"
	}
	for node, want := range map[string]string{"n1": "error", "n2": "warning", "n3": "ok", "n4": "ok", "n5": "warning"} {
		if got := alarmOf(node); got != want {
			t.Errorf("node %s sdl_alarm = %s, want %s\n%s", node, got, want, stdout)
		}
	}
	if !strings.Contains(stdout, "node c1/n5: reachable=false last_listing=never queue=1") ||
		!strings.Contains(stdout, "sdl_gaps_suspected=3 sdl_gaps_confirmed=1 sdl_horizon=30m0s") {
		t.Errorf("node n5 line is wrong:\n%s", stdout)
	}

	code, stdout, stderr = execute("status", "--json", "--config", configPath)
	if code != exitOK || stderr != "" {
		t.Fatalf("status --json: code=%d stderr=%q", code, stderr)
	}
	var decoded struct {
		Clusters []struct {
			Name               string `json:"name"`
			InsecureSkipVerify bool   `json:"insecure_skip_verify"`
			TopologyError      string `json:"topology_error"`
			PauseReason        string `json:"pause_reason"`
		}
		Nodes []struct {
			Name              string  `json:"name"`
			Reachable         bool    `json:"reachable"`
			Error             string  `json:"error"`
			QueueLength       int64   `json:"queue_length"`
			SDLAlarm          string  `json:"sdl_alarm"`
			SDLGapsSuspected  int     `json:"sdl_gaps_suspected"`
			SDLGapsConfirmed  int     `json:"sdl_gaps_confirmed"`
			SDLHorizonSeconds float64 `json:"sdl_horizon_seconds"`
		}
	}
	if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
		t.Fatalf("the JSON does not parse: %v\n%s", err, stdout)
	}
	if len(decoded.Clusters) != 1 || !decoded.Clusters[0].InsecureSkipVerify || decoded.Clusters[0].TopologyError != "publisher down" ||
		decoded.Clusters[0].PauseReason != "access rejected" {
		t.Fatalf("clusters = %+v", decoded.Clusters)
	}
	alarms := map[string]string{}
	for _, node := range decoded.Nodes {
		alarms[node.Name] = node.SDLAlarm
		// 30 minutes are exactly 1800 seconds, so the float compares exactly.
		if node.Name == "n5" && (node.SDLGapsSuspected != 3 || node.SDLGapsConfirmed != 1 || node.SDLHorizonSeconds != 1800) {
			t.Errorf("n5 = %+v", node)
		}
		if node.Name == "n4" && (node.Reachable || node.Error != "connection refused") {
			t.Errorf("n4 = %+v", node)
		}
	}
	if fmt.Sprint(alarms) != fmt.Sprint(map[string]string{"n1": "error", "n2": "warning", "n3": "ok", "n4": "ok", "n5": "warning"}) {
		t.Fatalf("JSON alarms = %v", alarms)
	}
}

func TestRun_Status_ClusterWithoutRowsButInsecure_IsStillListed(t *testing.T) {
	// Catches: a test cluster without TLS verification that does not show in status because
	// the database knows nothing about it yet.
	configPath, stateDir := writeStatusConfig(t)
	openSeed(t, stateDir)
	code, stdout, _ := execute("status", "--config", configPath)
	if code != exitOK || !strings.Contains(stdout, "cluster c1: TLS verification is OFF (insecure_skip_verify)") {
		t.Fatalf("code=%d\n%s", code, stdout)
	}
}

// fakeClock advances by one step at every reading, so that a call that reads it twice measures
// exactly one step.
type fakeClock struct{ readings int }

const clockStep = 7 * time.Millisecond

func (c *fakeClock) now() time.Time {
	c.readings++
	return t0.Add(time.Duration(c.readings) * clockStep)
}

// fastLimits is the default limits with an AST interval of 1 ms: the default of one second only
// slows the tests down. The production default is asserted in internal/cucm/client_test.go.
func fastLimits() cucm.Limits {
	limits := cucm.DefaultLimits()
	limits.ASTInterval = time.Millisecond
	return limits
}

func probeFake(t *testing.T, mutate func(*cucmfake.Scenario)) (*cucmfake.Server, config.Cluster, *cucm.Client) {
	t.Helper()
	small, large := gzipText(t, "x"), gzipText(t, strings.Repeat("a long line of text\n", 50))
	scenario := cucmfake.Scenario{
		Username: "axl-user", Password: loginPassword,
		Nodes:       []cucmfake.Node{{Name: "127.0.0.1", Usage: "Publisher"}, {Name: "cucm2", Usage: "Subscriber"}},
		ServiceLogs: []string{"Cisco CallManager"},
		Files: []cucmfake.File{
			{Service: "Cisco CallManager", Name: "notes.txt", AbsolutePath: "/p/notes.txt", ModifiedDate: "d", Content: []byte("t")},
			{Service: "Cisco CallManager", Name: "big.gz", AbsolutePath: "/p/big.gz", ModifiedDate: "d", Content: large},
			{Service: "Cisco CallManager", Name: "small.gz", AbsolutePath: "/p/small.gz", ModifiedDate: "d", Content: small},
		},
	}
	if mutate != nil {
		mutate(&scenario)
	}
	server := cucmfake.New(t, scenario)
	options := server.Options()
	options.Insecure = true
	options.CAPEM = nil
	cluster := cucmfake.LoadCluster(t, options)
	cluster.Services = []config.Service{{Name: "Cisco CallManager", ListInterval: time.Minute, Priority: 1}}
	limits := fastLimits()
	client, err := cucm.NewClient(cluster, cluster.Credentials, limits)
	if err != nil {
		t.Fatal(err)
	}
	// The client skips verification to reach the fake, but the report is tested without the warning.
	cluster.InsecureSkipVerify = false
	return server, cluster, client
}

func gzipText(t *testing.T, text string) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	if _, err := writer.Write([]byte(text)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

func TestProbe_AgainstTheFake_CallsEachApiOnceAndReportsEveryCall(t *testing.T) {
	// Catches: a call that is skipped or made twice, a download of a file other than the smallest
	// closed one (the cheapest), a missing line, a wrong count, and a clock that is not the
	// passed one. Every call takes one clock step of 7 ms. Worked by hand: 2 nodes, 3 files of
	// which 2 end in .gz, and the smaller one is small.gz.
	server, cluster, client := probeFake(t, nil)
	var out bytes.Buffer
	err := probe(ctx, &out, cluster, client, (&fakeClock{}).now)
	small := gzipText(t, "x")
	want := "GetClusterInfoList: ok in 7ms, 2 nodes: 127.0.0.1(Publisher) cucm2(Subscriber)\n" +
		"getServiceInfoRequest: ok in 7ms, 0 hosts, 0 unmatched\n" +
		"listNodeServiceLogs: ok in 7ms, 2 nodes, 0 unmatched, configured service \"Cisco CallManager\" offered on 127.0.0.1: true\n" +
		"selectLogFiles: ok in 7ms, node 127.0.0.1, service \"Cisco CallManager\", 3 files, 1 closed candidate\n" +
		fmt.Sprintf("GetOneFile: ok in 7ms, \"small.gz\", %d bytes\n", len(small))
	if err != nil || out.String() != want {
		t.Fatalf("err = %v\ngot:\n%swant:\n%s", err, out.String(), want)
	}
	for _, op := range []string{"GetClusterInfoList", "getServiceInfoRequest", "listNodeServiceLogs", "selectLogFiles", "GetOneFile"} {
		if got := server.Requests(op); got != 1 {
			t.Errorf("%d %s requests, want 1", got, op)
		}
	}
}

func TestProbe_InsecureCluster_PrintsAWarningFirst(t *testing.T) {
	// Catches: a probe against a cluster without TLS verification that does not say so.
	_, cluster, client := probeFake(t, nil)
	cluster.InsecureSkipVerify = true
	var out bytes.Buffer
	_ = probe(ctx, &out, cluster, client, (&fakeClock{}).now)
	if first, _, _ := strings.Cut(out.String(), "\n"); first != "warning: TLS verification is OFF for this cluster" {
		t.Fatalf("first line = %q", first)
	}
}

func TestProbe_WrongPassword_StopsAfterTheFirstCallAndNeverPrintsTheLogin(t *testing.T) {
	// Catches: a probe that goes on after a rejected login (more bad logins on a real system), a
	// result that is nil although a call failed, and a password in the output.
	server, cluster, _ := probeFake(t, nil)
	options := server.Options()
	options.Insecure = true
	options.CAPEM = nil
	options.Password = "wrong-password-Qq77"
	bad := cucmfake.LoadCluster(t, options)
	limits := fastLimits()
	client, err := cucm.NewClient(bad, bad.Credentials, limits)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	err = probe(ctx, &out, cluster, client, (&fakeClock{}).now)
	want := "GetClusterInfoList: FAILED after 7ms: cucm: access rejected: GetClusterInfoList: status 401, user name or password rejected\n"
	if err != errProbeFailed || out.String() != want {
		t.Fatalf("err = %v\ngot:\n%swant:\n%s", err, out.String(), want)
	}
	if got := server.Requests("GetClusterInfoList") + server.Requests("selectLogFiles") + server.Requests("GetOneFile"); got != 1 {
		t.Fatalf("%d requests reached the server, want 1", got)
	}
	if strings.Contains(out.String(), "wrong-password") || strings.Contains(out.String(), loginPassword) {
		t.Fatal("the output holds a password")
	}
}

func TestProbe_OneCallFails_LaterCallsStillRunAndTheResultIsAFailure(t *testing.T) {
	// Catches: a failure that hides the other calls (the operator wants the whole picture), and a
	// failure that does not turn into errProbeFailed.
	server, cluster, client := probeFake(t, nil)
	server.FailNext("listNodeServiceLogs", cucmfake.Failure{})
	var out bytes.Buffer
	err := probe(ctx, &out, cluster, client, (&fakeClock{}).now)
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if err != errProbeFailed || len(lines) != 5 {
		t.Fatalf("err = %v, %d lines:\n%s", err, len(lines), out.String())
	}
	if lines[2] != "listNodeServiceLogs: FAILED after 7ms: cucm: unavailable: listNodeServiceLogs: status 500" {
		t.Errorf("line 3 = %q", lines[2])
	}
	if !strings.HasPrefix(lines[3], "selectLogFiles: ok") || !strings.HasPrefix(lines[4], "GetOneFile: ok") {
		t.Errorf("the later calls did not run: %q, %q", lines[3], lines[4])
	}
}

func TestProbe_DownloadFails_IsReportedAsFailed(t *testing.T) {
	// Catches: a failed download that counts as success.
	server, cluster, client := probeFake(t, nil)
	server.FailNext("GetOneFile", cucmfake.Failure{SOAPFault: "disk error"})
	var out bytes.Buffer
	err := probe(ctx, &out, cluster, client, (&fakeClock{}).now)
	if err != errProbeFailed || !strings.Contains(out.String(), "GetOneFile: FAILED after 7ms: cucm: unexpected response: GetOneFile: fault: disk error\n") {
		t.Fatalf("err = %v\n%s", err, out.String())
	}
}

func TestProbe_NoClosedFile_SkipsTheDownload(t *testing.T) {
	// Catches: a probe that downloads a file that may still grow (only a closed .gz is complete).
	server, cluster, client := probeFake(t, func(s *cucmfake.Scenario) { s.Files = s.Files[:1] })
	var out bytes.Buffer
	err := probe(ctx, &out, cluster, client, (&fakeClock{}).now)
	if err != nil || strings.Contains(out.String(), "GetOneFile") || server.Requests("GetOneFile") != 0 {
		t.Fatalf("err = %v, GetOneFile requests %d\n%s", err, server.Requests("GetOneFile"), out.String())
	}
	if !strings.Contains(out.String(), "1 files, 0 closed candidate\n") {
		t.Fatalf("output:\n%s", out.String())
	}
}

func TestProbe_NoServiceConfigured_StopsAfterTheAstCalls(t *testing.T) {
	// Catches: an index out of range (a panic) for a cluster without services.
	_, cluster, client := probeFake(t, nil)
	cluster.Services = nil
	var out bytes.Buffer
	err := probe(ctx, &out, cluster, client, (&fakeClock{}).now)
	if err != nil || strings.Count(out.String(), "\n") != 2 {
		t.Fatalf("err = %v\n%s", err, out.String())
	}
}

// writeProbeConfig writes a configuration for the given clusters, all pointing at the fake server
// with the login of the fake, and returns the directory and the path of the file.
type probeEntry struct {
	name    string
	enabled bool
}

func writeProbeConfig(t *testing.T, server *cucmfake.Server, clusters ...probeEntry) (dir, path string) {
	t.Helper()
	dir = t.TempDir()
	mustWrite(t, filepath.Join(dir, "user"), "axl-user\n")
	mustWrite(t, filepath.Join(dir, "password"), loginPassword+"\n")
	mustWrite(t, filepath.Join(dir, "ca.pem"), string(server.CACertPEM()))
	var yaml strings.Builder
	fmt.Fprintf(&yaml, "data_dir: %s\nstate_dir: %s\nclusters:\n", filepath.Join(dir, "data"), filepath.Join(dir, "state"))
	for _, c := range clusters {
		fmt.Fprintf(&yaml, "  - name: %s\n    enabled: %t\n    publisher: 127.0.0.1\n    soap_port: %d\n", c.name, c.enabled, server.Port())
		fmt.Fprintf(&yaml, "    ca_file: %s\n    username_file: %s\n    password_file: %s\n", filepath.Join(dir, "ca.pem"), filepath.Join(dir, "user"), filepath.Join(dir, "password"))
		yaml.WriteString("    services:\n      - name: Cisco CallManager\n        list_interval: 60s\n        priority: 1\n")
	}
	path = filepath.Join(dir, "config.yaml")
	mustWrite(t, path, yaml.String())
	return dir, path
}

func listDir(t *testing.T, dir string) string {
	t.Helper()
	var entries []string
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		relative, _ := filepath.Rel(dir, path)
		entries = append(entries, fmt.Sprintf("%s %d %s", relative, info.Size(), info.ModTime().UTC().Format(time.RFC3339Nano)))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return strings.Join(entries, "\n")
}

var elapsed = regexp.MustCompile(`(ok in|FAILED after) [0-9.]+(µs|ms|s|m)`)

func TestRun_Probe_AgainstTheFakeWritesNothingAndExitsZero(t *testing.T) {
	// Catches: a probe that stores anything (a database, a downloaded file, a marker): the data
	// and state folders must not even be created, and nothing may change in the folder of the
	// configuration. Also the whole path: config loading, the TLS bundle, the login files.
	server, _, _ := probeFake(t, func(s *cucmfake.Scenario) {
		s.Nodes = []cucmfake.Node{{Name: "127.0.0.1", Usage: "Publisher"}}
	})
	dir, path := writeProbeConfig(t, server, probeEntry{"c1", true})
	before := listDir(t, dir)
	code, stdout, stderr := execute("probe", "--config", path)
	if code != exitOK || stderr != "" {
		t.Fatalf("code=%d stderr=%q stdout=%q", code, stderr, stdout)
	}
	got := elapsed.ReplaceAllString(stdout, "$1 X")
	for _, want := range []string{"GetClusterInfoList: ok in X, 1 nodes: 127.0.0.1(Publisher)\n", "selectLogFiles: ok in X, node 127.0.0.1", "GetOneFile: ok in X, \"small.gz\""} {
		if !strings.Contains(got, want) {
			t.Errorf("output lacks %q:\n%s", want, got)
		}
	}
	if after := listDir(t, dir); after != before {
		t.Fatalf("the probe changed the folder\nbefore:\n%s\nafter:\n%s", before, after)
	}
	if strings.Contains(stdout+stderr, loginPassword) {
		t.Fatal("the password is in the output")
	}
}

func TestRun_Probe_FailedCallExitsOneAndNeverPrintsTheLogin(t *testing.T) {
	// Catches: a probe that exits 0 although a call failed, and a login in an error message.
	server, _, _ := probeFake(t, nil)
	dir, path := writeProbeConfig(t, server, probeEntry{"c1", true})
	mustWrite(t, filepath.Join(dir, "password"), "wrong-password-Qq77\n")
	code, stdout, stderr := execute("probe", "--config", path)
	if code != exitFailure || !strings.Contains(stdout, "GetClusterInfoList: FAILED") || !strings.Contains(stderr, "probe: at least one call failed") {
		t.Fatalf("code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	if strings.Contains(stdout+stderr, "wrong-password") || strings.Contains(stdout+stderr, loginPassword) {
		t.Fatal("a password is in the output")
	}
}

func TestRun_Probe_PicksTheClusterByNameOrTheOnlyEnabledOne(t *testing.T) {
	// Catches: a probe that picks a disabled cluster (it has no credentials), that picks one of
	// several without being told, or that ignores --cluster.
	server, _, _ := probeFake(t, nil)
	cases := []struct {
		name     string
		clusters []probeEntry
		args     []string
		code     int
		message  string
	}{
		{"only-enabled-cluster", []probeEntry{{"off", false}, {"on", true}}, nil, exitOK, ""},
		{"named-cluster", []probeEntry{{"a", true}, {"b", true}}, []string{"--cluster", "b"}, exitOK, ""},
		{"several-enabled", []probeEntry{{"a", true}, {"b", true}}, nil, exitFailure, "probe: several clusters are enabled, name one with --cluster"},
		{"none-enabled", []probeEntry{{"off", false}}, nil, exitFailure, "probe: no cluster is enabled"},
		{"named-but-disabled", []probeEntry{{"off", false}, {"on", true}}, []string{"--cluster", "off"}, exitFailure, `probe: no enabled cluster named "off"`},
		{"named-unknown", []probeEntry{{"on", true}}, []string{"--cluster", "zzz"}, exitFailure, `probe: no enabled cluster named "zzz"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, path := writeProbeConfig(t, server, c.clusters...)
			args := append([]string{"probe", "--config", path}, c.args...)
			code, _, stderr := execute(args...)
			if code != c.code || (c.message != "" && strings.TrimSpace(stderr) != c.message) {
				t.Fatalf("code=%d stderr=%q, want code %d and %q", code, stderr, c.code, c.message)
			}
		})
	}
}

func TestRun_ClusterFlag_BelongsToProbeOnly(t *testing.T) {
	// Catches: --cluster accepted by status, health or run, where it would silently do nothing.
	for _, command := range []string{"status", "health", "run"} {
		if code, _, stderr := execute(command, "--cluster", "x"); code != exitUsage || !strings.Contains(stderr, "usage:") {
			t.Fatalf("%s --cluster: code=%d stderr=%q", command, code, stderr)
		}
	}
}

func TestProbe_ServiceListLine_SaysWhetherTheFirstNodeOffersTheConfiguredService(t *testing.T) {
	// Catches: an "offered" flag that is true whenever any node offers anything (the Subscriber
	// shape lists nothing, another service name is not the configured one), a flag read from the
	// wrong node, and a node count that counts services. The asked node is the first of the node
	// list, 127.0.0.1.
	cases := []struct {
		name   string
		mutate func(*cucmfake.Scenario)
		want   string
	}{
		{"subscriber-shape-lists-nothing", func(s *cucmfake.Scenario) { s.EmptyServiceLists = true },
			"listNodeServiceLogs: ok in 7ms, 2 nodes, 0 unmatched, configured service \"Cisco CallManager\" offered on 127.0.0.1: false\n"},
		{"another-service", func(s *cucmfake.Scenario) { s.ServiceLogs = []string{"Cisco Tomcat", "Cisco Audit Logs"} },
			"listNodeServiceLogs: ok in 7ms, 2 nodes, 0 unmatched, configured service \"Cisco CallManager\" offered on 127.0.0.1: false\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			server, cluster, client := probeFake(t, c.mutate)
			var out bytes.Buffer
			err := probe(ctx, &out, cluster, client, (&fakeClock{}).now)
			lines := strings.SplitAfter(out.String(), "\n")
			if err != nil || len(lines) < 4 || lines[2] != c.want {
				t.Fatalf("err = %v, line 3 of the output:\n%s\nwant:\n%s", err, out.String(), c.want)
			}
			if got := server.Requests("listNodeServiceLogs"); got != 1 {
				t.Fatalf("%d listNodeServiceLogs requests, want 1 (the Publisher, once)", got)
			}
		})
	}
}

// viaRecorder remembers who each ListServiceLogs call asked.
type viaRecorder struct {
	supervisor.Remote
	via   []string
	nodes [][]cucm.Node
}

func (v *viaRecorder) ListServiceLogs(ctx context.Context, via string, nodes []cucm.Node) (cucm.ServiceLogs, error) {
	v.via = append(v.via, via)
	v.nodes = append(v.nodes, nodes)
	return v.Remote.ListServiceLogs(ctx, via, nodes)
}

func TestProbe_ServiceList_AsksThePublisherOnceWithTheWholeNodeList(t *testing.T) {
	// Catches: a probe that asks the first node instead of the Publisher (the service does not do
	// that, and a Subscriber answers empty), and one that hands over fewer nodes than AST listed.
	_, cluster, client := probeFake(t, nil)
	recorder := &viaRecorder{Remote: client}
	var out bytes.Buffer
	if err := probe(ctx, &out, cluster, recorder, (&fakeClock{}).now); err != nil {
		t.Fatal(err)
	}
	if len(recorder.via) != 1 || recorder.via[0] != "" {
		t.Fatalf("asked %q, want exactly [\"\"] (the Publisher)", recorder.via)
	}
	want := []cucm.Node{{Name: "127.0.0.1", Usage: "Publisher"}, {Name: "cucm2", Usage: "Subscriber"}}
	if !reflect.DeepEqual(recorder.nodes[0], want) {
		t.Fatalf("nodes handed over = %+v, want %+v", recorder.nodes[0], want)
	}
}
