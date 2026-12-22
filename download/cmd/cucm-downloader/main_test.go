package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

var (
	ctx = context.Background()
	t0  = time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)
)

// writeConfig writes a valid configuration whose state directory is a fresh temporary folder, and
// returns the path of the file and of the state directory.
func writeConfig(t *testing.T) (configPath, stateDir string) {
	t.Helper()
	dir := t.TempDir()
	stateDir = filepath.Join(dir, "state")
	mustMkdir(t, stateDir)
	content := "data_dir: " + filepath.Join(dir, "data") + "\nstate_dir: " + stateDir + `
clusters:
  - name: cucm1
    publisher: cucm1.example.test
    services:
      - name: SDL
        list_interval: 60s
        priority: 1
`
	configPath = filepath.Join(dir, "config.yaml")
	mustWrite(t, configPath, content)
	return configPath, stateDir
}

func openSeed(t *testing.T, stateDir string) *state.Store {
	t.Helper()
	store, err := state.Open(filepath.Join(stateDir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func execute(args ...string) (code int, stdout, stderr string) {
	var out, errOut bytes.Buffer
	code = run(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestCheckHeartbeat_AgeBoundary_ExactlyTwoMinutesIsHealthy(t *testing.T) {
	// Catches: an off-by-one at the 2-minute limit (n-1, n, n+1), no heartbeat counting as
	// healthy, and a heartbeat from the future being refused.
	cases := []struct {
		name      string
		heartbeat time.Time
		healthy   bool
	}{
		{"none-recorded", time.Time{}, false},
		{"just-now", t0, true},
		{"one-ns-below-limit", t0.Add(-2*time.Minute + time.Nanosecond), true},
		{"exactly-the-limit", t0.Add(-2 * time.Minute), true},
		{"one-ns-above-limit", t0.Add(-2*time.Minute - time.Nanosecond), false},
		{"an-hour-old", t0.Add(-time.Hour), false},
		{"in-the-future", t0.Add(time.Minute), true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := checkHeartbeat(c.heartbeat, t0); (err == nil) != c.healthy {
				t.Fatalf("err = %v, healthy want %v", err, c.healthy)
			}
		})
	}
}

func TestFormatReport_FullReport_PrintsEveryFieldInTheDocumentedLines(t *testing.T) {
	// Catches: a missing counter (evicting is easy to forget), a wrong duration format, a lost
	// error line (the volume hold reason is shown in "disk error"), and a time in a local zone.
	report := state.Report{
		GeneratedAt: t0,
		Heartbeat:   t0.Add(-30 * time.Second),
		Disk: state.DiskStatus{
			Level: "pause", FreeBytes: 42, Since: t0.Add(-time.Hour), CheckedAt: t0.Add(-10 * time.Second),
			Error: "data volume not verified",
		},
		Sweep: state.SweepStatus{
			At: t0.Add(-5 * time.Minute), Ingested: 1, Evicted: 2, Failed: 3, PurgedRows: 4, PrunedDirs: 5,
			Error: "boom",
		},
		Clusters: []state.ClusterReport{{
			Cluster: "c1", Pending: 1, Failed: 2, Stored: 3, Lost: 4, Ingested: 5, Evicting: 6, Evicted: 7,
			StoredBytes: 800, OldestOpenAge: 90 * time.Minute, OldestStoredAge: 2 * time.Hour,
		}},
	}
	want := "generated: 2026-11-06T12:00:00Z\n" +
		"heartbeat: 2026-11-06T11:59:30Z\n" +
		"disk: level=pause free_bytes=42 since=2026-11-06T11:00:00Z checked=2026-11-06T11:59:50Z\n" +
		"disk error: data volume not verified\n" +
		"sweep: at=2026-11-06T11:55:00Z ingested=1 evicted=2 failed=3 purged_rows=4 pruned_dirs=5\n" +
		"sweep error: boom\n" +
		"cluster c1: pending=1 failed=2 stored=3 lost=4 ingested=5 evicting=6 evicted=7 " +
		"stored_bytes=800 oldest_open=1h30m0s oldest_stored=2h0m0s\n"
	if got := formatReport(report); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestFormatReport_EmptyReport_ShowsNeverAndNoErrorLines(t *testing.T) {
	// Catches: a zero time printed as 0001-01-01, and error lines printed without an error.
	want := "generated: never\nheartbeat: never\n" +
		"disk: level= free_bytes=0 since=never checked=never\n" +
		"sweep: at=never ingested=0 evicted=0 failed=0 purged_rows=0 pruned_dirs=0\n"
	if got := formatReport(state.Report{}); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestRun_UsageErrors_ReturnExitCodeTwo(t *testing.T) {
	// Catches: a bad command line being run, or reported with the wrong exit code.
	cases := map[string][]string{
		"no-command":       {},
		"unknown-command":  {"download"},
		"extra-argument":   {"status", "extra"},
		"unknown-flag":     {"health", "--bogus"},
		"json-for-health":  {"health", "--json"},
		"flag-without-arg": {"run", "--config"},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			code, _, stderr := execute(args...)
			if code != exitUsage || !strings.Contains(stderr, "usage: cucm-downloader") {
				t.Fatalf("code=%d stderr=%q", code, stderr)
			}
		})
	}
}

func TestRun_Help_ReturnsZeroAndPrintsUsage(t *testing.T) {
	// Catches: --help being an error.
	code, _, stderr := execute("status", "--help")
	if code != exitOK || !strings.Contains(stderr, "usage: cucm-downloader") {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
}

func TestRun_InvalidConfig_ReturnsExitCode78WithoutEchoingValues(t *testing.T) {
	// Catches: a bad configuration restarting forever (78 tells the operator not to), and a
	// value of the file in the error output.
	path := filepath.Join(t.TempDir(), "config.yaml")
	mustWrite(t, path, "data_dir: /data\npassword: S3cretValue-Zq81\n")
	for _, command := range []string{"status", "health", "run"} {
		code, stdout, stderr := execute(command, "--config", path)
		if code != exitConfig || stdout != "" || strings.Contains(stderr, "S3cretValue") {
			t.Fatalf("%s: code=%d stdout=%q stderr=%q", command, code, stdout, stderr)
		}
	}
}

func TestRun_StatusAndHealthWithoutDatabase_FailWithExitCodeOneAndCreateNothing(t *testing.T) {
	// Catches: status or health creating an empty database and reporting success on it.
	configPath, stateDir := writeConfig(t)
	for _, command := range []string{"status", "health"} {
		if code, _, stderr := execute(command, "--config", configPath); code != exitFailure || stderr == "" {
			t.Fatalf("%s: code=%d stderr=%q", command, code, stderr)
		}
	}
	if matches, _ := filepath.Glob(filepath.Join(stateDir, "*")); len(matches) != 0 {
		t.Fatalf("files were created: %v", matches)
	}
}

func TestRun_Health_FollowsTheHeartbeatInTheDatabase(t *testing.T) {
	// Catches: health that ignores the heartbeat, accepts a stale one, or accepts none.
	// The command reads the real clock, so the ages used here are 0 and one hour, far from the
	// 2-minute limit.
	configPath, stateDir := writeConfig(t)
	store := openSeed(t, stateDir)
	if code, _, _ := execute("health", "--config", configPath); code != exitFailure {
		t.Fatalf("no heartbeat: code = %d, want 1", code)
	}
	if err := store.Heartbeat(ctx, time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := execute("health", "--config", configPath); code != exitFailure || !strings.Contains(stderr, "last heartbeat") {
		t.Fatalf("stale heartbeat: code=%d stderr=%q", code, stderr)
	}
	if err := store.Heartbeat(ctx, time.Now()); err != nil {
		t.Fatal(err)
	}
	if code, stdout, stderr := execute("health", "--config", configPath); code != exitOK || stdout != "" || stderr != "" {
		t.Fatalf("fresh heartbeat: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
}

func TestRun_Status_ShowsTheVolumeHoldReasonInTextAndJSON(t *testing.T) {
	// Catches: a paused service whose reason an operator cannot see in status, and a JSON
	// output that drops the disk error.
	configPath, stateDir := writeConfig(t)
	store := openSeed(t, stateDir)
	reason := "data volume not verified: the database expects files, but the volume marker is missing"
	if err := store.RecordDisk(ctx, state.DiskStatus{Level: "pause", FreeBytes: 7, Error: reason}); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := execute("status", "--config", configPath)
	if code != exitOK || stderr != "" {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
	for _, want := range []string{"disk: level=pause free_bytes=7 ", "disk error: " + reason + "\n"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout lacks %q:\n%s", want, stdout)
		}
	}
	code, stdout, stderr = execute("status", "--json", "--config", configPath)
	if code != exitOK || stderr != "" {
		t.Fatalf("json: code=%d stderr=%q", code, stderr)
	}
	var decoded struct {
		Disk struct {
			Level     string `json:"level"`
			FreeBytes uint64 `json:"free_bytes"`
			Error     string `json:"error"`
		} `json:"disk"`
	}
	if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, stdout)
	}
	if decoded.Disk.Level != "pause" || decoded.Disk.Error != reason || decoded.Disk.FreeBytes != 7 {
		t.Fatalf("decoded disk = %+v", decoded.Disk)
	}
}

func TestRun_Status_NeverWritesToTheDatabase(t *testing.T) {
	// Catches: status taking the writer's place (it opens read-only): a heartbeat must stay unset
	// after any number of status calls.
	configPath, stateDir := writeConfig(t)
	store := openSeed(t, stateDir)
	for range 3 {
		if code, _, _ := execute("status", "--config", configPath); code != exitOK {
			t.Fatalf("code = %d", code)
		}
	}
	if got, _ := store.LastHeartbeat(ctx); !got.IsZero() {
		t.Fatalf("heartbeat = %v, want none", got)
	}
}

func mustMkdir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o755); err != nil {
		t.Fatal(err)
	}
}

func mustWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestRun_UnwritableDataOrStateDir_ReturnsExitCode78NamingPathAndUID(t *testing.T) {
	// Catches: a failed writability check exiting with 1 (a restart loop) instead of 78,
	// and a message that does not name the path and the UID the operator must fix. A regular file
	// stands in for the parent folder, which fails the same way for root.
	uid := fmt.Sprintf("(uid %d)", os.Getuid())
	cases := []struct {
		name      string
		wantError string
		build     func(dir, blocker string) (dataDir, stateDir, mentioned string)
	}{
		{"data-dir-below-a-file", "storage not writable", func(dir, blocker string) (string, string, string) {
			return filepath.Join(blocker, "data"), filepath.Join(dir, "state"), filepath.Join(blocker, "data")
		}},
		{"state-dir-below-a-file", "state directory not writable", func(dir, blocker string) (string, string, string) {
			return filepath.Join(dir, "data"), filepath.Join(blocker, "state"), filepath.Join(blocker, "state", "service.lock")
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			blocker := filepath.Join(dir, "plainfile")
			mustWrite(t, blocker, "x")
			dataDir, stateDir, mentioned := c.build(dir, blocker)
			mustMkdir(t, filepath.Join(dir, "state"))
			configPath := filepath.Join(dir, "config.yaml")
			mustWrite(t, configPath, "data_dir: "+dataDir+"\nstate_dir: "+stateDir+`
clusters:
  - name: cucm1
    publisher: cucm1.example.test
    services:
      - name: SDL
        list_interval: 60s
        priority: 1
`)
			code, stdout, stderr := execute("run", "--config", configPath)
			if code != exitConfig || stdout != "" {
				t.Fatalf("code=%d stdout=%q stderr=%q, want 78", code, stdout, stderr)
			}
			for _, want := range []string{c.wantError, mentioned, uid} {
				if !strings.Contains(stderr, want) {
					t.Errorf("stderr lacks %q: %s", want, stderr)
				}
			}
		})
	}
}
