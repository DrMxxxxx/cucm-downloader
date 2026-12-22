package main

import (
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// liveLines returns the lines of a status text that start with "live ".
func liveLines(text string) []string {
	var found []string
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "live ") {
			found = append(found, line)
		}
	}
	return found
}

var fetchedValue = regexp.MustCompile(`fetched=\d+`)

func TestFormatReport_NodeWithoutLiveData_PrintsNoLiveLine(t *testing.T) {
	// The live lines appear only when the node has live data, so a node without live_include
	// keeps its output. Catches: a live line of zeros for every node.
	report := state.Report{GeneratedAt: t0, Nodes: []state.NodeReport{{Cluster: "c1", Node: "n1", SDLAlarm: "ok"}}}
	if got := liveLines(formatReport(report)); len(got) != 0 {
		t.Fatalf("live lines = %q, want none", got)
	}
}

func TestFormatReport_NodeWithLiveData_PrintsTheDocumentedLineAndOneLinePerError(t *testing.T) {
	// `live <cluster>/<node>: files=<n> generations=<n> bytes=<n> appended=<n> fetched=<n>
	// mismatches=<n> vanished=<n>`, then `live <cluster>/<node> <remote path>: error=<text>`. The
	// values are all different so that a swapped field shows: files 1, generations 2, bytes on disk
	// 3, appended bytes 4, fetched bytes 5000 (from 6 fetches), mismatches 7, vanished 8. "appended"
	// and "fetched" name the bytes (the counters appended_bytes and fetched_bytes), because
	// the fetched bytes show the load on CUCM. Catches: fields in a wrong order, a
	// count of fetches printed where the fetched bytes belong, a missing error line, and the orphan
	// or removal counters that are not part of the line.
	report := state.Report{GeneratedAt: t0, Nodes: []state.NodeReport{{
		Cluster: "c1", Node: "n1", SDLAlarm: "ok",
		Live: state.LiveReport{
			Files: 1, Generations: 2, Bytes: 3, AppendedBytes: 4, Fetches: 6, FetchedBytes: 5000, Mismatches: 7, Vanished: 8,
			Removed: 9, Orphans: 10, GenerationsStarted: 11,
			Errors: []state.LiveError{{RemotePath: "/a/calllogs_1.txt.gzo", Error: "size mismatch"}, {RemotePath: "/a/b", Error: "gzip"}},
		},
	}}}
	want := []string{
		"live c1/n1: files=1 generations=2 bytes=3 appended=4 fetched=5000 mismatches=7 vanished=8",
		"live c1/n1 /a/calllogs_1.txt.gzo: error=size mismatch",
		"live c1/n1 /a/b: error=gzip",
	}
	got := liveLines(formatReport(report))
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("live lines:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestFormatReport_LiveLines_FollowTheNodeLinesAndPrecedeTheServices(t *testing.T) {
	// Catches: live lines of one node that are printed before its node lines or after the next node.
	report := state.Report{GeneratedAt: t0, Nodes: []state.NodeReport{
		{Cluster: "c1", Node: "n1", SDLAlarm: "ok", Error: "refused", Live: state.LiveReport{Files: 1}},
		{Cluster: "c1", Node: "n2", SDLAlarm: "ok"},
	}}
	lines := strings.Split(strings.TrimSpace(formatReport(report)), "\n")
	var order []string
	for _, line := range lines {
		for _, prefix := range []string{"node c1/n1: reachable", "node c1/n1: stored", "node c1/n1: error", "live c1/n1:", "node c1/n2: reachable"} {
			if strings.HasPrefix(line, prefix) {
				order = append(order, prefix)
			}
		}
	}
	want := []string{"node c1/n1: reachable", "node c1/n1: stored", "node c1/n1: error", "live c1/n1:", "node c1/n2: reachable"}
	if strings.Join(order, "|") != strings.Join(want, "|") {
		t.Fatalf("order = %v, want %v", order, want)
	}
}

func TestFormatReport_OrphanOnlyNode_PrintsALiveLineOfZeros(t *testing.T) {
	// A node whose only live datum is a removed orphan still has live data (IsZero is false).
	report := state.Report{GeneratedAt: t0, Nodes: []state.NodeReport{{Cluster: "c1", Node: "n1", SDLAlarm: "ok", Live: state.LiveReport{Orphans: 1}}}}
	want := []string{"live c1/n1: files=0 generations=0 bytes=0 appended=0 fetched=0 mismatches=0 vanished=0"}
	if got := liveLines(formatReport(report)); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("live lines = %q, want %q", got, want)
	}
}

// seedLive gives node n1 of cluster c1 one open entry that took a generation of 6 bytes by a fetch
// of 100 bytes, and an error on it.
func seedLive(t *testing.T, store *state.Store) {
	t.Helper()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	check(store.ReplaceNodes(ctx, "c1", []state.NodeInfo{{Name: "n1", Usage: "Publisher"}}, now))
	path := "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000001.txt.gzo"
	_, err := store.DiscoverLive(ctx, "c1", "n1", "Cisco CallManager", []state.LiveListed{{RemotePath: path, Modified: "m1", Size: 100}}, false, now, nil)
	check(err)
	entry, _, err := store.LiveEntryFor(ctx, "c1", "n1", path)
	check(err)
	check(store.CommitLive(ctx, state.LiveCommit{
		EntryID: entry.ID, Now: now, Version: &state.LiveVersion{Modified: "m1", Size: 100, ContentSize: 100},
		Offset: 6, PrefixSHA256: "h", Fetched: true, FetchBytes: 100,
		NewGeneration: &state.LiveNewGeneration{RelPath: "live/c1/n1/CiscoCallManager/calllogs_00000001~g1.txt"}, Appended: 6,
	}))
	check(store.RecordLiveError(ctx, entry.ID, errors.New("size mismatch"), now))
}

func TestRun_Status_ShowsTheLiveLinesInTextAndTheLiveFieldsInJSON(t *testing.T) {
	// End to end through the command: the text has the live line and the error line, and
	// --json has the same data. Worked by hand: one entry, one generation of 6 bytes, 6 bytes
	// appended, one fetch of 100 bytes. Catches: a status that does not read the live state, live
	// data that is lost between the store and the output, and a JSON without the fields.
	configPath, stateDir := writeStatusConfig(t)
	seedLive(t, openSeed(t, stateDir))

	code, stdout, stderr := execute("status", "--config", configPath)
	if code != exitOK || stderr != "" {
		t.Fatalf("status: code=%d stderr=%q", code, stderr)
	}
	// The meaning of fetched= (bytes or fetches) is pinned by the test above, so that one open question
	// fails one test only.
	want := []string{
		"live c1/n1: files=1 generations=1 bytes=6 appended=6 fetched=N mismatches=0 vanished=0",
		"live c1/n1 /var/log/active/cm/trace/ccm/calllogs/calllogs_00000001.txt.gzo: error=size mismatch",
	}
	var got []string
	for _, line := range liveLines(stdout) {
		got = append(got, fetchedValue.ReplaceAllString(line, "fetched=N"))
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("live lines:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	code, stdout, stderr = execute("status", "--json", "--config", configPath)
	if code != exitOK || stderr != "" {
		t.Fatalf("status --json: code=%d stderr=%q", code, stderr)
	}
	if strings.Contains(stdout, "merged") {
		t.Fatalf("status --json still names \"merged\": %s", stdout)
	}
	var decoded struct {
		Nodes []struct {
			Name string `json:"name"`
			Live struct {
				Files              int64 `json:"files"`
				Generations        int64 `json:"generations"`
				Bytes              int64 `json:"bytes"`
				Fetches            int64 `json:"fetches"`
				FetchedBytes       int64 `json:"fetched_bytes"`
				AppendedBytes      int64 `json:"appended_bytes"`
				GenerationsStarted int64 `json:"generations_started"`
				Errors             []struct {
					RemotePath string `json:"remote_path"`
					Error      string `json:"error"`
				} `json:"errors"`
			} `json:"live"`
		}
	}
	if err := json.Unmarshal([]byte(stdout), &decoded); err != nil || len(decoded.Nodes) != 1 {
		t.Fatalf("the JSON does not parse or has %d nodes: %v\n%s", len(decoded.Nodes), err, stdout)
	}
	live := decoded.Nodes[0].Live
	if live.Files != 1 || live.Generations != 1 || live.Bytes != 6 || live.Fetches != 1 || live.FetchedBytes != 100 ||
		live.AppendedBytes != 6 || live.GenerationsStarted != 1 || len(live.Errors) != 1 || live.Errors[0].Error != "size mismatch" {
		t.Fatalf("JSON live = %+v", live)
	}
}

func TestRun_Status_WithoutLiveData_PrintsNoLiveLine(t *testing.T) {
	// Catches: a live line for a node that has no live data, through the whole command.
	configPath, stateDir := writeStatusConfig(t)
	store := openSeed(t, stateDir)
	if err := store.ReplaceNodes(ctx, "c1", []state.NodeInfo{{Name: "n1", Usage: "Publisher"}}, time.Now()); err != nil {
		t.Fatal(err)
	}
	code, stdout, _ := execute("status", "--config", configPath)
	if code != exitOK || len(liveLines(stdout)) != 0 {
		t.Fatalf("code=%d, live lines %q, want none", code, liveLines(stdout))
	}
}
