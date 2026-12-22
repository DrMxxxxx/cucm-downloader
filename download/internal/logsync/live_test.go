package logsync_test

import (
	"database/sql"
	"fmt"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	livemirror "github.com/drmxxxxx/cucm-downloader/download/internal/live"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// The call log folder is assumed to lie outside the CallManager log root (contract 5, section 7.8),
// so a live call log has no <dir>. All content is synthetic.
const (
	callLogDir = "/var/log/active/cm/trace/ccm/calllogs/"
	activeLog  = callLogDir + "calllogs_00000001.txt.gzo"
	closedLog  = callLogDir + "calllogs_00000001.txt.gz"
	tomcatDir  = "/var/log/active/tomcat/logs/"

	// The bubble clock starts at 2000-01-01 00:00:00 UTC and the first listing runs at once, so the
	// first generation of every test is created at that second.
	firstTag = "20000101T000000Z"
	liveDir  = "live/c1/n1/CiscoCallManager/"
	firstGen = liveDir + "calllogs_00000001~g" + firstTag + ".txt"
)

// withLive returns the dependency mutation that switches the live mode on with a real mirror.
func (r *rig) withLive() func(*logsync.Deps) {
	mirror := livemirror.NewMirror(livemirror.MirrorDeps{Store: r.store, Files: r.spool, MaxContentBytes: maxContent, MaxAges: config.MaxAges{Default: 24 * time.Hour}, Log: r.logs.Logger()})
	return func(d *logsync.Deps) { d.Live = mirror }
}

// withTomcat adds the Tomcat service with live_include catalina.out and no exclude.
func withTomcat(c *config.Cluster) {
	c.Services = append(c.Services, config.Service{
		Name: svcTC, ListInterval: 60 * time.Second, Priority: 3, LiveInclude: []string{"catalina.out"},
	})
}

func (r *rig) addActive(text string) {
	r.remote.addBytes(svcCM, "calllogs_00000001.txt.gzo", activeLog, "m1", []byte(text))
}

// grow appends text to a file of the node and keeps its date, as CUCM does while it writes: only the
// size shows the change (decision 7).
func (r *rig) grow(path, text string) {
	r.remote.update(path, func(f *remoteFile) {
		f.content = append(slices.Clone(f.content), text...)
		f.entry.Size = int64(len(f.content))
	})
}

// closeCallLog replaces the active call log with its closed form, as CUCM does when it closes it.
func (r *rig) closeCallLog() {
	var content []byte
	var modified string
	r.remote.update(activeLog, func(f *remoteFile) {
		content, modified = slices.Clone(f.content), f.entry.ModifiedDate
	})
	r.remote.remove(activeLog)
	r.remote.addBytes(svcCM, "calllogs_00000001.txt.gz", closedLog, modified, gz(string(content)))
}

func (r *rig) readData(rel string) string {
	r.t.Helper()
	data, err := os.ReadFile(filepath.Join(r.data, filepath.FromSlash(rel)))
	if err != nil {
		r.t.Fatal(err)
	}
	return string(data)
}

// liveOnDisk lists the regular files below live/, sorted.
func (r *rig) liveOnDisk() []string {
	r.t.Helper()
	var found []string
	_ = filepath.WalkDir(filepath.Join(r.data, "live"), func(path string, entry fs.DirEntry, err error) error {
		if err == nil && entry.Type().IsRegular() {
			relative, _ := filepath.Rel(r.data, path)
			found = append(found, filepath.ToSlash(relative))
		}
		return nil
	})
	slices.Sort(found)
	return found
}

func (r *rig) liveEntry(path string) (state.LiveEntry, bool) {
	r.t.Helper()
	entry, found, err := r.store.LiveEntryFor(ctx, cluster1, "n1", path)
	if err != nil {
		r.t.Fatal(err)
	}
	return entry, found
}

func (r *rig) query(query string, args ...any) []string {
	r.t.Helper()
	target := url.URL{Scheme: "file", Path: r.dbPath, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", target.String())
	if err != nil {
		r.t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(query, args...)
	if err != nil {
		r.t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	columns, _ := rows.Columns()
	var lines []string
	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for index := range values {
			pointers[index] = &values[index]
		}
		if err := rows.Scan(pointers...); err != nil {
			r.t.Fatal(err)
		}
		cells := make([]string, len(values))
		for index, value := range values {
			cells[index] = fmt.Sprint(value)
		}
		lines = append(lines, strings.Join(cells, "|"))
	}
	return lines
}

func (r *rig) nodeLive() state.LiveReport {
	r.t.Helper()
	for _, node := range r.report().Nodes {
		if node.Cluster == cluster1 && node.Node == "n1" {
			return node.Live
		}
	}
	r.t.Fatal("node c1/n1 is not in the report")
	return state.LiveReport{}
}

func TestLive_FirstSight_MirrorsTheCompleteLinesAndStoresNothingInLogs(t *testing.T) {
	// First sight of the path, so no generation exists yet.
	// The listing shows the active call log, and the live lane fetches it once.
	// "L1\nL2\npart" has two complete lines. Catches: an active file that is not fetched, the
	// incomplete tail mirrored, a copy in logs/ (the active file is not a closed file), a files row
	// for the active path, and a second fetch.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addActive("L1\nL2\npart")
		w := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Second)
		if got := r.liveOnDisk(); len(got) != 1 || got[0] != firstGen {
			t.Fatalf("files below live/ = %v, want [%s]", got, firstGen)
		}
		if got := r.readData(firstGen); got != "L1\nL2\n" {
			t.Fatalf("live file = %q", got)
		}
		if got := r.filesOnDisk(); len(got) != 0 {
			t.Fatalf("files in logs/ and .tmp/ = %v, want none", got)
		}
		if got := r.rows(activeLog); len(got) != 0 {
			t.Fatalf("files rows for the active path = %+v, want none", got)
		}
		if got := len(r.remote.getCalls(activeLog)); got != 1 {
			t.Fatalf("%d fetches of the active file, want 1", got)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_Growth_AppendsOnlyTheNewCompleteLinesAndIsNotFetchedWhileUnchanged(t *testing.T) {
	// The file grows to "L1\nL2\npartial\nL3\n" and only its size changes. The new
	// lines are appended to the same file. Later listings of the unchanged file cause no fetch.
	// Catches: a second generation for growth, a fetch at every listing, a growth that is not
	// noticed because the date stays (decision 7), and lines that are repeated.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addActive("L1\nL2\npart")
		w := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Second)
		r.grow(activeLog, "ial\nL3\n")
		settle(60 * time.Second)
		if got := r.liveOnDisk(); len(got) != 1 {
			t.Fatalf("files below live/ = %v, want one", got)
		}
		if got := r.readData(firstGen); got != "L1\nL2\npartial\nL3\n" {
			t.Fatalf("live file = %q", got)
		}
		if got := len(r.remote.getCalls(activeLog)); got != 2 {
			t.Fatalf("%d fetches, want 2", got)
		}
		settle(5 * time.Minute)
		if got := len(r.remote.getCalls(activeLog)); got != 2 {
			t.Fatalf("%d fetches after five unchanged listings, want still 2", got)
		}
		if counters := r.nodeLive(); counters.Fetches != 2 || counters.AppendedBytes != 17 || counters.GenerationsStarted != 1 {
			t.Fatalf("live counters = %+v, want 2 fetches, 17 bytes appended, 1 generation", counters)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_RewrittenFile_StartsANewGenerationAndLeavesTheOldOneAlone(t *testing.T) {
	// The file is replaced by other content at the next listing (60 s). The new generation is
	// created at 00:01:00. Catches: an in-place rewrite of the old file, no mismatch count, and a new
	// file with the old lines.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addActive("L1\nL2\n")
		w := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Second)
		r.remote.update(activeLog, func(f *remoteFile) {
			f.content = []byte("N1\nN2\nN3\n")
			f.entry.Size = 9
			f.entry.ModifiedDate = "m2"
		})
		settle(60 * time.Second)
		second := liveDir + "calllogs_00000001~g20000101T000100Z.txt"
		if got := r.liveOnDisk(); !slices.Equal(got, []string{firstGen, second}) {
			t.Fatalf("files below live/ = %v, want %v", got, []string{firstGen, second})
		}
		if got := r.readData(firstGen); got != "L1\nL2\n" {
			t.Fatalf("old generation = %q, want it untouched", got)
		}
		if got := r.readData(second); got != "N1\nN2\nN3\n" {
			t.Fatalf("new generation = %q", got)
		}
		if counters := r.nodeLive(); counters.Mismatches != 1 || counters.GenerationsStarted != 2 {
			t.Fatalf("live counters = %+v, want 1 mismatch and 2 generations", counters)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_CallLogClosesWithAContinuingFile_IsAbsorbedAndStoredInLogsFromOneFetch(t *testing.T) {
	// The call log grew to "L1\nL2\nL3\nL4" (no final line feed) and CUCM closes it as
	// calllogs_00000001.txt.gz. The rest is appended with a final line feed, the entry is sealed,
	// and the closed version is stored in logs/ from the same fetch, byte for byte (no final line feed),
	// as one files row with status stored. It is fetched once. Catches: a closed file that is fetched
	// twice, a missing final line feed in live/, an added one in logs/, an entry that is not sealed, a
	// row that is pending or missing, and a counter that does not show it.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addActive("L1\nL2\n")
		w := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Second)
		r.grow(activeLog, "L3\nL4")
		r.closeCallLog()
		settle(60 * time.Second)
		if got := r.readData(firstGen); got != "L1\nL2\nL3\nL4\n" {
			t.Fatalf("live file = %q, want the rest and a final line feed", got)
		}
		row := r.only(closedLog)
		if row.Status != "stored" || !strings.HasSuffix(row.RelPath, "/calllogs_00000001.txt") {
			t.Fatalf("closed row = %+v, want stored as calllogs_00000001.txt", row)
		}
		if got := r.readData(row.RelPath); got != "L1\nL2\nL3\nL4" {
			t.Fatalf("logs/ holds %q, want the closed bytes as they are", got)
		}
		if got := r.filesOnDisk(); len(got) != 1 || got[0] != row.RelPath {
			t.Fatalf("files in logs/ and .tmp/ = %v, want only %s", got, row.RelPath)
		}
		entry, found := r.liveEntry(activeLog)
		if !found || entry.SealedAt.IsZero() || entry.SealReason != state.SealSuccessor || entry.Offset != 11 {
			t.Fatalf("entry = %+v, found %v; want it sealed as successor at offset 11", entry, found)
		}
		if got := len(r.remote.getCalls(closedLog)); got != 1 {
			t.Fatalf("%d fetches of the closed file, want 1", got)
		}
		if clusterReport := r.report().Clusters[0]; clusterReport.Ingested != 0 || clusterReport.Stored != 1 {
			t.Fatalf("cluster = %+v, want ingested 0, stored 1", clusterReport)
		}
		if counters := r.nodeLive(); counters.Unterminated != 1 {
			t.Fatalf("unterminated = %d, want 1", counters.Unterminated)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_ClosedFileIsListedAgainAndAgain_IsNeverFetchedOrStoredAgain(t *testing.T) {
	// The stored row is a known key, so Discover never fetches the version again, also not
	// in a full listing 15 minutes later. Catches: a closed file that comes back as a successor
	// candidate and is stored in logs/ after all (double reading).
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addActive("L1\nL2\n")
		w := r.startCoarse("n1", r.withLive())
		settle(5 * time.Second)
		r.closeCallLog()
		settle(35 * time.Minute)
		if got := len(r.remote.getCalls(closedLog)); got != 1 {
			t.Fatalf("%d fetches of the closed file over 35 minutes, want 1", got)
		}
		if got := r.rows(closedLog); len(got) != 1 || got[0].Status != "stored" {
			t.Fatalf("closed rows = %+v, want one stored row", got)
		}
		if got := r.filesOnDisk(); len(got) != 1 {
			t.Fatalf("files in logs/ = %v, want the one closed file", got)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_ClosedFileThatDoesNotContinue_IsStoredInLogsInFullWithAWarnAndAMismatch(t *testing.T) {
	// The closed content "X1\nL2\nL3\n" does not start with the live copy "L1\nL2\n". The live
	// file stays as it is, the entry is sealed as successor_mismatch, the WARN is logged, a mismatch
	// is counted, and the closed file is stored in logs/ in full from the single fetch of the absorb.
	// Catches: a closed file that is lost, one that is
	// absorbed although it differs, a missing WARN or count, and a live file that is rewritten.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addActive("L1\nL2\n")
		w := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Second)
		r.remote.remove(activeLog)
		r.remote.add(svcCM, "calllogs_00000001.txt.gz", closedLog, "m1", "X1\nL2\nL3\n")
		settle(60 * time.Second)
		row := r.only(closedLog)
		if row.Status != "stored" || !strings.HasSuffix(row.RelPath, "/calllogs_00000001.txt") {
			t.Fatalf("closed row = %+v, want stored as calllogs_00000001.txt", row)
		}
		if got := r.readData(row.RelPath); got != "X1\nL2\nL3\n" {
			t.Fatalf("logs/ holds %q, want the closed content in full", got)
		}
		if got := r.readData(firstGen); got != "L1\nL2\n" {
			t.Fatalf("live file = %q, want it untouched", got)
		}
		entry, _ := r.liveEntry(activeLog)
		if entry.SealedAt.IsZero() || entry.SealReason != state.SealSuccessorMismatch {
			t.Fatalf("entry = %+v, want it sealed as successor_mismatch", entry)
		}
		warnings := r.logs.Find("closed call log does not continue the live copy, stored in full")
		if len(warnings) != 1 || warnings[0].Level != slog.LevelWarn {
			t.Fatalf("log = %+v, want exactly one WARN", warnings)
		}
		if counters := r.nodeLive(); counters.Mismatches != 1 {
			t.Fatalf("mismatches = %d, want 1", counters.Mismatches)
		}
		if got := len(r.remote.getCalls(closedLog)); got != 1 {
			t.Fatalf("%d fetches of the closed file, want 1 (the absorb stores it)", got)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_ClosedFileWithoutALiveCopy_IsStoredInLogsLikeAnyClosedFile(t *testing.T) {
	// Contract 5, section 7.6: with no live copy the closed file goes to logs/ as in contract 3. No
	// live entry exists, nothing is warned or counted, and the file is fetched once. Catches: a
	// closed call log that is treated as absorbed without an entry, and a mismatch count for it.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.add(svcCM, "calllogs_00000001.txt.gz", closedLog, "m1", "L1\nL2\n")
		w := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Second)
		row := r.only(closedLog)
		if row.Status != "stored" || r.readData(row.RelPath) != "L1\nL2\n" || !strings.HasSuffix(row.RelPath, "/calllogs_00000001.txt") {
			t.Fatalf("row = %+v", row)
		}
		if _, found := r.liveEntry(activeLog); found {
			t.Fatal("a live entry exists although the active file was never listed")
		}
		if got := r.liveOnDisk(); len(got) != 0 {
			t.Fatalf("live/ holds %v", got)
		}
		if got := r.logs.Find("closed call log does not continue the live copy, stored in full"); len(got) != 0 {
			t.Fatalf("unexpected WARN: %+v", got)
		}
		if counters := r.nodeLive(); !counters.IsZero() {
			t.Fatalf("live report = %+v, want zero", counters)
		}
		if got := len(r.remote.getCalls(closedLog)); got != 1 {
			t.Fatalf("%d fetches, want 1", got)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_NameReusedAfterASeal_IsMirroredAgainInANewGeneration(t *testing.T) {
	// Decision 3 through the whole stack. The call log is absorbed and sealed. CUCM then writes a
	// new active file under the same name with other content. The prefix differs, so the entry is
	// unsealed and a second generation is created at the next listing. The stored row stays.
	// Catches: a sealed entry that ignores the reused name for ever (the new file would never be
	// mirrored), and a rewrite of the sealed generation.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addActive("L1\nL2\n")
		w := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Second)
		r.closeCallLog()
		settle(60 * time.Second)
		if entry, _ := r.liveEntry(activeLog); entry.SealedAt.IsZero() {
			t.Fatalf("test bug: not sealed: %+v", entry)
		}
		r.remote.addBytes(svcCM, "calllogs_00000001.txt.gzo", activeLog, "m2", []byte("N1\nN2\n"))
		settle(60 * time.Second)
		entry, _ := r.liveEntry(activeLog)
		if !entry.SealedAt.IsZero() || entry.Offset != 6 || entry.Generation == nil || entry.Generation.RelPath == firstGen {
			t.Fatalf("entry = %+v, want it open on a new generation", entry)
		}
		if got := r.readData(entry.Generation.RelPath); got != "N1\nN2\n" {
			t.Fatalf("new generation = %q", got)
		}
		if got := r.readData(firstGen); got != "L1\nL2\n" {
			t.Fatalf("sealed generation = %q, want it untouched", got)
		}
		if got := r.rows(closedLog); len(got) != 1 || got[0].Status != "stored" {
			t.Fatalf("closed rows = %+v", got)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_TheFourTomcatFolders_GiveFourSeparateLiveFiles(t *testing.T) {
	// L3 and L4 of the contract. catalina.out in the log root and in axl-tomcat, ssosp-tomcat and
	// uds-tomcat has its own live file, content and entry, and no catalina.out goes to logs/. With
	// live_include and without an exclude, catalina.out is live. Catches: instances that
	// share a file, a dropped <dir>, a catalina.out that is taken for a class Other file.
	inBubble(t, withTomcat, func(t *testing.T, r *rig) {
		folders := []string{"", "axl-tomcat/", "ssosp-tomcat/", "uds-tomcat/"}
		for _, folder := range folders {
			r.remote.addBytes(svcTC, "catalina.out", tomcatDir+folder+"catalina.out", "m1", []byte("out of ["+folder+"]\n"))
		}
		w := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Second)
		want := []string{
			"live/c1/n1/CiscoTomcat/axl-tomcat/catalina~g" + firstTag + ".out",
			"live/c1/n1/CiscoTomcat/catalina~g" + firstTag + ".out",
			"live/c1/n1/CiscoTomcat/ssosp-tomcat/catalina~g" + firstTag + ".out",
			"live/c1/n1/CiscoTomcat/uds-tomcat/catalina~g" + firstTag + ".out",
		}
		if got := r.liveOnDisk(); !slices.Equal(got, want) {
			t.Fatalf("files below live/ = %v\nwant %v", got, want)
		}
		for _, folder := range folders {
			rel := "live/c1/n1/CiscoTomcat/" + folder + "catalina~g" + firstTag + ".out"
			if got := r.readData(rel); got != "out of ["+folder+"]\n" {
				t.Fatalf("%s = %q", rel, got)
			}
		}
		if got := r.filesOnDisk(); len(got) != 0 {
			t.Fatalf("files in logs/ = %v, want none", got)
		}
		if counters := r.nodeLive(); counters.Files != 4 || counters.Generations != 4 {
			t.Fatalf("live report = %+v, want 4 entries and 4 generations", counters)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_DownloadsPaused_StopLiveLaneUntilTheGateOpens(t *testing.T) {
	// The lane runs only while the gate allows downloads (disk pause, volume check). Catches:
	// a live lane that ignores the disk guard, and one that does not resume.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.gate.open.Store(false)
		r.addActive("L1\nL2\n")
		w := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Minute)
		if got := len(r.remote.getCalls(activeLog)); got != 0 {
			t.Fatalf("%d fetches while the gate is closed, want 0", got)
		}
		if got := r.liveOnDisk(); len(got) != 0 {
			t.Fatalf("live/ holds %v while the gate is closed", got)
		}
		r.gate.open.Store(true)
		settle(5 * time.Second)
		if got := r.liveOnDisk(); len(got) != 1 {
			t.Fatalf("live/ holds %v after the gate opened, want one file", got)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_WithoutAMirror_ActiveFilesAreIgnoredAndClosedCallLogsAreStoredAsAnyClosedFile(t *testing.T) {
	// Deps.Live is optional: without it the live mode is off. Catches: a nil mirror that panics, an
	// active file that is fetched, and a successor candidate that is not stored.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addActive("L1\nL2\n")
		r.remote.add(svcCM, "calllogs_00000002.txt.gz", callLogDir+"calllogs_00000002.txt.gz", "m1", "S1\nS2\n")
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second)
		if got := len(r.remote.getCalls(activeLog)); got != 0 {
			t.Fatalf("%d fetches of the active file, want 0", got)
		}
		row := r.only(callLogDir + "calllogs_00000002.txt.gz")
		if row.Status != "stored" || r.readData(row.RelPath) != "S1\nS2\n" {
			t.Fatalf("closed row = %+v", row)
		}
		if got := r.liveOnDisk(); len(got) != 0 {
			t.Fatalf("live/ holds %v", got)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_ActiveFileMissingFromTwoFullListings_IsReportedVanishedOnce(t *testing.T) {
	// The active file disappears and no closed file appears. Full listings run every 15
	// minutes (at 0, 15, 30 and 45 minutes). The path is missing at 15 and 30 minutes, so the WARN
	// comes with the second one, once, and live_vanished counts 1. Catches: a warning at the first
	// miss, none at all, a warning at every full listing, and a counter that is not written.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addActive("L1\nL2\n")
		w := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Second)
		r.remote.remove(activeLog)
		settle(16 * time.Minute)
		if got := r.logs.Find("live file vanished without successor"); len(got) != 0 {
			t.Fatalf("%d warnings after one full listing without the file, want 0", len(got))
		}
		settle(15 * time.Minute)
		got := r.logs.Find("live file vanished without successor")
		if len(got) != 1 || got[0].Level != slog.LevelWarn || got[0].Attrs["remote_path"] != activeLog {
			t.Fatalf("log = %+v, want one WARN for the active path", got)
		}
		settle(15 * time.Minute)
		if got := r.logs.Find("live file vanished without successor"); len(got) != 1 {
			t.Fatalf("%d warnings after a third full listing, want still 1", len(got))
		}
		if counters := r.nodeLive(); counters.Vanished != 1 {
			t.Fatalf("live_vanished = %d, want 1", counters.Vanished)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_RestartWithAFileThatChangedMeanwhile_RefreshesFromTheState(t *testing.T) {
	// The state survives a restart, and after it the new listing shows the file with
	// another version, so the refresh is due again. A new mirror and syncer on the same state and
	// data mirror the growth into the same generation, without repeating a line. Catches: state that
	// is kept in memory only (the whole file would be copied again), and a due entry that is lost.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addActive("L1\nL2\n")
		first := start(r.syncer(r.withLive()), "n1")
		settle(5 * time.Second)
		if err := first.stop(t); err != nil {
			t.Fatal(err)
		}
		r.grow(activeLog, "L3\n")
		second := start(r.syncer(r.withLive()), "n1")
		settle(61 * time.Second)
		if got := r.liveOnDisk(); len(got) != 1 {
			t.Fatalf("files below live/ = %v, want one", got)
		}
		if got := r.readData(firstGen); got != "L1\nL2\nL3\n" {
			t.Fatalf("live file = %q, want no repeated line", got)
		}
		if err := second.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}
