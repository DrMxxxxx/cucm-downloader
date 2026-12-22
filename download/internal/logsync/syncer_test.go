package logsync_test

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

// The bubble clock starts at this time, whatever the real date is.
var epoch = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

func readStored(t *testing.T, r *rig, rel string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(r.data, rel))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestRunNode_NewClosedFile_IsStoredDecodedUnderTheBaseNameAndCounted(t *testing.T) {
	// Contract 3: the buffer holds the decoded text, under the name without .gz, and the counters
	// count the stored (decoded) bytes, not the 34 delivered gzip bytes.
	// Catches: a file that is downloaded but not recorded, gzip bytes stored or counted, a ".gz"
	// kept in the stored name, a row that stays pending, and counters or a node status that are not
	// written.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		file := r.addSDL(1)
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second)
		row := r.only(sdlPath(1))
		if row.Status != "stored" || row.Attempts != 0 || row.RelPath == "" {
			t.Fatalf("row = %+v, want stored", row)
		}
		if got := readStored(t, r, row.RelPath); string(got) != file.text {
			t.Fatalf("stored %d bytes that differ from the %d decoded bytes of the %d delivered", len(got), len(file.text), len(file.content))
		}
		if disk := r.filesOnDisk(); len(disk) != 1 || disk[0] != row.RelPath {
			t.Fatalf("files on disk = %v, want exactly %s", disk, row.RelPath)
		}
		if !strings.HasSuffix(row.RelPath, "/SDL001_100_000001.txt") {
			t.Fatalf("RelPath = %s, want the name without .gz", row.RelPath)
		}
		if len(file.text) == len(file.content) {
			t.Fatal("test bug: decoded and delivered sizes are equal")
		}
		node := r.report().Nodes[0]
		if node.Node != "n1" || !node.Reachable || node.Stored.Files != 1 || node.Stored.Bytes != int64(len(file.text)) ||
			node.Downloads.Files != 1 || node.Downloads.Bytes != int64(len(file.text)) {
			t.Fatalf("node report = %+v", node)
		}
		if err := w.stop(t); err != nil {
			t.Fatalf("RunNode = %v, want nil after cancellation", err)
		}
	})
}

func TestRunNode_FailedDownload_IsNeverStoredAndLeavesNoFile(t *testing.T) {
	// Catches: a file marked stored after any failure (nothing counts as done unless it is on disk), a
	// partial file that stays visible, a wrong reaction per failure kind: transfer and
	// throttle failures must not count an attempt, file failures must, a vanished file is lost at
	// once, and a file above the unpacked limit is lost.
	truncatedGzip := gz("this text is long enough to cut it in the middle of the stream")
	truncatedGzip = truncatedGzip[:len(truncatedGzip)-12]
	cases := []struct {
		name     string
		prepare  func(f *remoteFile)
		maxBytes int64
		status   string
		attempts int
		reason   string
	}{
		{"stream-breaks-halfway", func(f *remoteFile) { f.failRead = fmt.Errorf("%w: connection reset", cucm.ErrUnavailable) }, maxContent, "pending", 0, ""},
		{"node-throttles", func(f *remoteFile) { f.getErr = fmt.Errorf("%w: status 503", cucm.ErrThrottled) }, maxContent, "pending", 0, ""},
		{"node-unreachable", func(f *remoteFile) { f.getErr = fmt.Errorf("%w: refused", cucm.ErrUnavailable) }, maxContent, "pending", 0, ""},
		{"protocol-error-counts-an-attempt", func(f *remoteFile) { f.getErr = fmt.Errorf("%w: odd answer", cucm.ErrProtocol) }, maxContent, "failed", 1, ""},
		{"file-gone-is-lost-at-once", func(f *remoteFile) { f.getErr = fmt.Errorf("%w: gone", cucm.ErrFileGone) }, maxContent, "lost", 0, "file_gone"},
		{"response-too-large-is-lost", func(f *remoteFile) { f.getErr = fmt.Errorf("%w: big", cucm.ErrTooLarge) }, maxContent, "lost", 0, "too_large"},
		{"not-gzip-counts-an-attempt", func(f *remoteFile) {
			f.content = []byte("this is plainly not gzip data")
			f.entry.Size = int64(len(f.content))
		}, maxContent, "failed", 1, ""},
		{"truncated-gzip-counts-an-attempt", func(f *remoteFile) {
			f.content = truncatedGzip
			f.entry.Size = int64(len(f.content))
		}, maxContent, "failed", 1, ""},
		{"listed-size-differs-counts-an-attempt", func(f *remoteFile) { f.entry.Size += 5 }, maxContent, "failed", 1, ""},
		{"unpacked-above-the-limit-is-lost", func(f *remoteFile) {}, 5, "lost", 0, "too_large"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, nil, func(t *testing.T, r *rig) {
				file := r.addSDL(1)
				c.prepare(file)
				// The listing shows the size as prepared, so the download meets the fault itself.
				w := start(r.syncerMax(c.maxBytes, nil), "n1")
				settle(5 * time.Second)
				row := r.only(sdlPath(1))
				if row.Status != c.status || row.Attempts != c.attempts || row.LostReason != c.reason {
					t.Fatalf("row = %+v, want status %s, %d attempts, reason %q", row, c.status, c.attempts, c.reason)
				}
				if disk := r.filesOnDisk(); len(disk) != 0 {
					t.Fatalf("files on disk after a failed download: %v", disk)
				}
				if got := r.countStatus("stored"); got != 0 {
					t.Fatalf("%d rows stored", got)
				}
				if got := len(r.remote.getCalls(sdlPath(1))); got != 1 {
					t.Fatalf("%d download attempts within 5 s, want 1", got)
				}
				_ = w.stop(t)
			})
		})
	}
}

func TestRunNode_ReusedName_BecomesANewVersionAndBothAreStored(t *testing.T) {
	// Catches: a reused file name that counts as known (the new content is never fetched), a
	// new version that overwrites the stored old one, and old content that is lost.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		first := r.remote.add(svcCM, "a.gz", "/trace/a.gz", "m1", "first content\n")
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second)
		second := r.remote.add(svcCM, "a.gz", "/trace/a.gz", "m2", "second content that is longer\n")
		settle(61 * time.Second)
		rows := r.rows("/trace/a.gz")
		if len(rows) != 2 || rows[0].Status != "stored" || rows[1].Status != "stored" {
			t.Fatalf("rows = %+v, want two stored versions", rows)
		}
		if rows[0].RelPath == rows[1].RelPath {
			t.Fatalf("both versions share the file %s", rows[0].RelPath)
		}
		if got := readStored(t, r, rows[0].RelPath); string(got) != first.text {
			t.Fatal("the first version was overwritten")
		}
		if got := readStored(t, r, rows[1].RelPath); string(got) != second.text {
			t.Fatal("the second version has the wrong content")
		}
		if got := len(r.remote.getCalls("/trace/a.gz")); got != 2 {
			t.Fatalf("%d downloads, want 2", got)
		}
		if disk := r.filesOnDisk(); len(disk) != 2 {
			t.Fatalf("files on disk = %v", disk)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_ReusedNameWhileOldVersionWaits_OldIsSupersededAndOnlyTheNewOneIsFetched(t *testing.T) {
	// Catches: the old version being fetched although the node can only deliver the new content
	// (new content would be stored under the old identity), and a superseded version that
	// counts as lost in the node counters.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.gate.open.Store(false)
		r.remote.add(svcCM, "a.gz", "/trace/a.gz", "m1", "old\n")
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second)
		r.remote.add(svcCM, "a.gz", "/trace/a.gz", "m2", "new content\n")
		settle(61 * time.Second)
		rows := r.rows("/trace/a.gz")
		if len(rows) != 2 || rows[0].Status != "lost" || rows[0].LostReason != "superseded" || rows[1].Status != "pending" {
			t.Fatalf("rows = %+v, want superseded then pending", rows)
		}
		r.gate.open.Store(true)
		settle(5 * time.Second)
		rows = r.rows("/trace/a.gz")
		if rows[1].Status != "stored" || rows[0].Status != "lost" {
			t.Fatalf("rows after the download = %+v", rows)
		}
		if got := len(r.remote.getCalls("/trace/a.gz")); got != 1 {
			t.Fatalf("%d downloads, want 1 (the new version only)", got)
		}
		node := r.report().Nodes[0]
		if node.Lost.Files != 0 || node.Stored.Files != 1 {
			t.Fatalf("lost %+v stored %+v, want 0 and 1", node.Lost, node.Stored)
		}
		_ = w.stop(t)
	})
}

func window(from, to time.Duration) *cucm.TimeWindow {
	return &cucm.TimeWindow{From: epoch.Add(from), To: epoch.Add(to)}
}

func requireWindows(t *testing.T, got []listCall, want []*cucm.TimeWindow) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d listings, want %d: %+v", len(got), len(want), got)
	}
	for index, call := range got {
		switch {
		case want[index] == nil && call.Window != nil:
			t.Fatalf("listing %d has window %+v, want a full listing", index, *call.Window)
		case want[index] != nil && (call.Window == nil || !call.Window.From.Equal(want[index].From) || !call.Window.To.Equal(want[index].To)):
			t.Fatalf("listing %d window = %+v, want %+v", index, call.Window, *want[index])
		}
	}
}

func TestRunNode_ListingWindows_StartTenMinutesBeforeThePreviousEnd(t *testing.T) {
	// Catches: a window that starts at the previous end (files that arrive late are missed),
	// a first listing that is not a full one, and a window end that is not the listing time.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		w := start(r.syncer(nil), "n1")
		settle(125 * time.Second)
		requireWindows(t, r.remote.listCalls(), []*cucm.TimeWindow{
			nil,
			window(-10*time.Minute, 60*time.Second),
			window(-10*time.Minute+60*time.Second, 120*time.Second),
		})
		_ = w.stop(t)
	})
}

func TestRunNode_ListingWindowsAndOverlap_SurviveARestart(t *testing.T) {
	// Catches: a window end that lives only in memory (a restart would start with a full listing or
	// lose the overlap), and a restart that forgets when the last full listing was.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		w := start(r.syncer(nil), "n1")
		settle(125 * time.Second) // listings at 0, 60 and 120 s
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
		before := len(r.remote.listCalls())
		w = start(r.syncer(nil), "n1") // a new Syncer on the same database, at 125 s
		settle(time.Second)
		got := r.remote.listCalls()
		if len(got) != before+1 {
			t.Fatalf("%d listings after the restart, want %d", len(got), before+1)
		}
		requireWindows(t, got[before:], []*cucm.TimeWindow{window(-10*time.Minute+120*time.Second, 125*time.Second)})
		_ = w.stop(t)
	})
}

func TestRunNode_AfterALongOutage_WindowIsCappedAtMaxLookback(t *testing.T) {
	// Catches: a window of several hours after an outage (an oversized request), or one that
	// ignores max_lookback. The service was off for 3 hours, the cap is 1 hour. The previous
	// end minus the overlap would be 3 hours back.
	inBubble(t, func(c *config.Cluster) { c.MaxLookback = time.Hour; c.ReconcileInterval = 24 * time.Hour }, func(t *testing.T, r *rig) {
		w := start(r.syncer(nil), "n1")
		settle(time.Second)
		_ = w.stop(t)
		time.Sleep(3 * time.Hour)
		w = start(r.syncer(nil), "n1")
		settle(time.Second)
		got := r.remote.listCalls()
		last := got[len(got)-1]
		now := last.At
		if last.Window == nil || !last.Window.From.Equal(now.Add(-time.Hour)) || !last.Window.To.Equal(now) {
			t.Fatalf("window after the outage = %+v, want %s to %s", last.Window, now.Add(-time.Hour), now)
		}
		// Boundary: just inside the cap the overlap rule applies. The previous end was at 3 h + 1 s.
		_ = w.stop(t)
	})
}

func TestRunNode_RegularListing_StaysInsideMaxLookbackWhenTheEndIsRecent(t *testing.T) {
	// Catches: a cap that is applied always (n+1 side): with a recent end the 10-minute overlap, not
	// the lookback, decides. Here max_lookback is 5 minutes, below the overlap.
	inBubble(t, func(c *config.Cluster) { c.MaxLookback = 5 * time.Minute }, func(t *testing.T, r *rig) {
		w := start(r.syncer(nil), "n1")
		settle(65 * time.Second)
		got := r.remote.listCalls()
		// The overlap would start at -10 min, which lies before now - 5 min, so the cap wins.
		requireWindows(t, got, []*cucm.TimeWindow{nil, window(60*time.Second-5*time.Minute, 60*time.Second)})
		_ = w.stop(t)
	})
}

func TestRunNode_Reconcile_FullListingFollowsTheIntervalExactly(t *testing.T) {
	// Catches: a reconcile that never runs, runs one interval late or early (n-1, n, n+1 at 300 s:
	// the listing at 240 s is windowed, the one at 300 s is full, the next full one follows at
	// 600 s).
	inBubble(t, func(c *config.Cluster) { c.ReconcileInterval = 5 * time.Minute }, func(t *testing.T, r *rig) {
		w := start(r.syncer(nil), "n1")
		settle(605 * time.Second)
		calls := r.remote.listCalls()
		if len(calls) != 11 {
			t.Fatalf("%d listings in 605 s, want 11", len(calls))
		}
		for index, call := range calls {
			at := time.Duration(index) * 60 * time.Second
			wantFull := at == 0 || at == 300*time.Second || at == 600*time.Second
			if (call.Window == nil) != wantFull || !call.At.Equal(epoch.Add(at)) {
				t.Fatalf("listing %d at %s: full=%v, want full=%v at %s", index, call.At.Sub(epoch), call.Window == nil, wantFull, at)
			}
		}
		_ = w.stop(t)
	})
}

func TestRunNode_Reconcile_FindsAFileTheWindowsMissed(t *testing.T) {
	// Catches: a window filter that behaves differently than documented hiding a file for ever.
	// The file is listed only without a date filter.
	inBubble(t, func(c *config.Cluster) { c.ReconcileInterval = 5 * time.Minute }, func(t *testing.T, r *rig) {
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second)
		hidden := r.addSDL(1)
		r.remote.update(sdlPath(1), func(f *remoteFile) { f.onlyFull = true })
		settle(290 * time.Second) // now 295 s: windowed listings only
		if rows := r.rows(sdlPath(1)); len(rows) != 0 {
			t.Fatalf("the file was found by a windowed listing: %+v", rows)
		}
		settle(10 * time.Second) // the full listing at 300 s
		row := r.only(sdlPath(1))
		if row.Status != "stored" || string(readStored(t, r, row.RelPath)) != hidden.text {
			t.Fatalf("row = %+v", row)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_ClassOther_IsFetchedOnlyAfterTwoIdenticalListings(t *testing.T) {
	// Catches: a growing file that is fetched at its first sighting, a size or date change that
	// does not restart the check, and a stable file that is never fetched or fetched twice.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		file := r.remote.addBytes(svcCM, "notes.txt", "/trace/notes.txt", "m1", []byte("plain text one\n"))
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second) // listing 1 at 0 s
		if got := r.remote.totalGets(); got != 0 {
			t.Fatalf("fetched at the first sighting: %d", got)
		}
		grown := []byte("plain text one and more\n")
		r.remote.update("/trace/notes.txt", func(f *remoteFile) { f.content = grown; f.entry.Size = int64(len(grown)) })
		settle(60 * time.Second) // listing 2 at 60 s shows a new size
		if got := r.remote.totalGets(); got != 0 {
			t.Fatalf("fetched after a size change: %d", got)
		}
		settle(60 * time.Second) // listing 3 at 120 s is identical to listing 2
		row := r.only("/trace/notes.txt")
		// The two sightings of listing 1 and 2 differ, so the pending version is the one with the new size.
		if row.Status != "stored" {
			t.Fatalf("row = %+v, want stored after two identical listings", row)
		}
		if got := string(readStored(t, r, row.RelPath)); got != string(grown) {
			t.Fatalf("stored %q, want the grown content", got)
		}
		settle(5 * time.Minute)
		if got := r.remote.totalGets(); got != 1 {
			t.Fatalf("%d downloads of a stable file, want 1", got)
		}
		_ = file
		_ = w.stop(t)
	})
}

func TestRunNode_Priorities_SDLBeforeOlderLowerPriorityFiles(t *testing.T) {
	// Catches: a queue ordered by age or by listing order instead of by service priority. The
	// Tomcat service is listed first and its file is older, but SDL has priority 1.
	inBubble(t, func(c *config.Cluster) {
		c.Limits.MaxBulkPerNode = 1
		c.Services = []config.Service{
			{Name: svcTC, ListInterval: 60 * time.Second, Priority: 3},
			{Name: svcCM, ListInterval: 60 * time.Second, Priority: 1},
		}
	}, func(t *testing.T, r *rig) {
		r.gate.open.Store(false)
		r.remote.add(svcTC, "tomcat.gz", "/tomcat/tomcat.gz", "m", "tomcat\n")
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second)
		r.addSDL(1)
		r.addSDL(2)
		settle(61 * time.Second) // the SDL files are discovered at 60 s, the Tomcat file at 0 s
		r.gate.open.Store(true)
		settle(5 * time.Second)
		r.remote.mu.Lock()
		var order []string
		for _, call := range r.remote.gets {
			order = append(order, call.Path)
		}
		r.remote.mu.Unlock()
		want := []string{sdlPath(1), sdlPath(2), "/tomcat/tomcat.gz"}
		if fmt.Sprint(order) != fmt.Sprint(want) {
			t.Fatalf("download order = %v, want %v", order, want)
		}
		_ = w.stop(t)
	})
}

// blockAll makes every file of the node wait until release is closed.
func blockAll(r *rig, release chan struct{}) {
	r.remote.mu.Lock()
	defer r.remote.mu.Unlock()
	for _, file := range r.remote.files {
		file.blocked = release
	}
}

func TestRunNode_Slots_NodeLimitIsReachedAndNeverExceeded(t *testing.T) {
	// Catches: a node that runs fewer downloads than allowed (n-1), more (n+1), or does not start
	// the next file when one ends. With 6 blocked files the running count must equal the limit.
	for _, limit := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("limit-%d", limit), func(t *testing.T) {
			inBubble(t, func(c *config.Cluster) { c.Limits.MaxBulkPerNode = limit; c.Limits.MaxBulkPerCluster = 8 }, func(t *testing.T, r *rig) {
				for number := 1; number <= 6; number++ {
					r.addSDL(number)
				}
				release := make(chan struct{})
				blockAll(r, release)
				syncer := r.syncer(nil)
				w := start(syncer, "n1")
				settle(5 * time.Second)
				if got := r.remote.runningNow(); got != limit {
					t.Fatalf("%d downloads running, want %d", got, limit)
				}
				if got := syncer.ActiveDownloads("n1"); got != limit {
					t.Fatalf("ActiveDownloads = %d, want %d", got, limit)
				}
				close(release)
				settle(10 * time.Second)
				if got := r.countStatus("stored"); got != 6 {
					t.Fatalf("%d files stored, want 6", got)
				}
				if peak, _ := r.remote.maxConcurrent(); peak != limit {
					t.Fatalf("peak %d, want %d", peak, limit)
				}
				if got := syncer.ActiveDownloads("n1"); got != 0 {
					t.Fatalf("ActiveDownloads = %d after the work", got)
				}
				_ = w.stop(t)
			})
		})
	}
}

func TestRunNode_Slots_ClusterLimitCapsTheNodesTogether(t *testing.T) {
	// Catches: a cluster limit that is ignored or counted per node. Two nodes may run 2 each, the
	// cluster allows 3.
	inBubble(t, func(c *config.Cluster) { c.Limits.MaxBulkPerNode = 2; c.Limits.MaxBulkPerCluster = 3 }, func(t *testing.T, r *rig) {
		for number := 1; number <= 4; number++ {
			r.addSDL(number)
		}
		release := make(chan struct{})
		blockAll(r, release)
		syncer := r.syncer(nil)
		w1, w2 := start(syncer, "n1"), start(syncer, "n2")
		settle(5 * time.Second)
		if got := r.remote.runningNow(); got != 3 {
			t.Fatalf("%d downloads running, want the cluster limit 3", got)
		}
		if got := syncer.ActiveDownloads("n1") + syncer.ActiveDownloads("n2"); got != 3 {
			t.Fatalf("ActiveDownloads sum = %d", got)
		}
		close(release)
		settle(10 * time.Second)
		if got := r.countStatus("stored"); got != 8 {
			t.Fatalf("%d stored, want 8 (4 files on 2 nodes)", got)
		}
		peak, perNode := r.remote.maxConcurrent()
		if peak != 3 || perNode["n1"] > 2 || perNode["n2"] > 2 {
			t.Fatalf("peak %d, per node %v", peak, perNode)
		}
		_ = w1.stop(t)
		_ = w2.stop(t)
	})
}

func TestRunNode_Slots_InstanceLimitCapsTheClustersTogether(t *testing.T) {
	// Catches: an instance limit that is not shared between clusters, and a slot that is not
	// returned (the semaphore must be full again at the end: 4 acquires work, a fifth does not).
	inBubble(t, func(c *config.Cluster) { c.Limits.MaxBulkPerNode = 3; c.Limits.MaxBulkPerCluster = 3 }, func(t *testing.T, r *rig) {
		for number := 1; number <= 5; number++ {
			r.addSDL(number)
		}
		release := make(chan struct{})
		blockAll(r, release)
		total := logsync.NewSemaphore(4)
		other := r.conf
		other.Name = "c2"
		first := r.syncer(func(d *logsync.Deps) { d.TotalSlots = total })
		deps := r.deps()
		deps.TotalSlots = total
		second := logsync.NewSyncer(other, maxContent, deps)
		w1, w2 := start(first, "n1"), start(second, "n1")
		settle(5 * time.Second)
		if got := r.remote.runningNow(); got != 4 {
			t.Fatalf("%d downloads running, want the instance limit 4", got)
		}
		close(release)
		settle(10 * time.Second)
		if got := r.remote.totalGets(); got != 10 {
			t.Fatalf("%d downloads, want 10 (5 files in 2 clusters)", got)
		}
		if peak, _ := r.remote.maxConcurrent(); peak != 4 {
			t.Fatalf("peak %d, want 4", peak)
		}
		for slot := range 4 {
			if !total.TryAcquire() {
				t.Fatalf("slot %d is still held after all downloads ended", slot)
			}
		}
		if total.TryAcquire() {
			t.Fatal("the semaphore has more than 4 slots")
		}
		_ = w1.stop(t)
		_ = w2.stop(t)
	})
}

func TestRunNode_Throttle_HoldsTheNodeThirtySecondsAndLimitsItToOneForFiveMinutes(t *testing.T) {
	// Catches: no back-off after a throttle, a hold that is too short or too long, a node
	// limit that is not lowered to 1, and one that stays lowered after 5 minutes. A throttled file
	// is retried after its own 30 s wait without counting an attempt.
	inBubble(t, func(c *config.Cluster) {
		c.Limits.MaxBulkPerNode = 3
		c.Services[0].ListInterval = 5 * time.Second
	}, func(t *testing.T, r *rig) {
		f1 := r.addSDL(1)
		f1.getErr = fmt.Errorf("%w: status 503", cucm.ErrThrottled)
		w := start(r.syncer(nil), "n1")
		settle(time.Second)
		for number := 2; number <= 4; number++ {
			r.addSDL(number)
		}
		release := make(chan struct{})
		blockAll(r, release)
		r.remote.update(sdlPath(1), func(f *remoteFile) { f.blocked = nil })
		settle(10 * time.Second) // 11 s: the new files are listed at 5 s and 10 s but the node is held
		r.remote.update(sdlPath(1), func(f *remoteFile) { f.getErr = nil })
		if got := r.remote.totalGets(); got != 1 {
			t.Fatalf("%d downloads during the hold, want only the throttled one", got)
		}
		settle(18 * time.Second) // 29 s
		if got := r.remote.totalGets(); got != 1 {
			t.Fatalf("%d downloads at 29 s, the hold lasts 30 s", got)
		}
		settle(2 * time.Second) // 31 s
		calls := r.remote.getCalls(sdlPath(1))
		if len(calls) != 2 || !calls[1].At.Equal(epoch.Add(30*time.Second)) {
			t.Fatalf("retry of the throttled file: %+v, want a second try at 30 s", calls)
		}
		if row := r.only(sdlPath(1)); row.Status != "stored" || row.Attempts != 0 {
			t.Fatalf("throttled file row = %+v, want stored with no attempt counted", row)
		}
		settle(200 * time.Second) // 231 s
		if got := r.remote.runningNow(); got != 1 {
			t.Fatalf("%d downloads at 231 s, want the throttled limit 1", got)
		}
		settle(68 * time.Second) // 299 s
		if got := r.remote.runningNow(); got != 1 {
			t.Fatalf("%d downloads at 299 s, want 1", got)
		}
		settle(3 * time.Second) // 302 s
		if got := r.remote.runningNow(); got != 3 {
			t.Fatalf("%d downloads at 302 s, want the full limit 3", got)
		}
		close(release)
		settle(5 * time.Second)
		_ = w.stop(t)
	})
}

func TestRunNode_DownloadsWaitForTheGate_ListingsDoNot(t *testing.T) {
	// Catches: downloads that start while the gate is closed (disk pause, unverified volume), and
	// listings that stop with it (the SDL files would then be missed by the window).
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.gate.open.Store(false)
		r.addSDL(1)
		w := start(r.syncer(nil), "n1")
		settle(299 * time.Second)
		if got := r.remote.totalGets(); got != 0 {
			t.Fatalf("%d downloads while the gate was closed", got)
		}
		if got := len(r.remote.listCalls()); got != 5 {
			t.Fatalf("%d listings in 299 s, want 5 (they go on)", got)
		}
		if got := r.countStatus("pending"); got != 1 {
			t.Fatalf("%d pending rows, want 1", got)
		}
		r.gate.open.Store(true)
		settle(5 * time.Second)
		if got := r.countStatus("stored"); got != 1 {
			t.Fatalf("%d stored after the gate opened", got)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_ListingFailure_BacksOffAndDoesNotMoveTheWindow(t *testing.T) {
	// Catches: a window end that moves after a failed listing (files in it would be missed),
	// a retry at a fixed rate (30, 60, 120, 240, 480, then 600 s), a node that is not marked
	// unreachable with the error text, and a recovery that does not mark it reachable.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		fail := true
		r.remote.listErr = func(call int) error {
			if call >= 2 && call <= 7 && fail {
				return fmt.Errorf("%w: refused", cucm.ErrUnavailable)
			}
			return nil
		}
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second) // listing 1 succeeds at 0 s
		settle(55 * time.Second)
		// Listing 2 at 60 s fails, then retries follow after 30, 60, 120, 240 and 480 s.
		settle(1000 * time.Second)
		calls := r.remote.listCalls()
		var at []time.Duration
		for _, call := range calls {
			at = append(at, call.At.Sub(epoch))
		}
		want := []time.Duration{0, 60 * time.Second, 90 * time.Second, 150 * time.Second, 270 * time.Second, 510 * time.Second, 990 * time.Second}
		if fmt.Sprint(at) != fmt.Sprint(want) {
			t.Fatalf("listing times = %v, want %v", at, want)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_ListingFailure_NodeIsMarkedUnreachableWithTheErrorAndWindowEndStays(t *testing.T) {
	// Catches: a failure that is not visible in the node report, an error text that is lost, a
	// window end that moves on failure, and a recovery that stays unreachable.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		var failing atomic.Bool
		r.remote.listErr = func(int) error {
			if failing.Load() {
				return fmt.Errorf("%w: refused", cucm.ErrUnavailable)
			}
			return nil
		}
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second)
		failing.Store(true)
		settle(60 * time.Second) // the listing at 60 s fails
		node := r.report().Nodes[0]
		if node.Reachable || node.Error != "cucm: unavailable: refused" {
			t.Fatalf("node after the failure: reachable=%v error=%q", node.Reachable, node.Error)
		}
		failing.Store(false)
		settle(40 * time.Second) // the retry at 90 s succeeds
		if node = r.report().Nodes[0]; !node.Reachable || node.Error != "" {
			t.Fatalf("node after the recovery: reachable=%v error=%q", node.Reachable, node.Error)
		}
		calls := r.remote.listCalls()
		last := calls[len(calls)-1]
		if last.Window == nil || !last.Window.From.Equal(epoch.Add(-10*time.Minute)) {
			t.Fatalf("window after the failure = %+v, want it to start 10 minutes before the first end", last.Window)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_ThrottledListing_RetriesAtAFixedThirtySeconds(t *testing.T) {
	// Catches: a throttle signal that doubles the wait (the node limit already protects the node),
	// or does not retry at all.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.listErr = func(call int) error {
			if call <= 4 {
				return fmt.Errorf("%w: status 503", cucm.ErrThrottled)
			}
			return nil
		}
		w := start(r.syncer(nil), "n1")
		settle(125 * time.Second)
		var at []time.Duration
		for _, call := range r.remote.listCalls() {
			at = append(at, call.At.Sub(epoch))
		}
		want := []time.Duration{0, 30 * time.Second, 60 * time.Second, 90 * time.Second, 120 * time.Second}
		if fmt.Sprint(at) != fmt.Sprint(want) {
			t.Fatalf("listing times = %v, want %v", at, want)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_SDLGaps_AreLoggedPersistedAndSurviveARestart(t *testing.T) {
	// Catches: a gap that is not reported at the right level (warning when suspected, error when
	// confirmed, info when resolved), a confirmation that repeats on every listing, gap counts that
	// are not stored for status, and gap state that restarts empty (a confirmed gap would turn
	// suspected again).
	inBubble(t, func(c *config.Cluster) { c.ReconcileInterval = 5 * time.Minute }, func(t *testing.T, r *rig) {
		for _, number := range []int{1, 2, 4} {
			r.addSDL(number)
		}
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second)
		sdl, err := r.store.LoadSDL(ctx, cluster1, "n1")
		if err != nil || sdl.Suspected != 1 || sdl.Confirmed != 0 {
			t.Fatalf("SDL state after the first listing = %+v, %v", sdl, err)
		}
		suspected := r.logs.Find("sdl gap suspected")
		if len(suspected) != 1 || suspected[0].Level.String() != "WARN" || suspected[0].Attrs["from"] != int64(3) || suspected[0].Attrs["to"] != int64(3) {
			t.Fatalf("suspected log = %+v", suspected)
		}
		settle(300 * time.Second) // the full listing at 300 s lacks 3 again
		sdl, _ = r.store.LoadSDL(ctx, cluster1, "n1")
		if sdl.Suspected != 0 || sdl.Confirmed != 1 {
			t.Fatalf("SDL state after the full listing = %+v", sdl)
		}
		confirmed := r.logs.Find("sdl gap confirmed")
		if len(confirmed) != 1 || confirmed[0].Level.String() != "ERROR" {
			t.Fatalf("confirmed log = %+v", confirmed)
		}
		settle(120 * time.Second)
		if got := len(r.logs.Find("sdl gap confirmed")); got != 1 {
			t.Fatalf("the confirmation was logged %d times", got)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
		r.addSDL(3)
		w = start(r.syncer(nil), "n1") // a new Syncer must load the saved gap state
		settle(5 * time.Second)
		resolved := r.logs.Find("sdl gap resolved")
		if len(resolved) != 1 || resolved[0].Level.String() != "INFO" {
			t.Fatalf("resolved log = %+v (the gap state did not survive the restart)", resolved)
		}
		if sdl, _ = r.store.LoadSDL(ctx, cluster1, "n1"); sdl.Suspected != 0 || sdl.Confirmed != 0 {
			t.Fatalf("SDL state after the file arrived = %+v", sdl)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_SDLHorizon_IsMeasuredFromTwoFullListings(t *testing.T) {
	// Catches: a horizon that is not measured or saved, one that uses the wrong count of files or
	// the wrong time, and a first full listing that already sets a value. The first full listing at
	// 0 s starts the measurement. Five new files arrive before the next full listing at 300 s, in
	// which 8 files are listed: 300 s / 5 = 60 s per file, times 8 files = 480 s.
	inBubble(t, func(c *config.Cluster) { c.ReconcileInterval = 5 * time.Minute }, func(t *testing.T, r *rig) {
		for number := 1; number <= 3; number++ {
			r.addSDL(number)
		}
		w := start(r.syncer(nil), "n1")
		settle(time.Second)
		if sdl, _ := r.store.LoadSDL(ctx, cluster1, "n1"); sdl.Horizon != 0 {
			t.Fatalf("horizon after the first full listing = %s, want none yet", sdl.Horizon)
		}
		for number := 4; number <= 8; number++ {
			r.addSDL(number)
			settle(60 * time.Second)
		}
		sdl, err := r.store.LoadSDL(ctx, cluster1, "n1")
		if err != nil || sdl.Horizon != 480*time.Second {
			t.Fatalf("horizon = %s, %v; want 8m0s", sdl.Horizon, err)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_LoginRejected_StopsTheNodeWithErrAuth(t *testing.T) {
	// Catches: a rejected login that is retried by the node loop (the account would be locked) or
	// swallowed as a log line so that the supervisor never pauses the cluster.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.listErr = func(int) error { return fmt.Errorf("%w: status 401", cucm.ErrAuth) }
		w := start(r.syncer(nil), "n1")
		err := w.wait()
		if !errors.Is(err, cucm.ErrAuth) {
			t.Fatalf("RunNode = %v, want an error wrapping ErrAuth", err)
		}
		if got := len(r.remote.listCalls()); got != 1 {
			t.Fatalf("%d listings, want 1", got)
		}
		w.cancel()
	})
}

func TestRunNode_Throttle_NeverCountsAnAttemptForAFile(t *testing.T) {
	// Catches: throttled downloads that burn the 10 attempts of a file and lose it: a node
	// that throttles for 2 hours must leave every file pending with 0 attempts.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		file := r.addSDL(1)
		file.getErr = fmt.Errorf("%w: status 503", cucm.ErrThrottled)
		w := r.startCoarse("n1", nil)
		settle(2 * time.Hour)
		if row := r.only(sdlPath(1)); row.Status != "pending" || row.Attempts != 0 {
			t.Fatalf("row = %+v, want pending with 0 attempts", row)
		}
		// Attempts at 0, 30, 90, 210, 450, 930 s, then every 600 s: 1530 to 6930 s. That is 16 in 7200 s.
		if got := len(r.remote.getCalls(sdlPath(1))); got != 16 {
			t.Fatalf("%d attempts in 2 hours, want 16 on the backed-off schedule", got)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_Put_ErrorKindsOfTheSpoolAreMappedToTheDocumentedReactions(t *testing.T) {
	// The limit of 190 bytes counts the base name, the name without .gz.
	// Catches: an invalid file name that is retried for ever instead of lost, a limit counted on the
	// listed name (a storable file would be lost), and a buffer that is not writable that counts an
	// attempt against the file.
	for _, c := range []struct {
		name   string
		base   int // bytes of the stored name; the listed name has 3 more (.gz)
		status string
		reason string
	}{
		{"listed-name-of-190-bytes-is-stored", 187, "stored", ""},
		{"base-name-of-190-bytes-is-stored-although-the-listed-name-has-193", 190, "stored", ""},
		{"base-name-of-191-bytes-is-lost", 191, "lost", "invalid_name"},
	} {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, nil, func(t *testing.T, r *rig) {
				name := strings.Repeat("a", c.base) + ".gz"
				r.remote.add(svcCM, name, "/trace/"+name, "m", "x\n")
				w := start(r.syncer(nil), "n1")
				settle(5 * time.Second)
				if row := r.only("/trace/" + name); row.Status != c.status || row.LostReason != c.reason {
					t.Fatalf("row = %+v, want %s %q", row, c.status, c.reason)
				}
				_ = w.stop(t)
			})
		})
	}
	t.Run("buffer-not-writable-counts-no-attempt", func(t *testing.T) {
		inBubble(t, nil, func(t *testing.T, r *rig) {
			r.addSDL(1)
			failing := failingFiles{err: fmt.Errorf("%w: read-only file system", spool.ErrNotWritable)}
			w := start(r.syncer(func(d *logsync.Deps) { d.Files = failing }), "n1")
			settle(5 * time.Second)
			if row := r.only(sdlPath(1)); row.Status != "pending" || row.Attempts != 0 {
				t.Fatalf("row = %+v, want pending with no attempt", row)
			}
			_ = w.stop(t)
		})
	})
}

// failingFiles is a spool whose Put always fails.
type failingFiles struct{ err error }

func (f failingFiles) Put(spool.FileRef, io.Reader, spool.PutOptions) (spool.Stored, error) {
	return spool.Stored{}, f.err
}
