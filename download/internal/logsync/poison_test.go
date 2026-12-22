package logsync_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

var errBroken = fmt.Errorf("%w: connection reset", cucm.ErrUnavailable)

func TestRunNode_PoisonHeadFile_DoesNotBlockTheEightGoodFilesBehindIt(t *testing.T) {
	// Catches: a head-of-line block. A file whose transfer always breaks counts no attempt, so it
	// stays first in the queue for ever. With one download slot per node, the query limit must grow
	// by the deferred files, or none of the 8 good files is ever fetched.
	inBubble(t, func(c *config.Cluster) { c.Limits.MaxBulkPerNode = 1 }, func(t *testing.T, r *rig) {
		poison := r.addSDL(1)
		poison.failRead = errBroken
		for number := 2; number <= 9; number++ {
			r.addSDL(number)
		}
		w := start(r.syncer(nil), "n1")
		settle(20 * time.Second) // well inside the first deferral of 30 s
		if got := r.countStatus("stored"); got != 8 {
			t.Fatalf("%d good files stored within 20 s, want 8", got)
		}
		if row := r.only(sdlPath(1)); row.Status != "pending" || row.Attempts != 0 {
			t.Fatalf("poison row = %+v, want pending with 0 attempts", row)
		}
		if got := len(r.remote.getCalls(sdlPath(1))); got != 1 {
			t.Fatalf("the poison file was tried %d times in 20 s, want 1", got)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_PoisonFile_DeferralGrowsAndIsCappedAtTenMinutes(t *testing.T) {
	// Catches: a retry at a fixed rate (a hot loop on a broken file), a growth that never stops, a
	// cap above 10 minutes, and a wait that does not double (30, 60, 120, 240, 480, 600, 600 s).
	// Attempts therefore happen at 0, 30, 90, 210, 450, 930, 1530 and 2130 s.
	inBubble(t, func(c *config.Cluster) { c.Limits.MaxBulkPerNode = 1 }, func(t *testing.T, r *rig) {
		r.addSDL(1).failRead = errBroken
		w := start(r.syncer(nil), "n1")
		settle(2200 * time.Second)
		var got []time.Duration
		for _, call := range r.remote.getCalls(sdlPath(1)) {
			got = append(got, call.At.Sub(epoch))
		}
		want := []time.Duration{0, 30 * time.Second, 90 * time.Second, 210 * time.Second, 450 * time.Second,
			930 * time.Second, 1530 * time.Second, 2130 * time.Second}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("attempt times = %v\nwant %v", got, want)
		}
		if row := r.only(sdlPath(1)); row.Attempts != 0 || row.Status != "pending" {
			t.Fatalf("row = %+v: a transfer failure must never count an attempt", row)
		}
		if got := r.report().Nodes[0].Failed.Files; got != 0 {
			t.Fatalf("failed attempts counter = %d, want 0", got)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_FileDeferredForADay_IsReportedAtErrorLevelExactlyOnce(t *testing.T) {
	// Catches: a stuck file nobody sees, and a report that repeats at every retry (a log flood).
	// The poll interval is one minute to keep the run short. Nothing is reported before 24 hours.
	inBubble(t, func(c *config.Cluster) { c.Services[0].ListInterval = 24 * time.Hour }, func(t *testing.T, r *rig) {
		r.addSDL(1).failRead = errBroken
		w := start(r.syncer(func(d *logsync.Deps) { d.PollInterval = time.Minute }), "n1")
		settle(23*time.Hour + 59*time.Minute)
		if got := r.logs.Find("file deferred without success for a long time"); len(got) != 0 {
			t.Fatalf("reported %d times before 24 hours", len(got))
		}
		settle(2*time.Hour + time.Minute)
		reports := r.logs.Find("file deferred without success for a long time")
		if len(reports) != 1 {
			t.Fatalf("reported %d times after 26 hours, want exactly 1", len(reports))
		}
		report := reports[0]
		if report.Level.String() != "ERROR" || report.Attrs["path"] != sdlPath(1) || report.Attrs["node"] != "n1" {
			t.Fatalf("report = %+v", report)
		}
		if strikes, ok := report.Attrs["strikes"].(int64); !ok || strikes < 100 {
			t.Fatalf("strikes = %v", report.Attrs["strikes"])
		}
		_ = w.stop(t)
	})
}

func TestRunNode_QueryLimit_CountsFilesInFlightSoTheyCannotBlockTheQueue(t *testing.T) {
	// Catches: a query limit of only the free slots. One file waits for a slow node in flight and is
	// still the head of the queue (a running download stays pending), so with limit 1 the query
	// would return only that file and the three behind it would never start.
	inBubble(t, func(c *config.Cluster) { c.Limits.MaxBulkPerNode = 2 }, func(t *testing.T, r *rig) {
		slow := r.addSDL(1)
		slow.blocked = make(chan struct{})
		for number := 2; number <= 4; number++ {
			r.addSDL(number)
		}
		w := start(r.syncer(nil), "n1")
		settle(10 * time.Second)
		if got := r.countStatus("stored"); got != 3 {
			t.Fatalf("%d files stored while the head file is in flight, want 3", got)
		}
		if got := r.remote.runningNow(); got != 1 {
			t.Fatalf("%d downloads running, want only the slow one", got)
		}
		close(slow.blocked)
		settle(5 * time.Second)
		if got := r.countStatus("stored"); got != 4 {
			t.Fatalf("%d stored after the slow file finished", got)
		}
		_ = w.stop(t)
	})
}

// flakyStore fails the bookkeeping calls that a test switches on.
type flakyStore struct {
	logsync.Store
	failStored, failFailed, failLost *atomic.Bool
}

var errDisk = errors.New("disk I/O error")

func (s flakyStore) MarkStored(c context.Context, key state.FileKey, info state.StoredInfo, now time.Time) error {
	if s.failStored.Load() {
		return errDisk
	}
	return s.Store.MarkStored(c, key, info, now)
}

func (s flakyStore) MarkFailed(c context.Context, key state.FileKey, cause error, now time.Time) (state.Status, error) {
	if s.failFailed.Load() {
		return "", errDisk
	}
	return s.Store.MarkFailed(c, key, cause, now)
}

func (s flakyStore) MarkLost(c context.Context, key state.FileKey, reason string, now time.Time) error {
	if s.failLost.Load() {
		return errDisk
	}
	return s.Store.MarkLost(c, key, reason, now)
}

func TestRunNode_BookkeepingFails_FileIsDeferredAndNodeHeldNeverARefetchLoop(t *testing.T) {
	// Catches: a failed MarkStored, MarkFailed or MarkLost that makes the dispatcher fetch the same
	// file again at once, at poll speed (a refetch loop). The file is deferred 30, 60, 120, 240 and
	// 480 s, so tries come at 0, 30, 90, 210, 450 and 930 s: five in the first 500 s. When the
	// store works again, the next try succeeds and records the real result, and a stored file is
	// found again by Put, so no second copy appears.
	cases := []struct {
		name    string
		prepare func(f *remoteFile)
		fail    func(s *flakyStore, on bool)
		row     row
		logMsg  string
	}{
		{"mark-stored", func(*remoteFile) {}, func(s *flakyStore, on bool) { s.failStored.Store(on) },
			row{Status: "stored"}, "stored file not recorded"},
		{"mark-failed", func(f *remoteFile) { f.getErr = fmt.Errorf("%w: odd", cucm.ErrProtocol) }, func(s *flakyStore, on bool) { s.failFailed.Store(on) },
			row{Status: "failed", Attempts: 1}, "failed attempt not recorded"},
		{"mark-lost", func(f *remoteFile) { f.getErr = fmt.Errorf("%w: gone", cucm.ErrFileGone) }, func(s *flakyStore, on bool) { s.failLost.Store(on) },
			row{Status: "lost", LostReason: "file_gone"}, "file not marked lost"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, nil, func(t *testing.T, r *rig) {
				c.prepare(r.addSDL(1))
				var flags [3]atomic.Bool
				store := flakyStore{failStored: &flags[0], failFailed: &flags[1], failLost: &flags[2]}
				c.fail(&store, true)
				w := start(r.syncer(func(d *logsync.Deps) { store.Store = d.Store; d.Store = store }), "n1")
				settle(500 * time.Second)
				var at []time.Duration
				for _, call := range r.remote.getCalls(sdlPath(1)) {
					at = append(at, call.At.Sub(epoch))
				}
				want := []time.Duration{0, 30 * time.Second, 90 * time.Second, 210 * time.Second, 450 * time.Second}
				if fmt.Sprint(at) != fmt.Sprint(want) {
					t.Fatalf("attempt times = %v, want %v", at, want)
				}
				if row := r.only(sdlPath(1)); row.Status != "pending" || row.Attempts != 0 {
					t.Fatalf("row = %+v while the store fails, want it untouched", row)
				}
				if got := len(r.logs.Find(c.logMsg)); got != 5 {
					t.Fatalf("%q logged %d times, want 5", c.logMsg, got)
				}
				c.fail(&store, false)
				settle(440 * time.Second) // the next try is at 930 s, the following one at 990 s
				got := r.only(sdlPath(1))
				got.RelPath = ""
				if got != c.row {
					t.Fatalf("row after recovery = %+v, want %+v", got, c.row)
				}
				if c.row.Status == "stored" {
					if disk := r.filesOnDisk(); len(disk) != 1 {
						t.Fatalf("files on disk = %v, want one (the repeat must reuse the stored file)", disk)
					}
				}
				_ = w.stop(t)
			})
		})
	}
}

// cancellingFiles cancels the worker once a file is completely stored.
type cancellingFiles struct {
	logsync.Files
	cancel func()
}

func (f cancellingFiles) Put(ref spool.FileRef, src io.Reader, o spool.PutOptions) (spool.Stored, error) {
	stored, err := f.Files.Put(ref, src, o)
	f.cancel()
	return stored, err
}

func TestRunNode_CancelledAfterASuccessfulPut_StillRecordsTheFile(t *testing.T) {
	// Catches: a shutdown between Put and MarkStored that leaves a visible file without a row. The
	// record runs without the cancelled context, within a time limit.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		file := r.addSDL(1)
		workerCtx, cancel := context.WithCancel(ctx)
		syncer := r.syncer(func(d *logsync.Deps) { d.Files = cancellingFiles{Files: d.Files, cancel: cancel} })
		done := make(chan error, 1)
		go func() { done <- syncer.RunNode(workerCtx, cucm.Node{Name: "n1"}) }()
		if err := <-done; err != nil {
			t.Fatalf("RunNode = %v, want nil after the cancellation", err)
		}
		row := r.only(sdlPath(1))
		if row.Status != "stored" || row.RelPath == "" || string(readStored(t, r, row.RelPath)) != file.text {
			t.Fatalf("row = %+v, want stored with the file on disk", row)
		}
		if node := r.report().Nodes[0]; node.Downloads.Files != 1 || node.Stored.Files != 1 {
			t.Fatalf("node counters = %+v", node)
		}
	})
}

func TestActiveDownloads_AcrossAWorkerRestart_CountsEachRunningDownloadOnce(t *testing.T) {
	// Catches: a counter that is kept twice or per worker, so that a restarted worker starts from a
	// different number than the syncer reports (a leaked or negative count).
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addSDL(1).blocked = make(chan struct{})
		syncer := r.syncer(nil)
		first := start(syncer, "n1")
		settle(5 * time.Second)
		if got := syncer.ActiveDownloads("n1"); got != 1 {
			t.Fatalf("ActiveDownloads = %d with one download running, want 1", got)
		}
		if err := first.stop(t); err != nil {
			t.Fatalf("RunNode = %v", err)
		}
		if got := syncer.ActiveDownloads("n1"); got != 0 {
			t.Fatalf("ActiveDownloads = %d after the worker stopped, want 0", got)
		}
		second := start(syncer, "n1")
		settle(5 * time.Second)
		if got := syncer.ActiveDownloads("n1"); got != 1 {
			t.Fatalf("ActiveDownloads = %d after the restart, want 1", got)
		}
		_ = second.stop(t)
		if got := syncer.ActiveDownloads("n1"); got != 0 {
			t.Fatalf("ActiveDownloads = %d after the second stop, want 0", got)
		}
	})
}

func TestRunNode_CancelledDuringTheTransfer_LeavesNothingAndTheRowPending(t *testing.T) {
	// Catches: a shutdown that is booked as a failed attempt (a restart would lose files one by
	// one) or that leaves a partial file behind.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		file := r.addSDL(1)
		file.blocked = make(chan struct{})
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second)
		if r.remote.runningNow() != 1 {
			t.Fatal("the download did not start")
		}
		if err := w.stop(t); err != nil {
			t.Fatalf("RunNode = %v", err)
		}
		if row := r.only(sdlPath(1)); row.Status != "pending" || row.Attempts != 0 {
			t.Fatalf("row = %+v, want pending with no attempt", row)
		}
		if disk := r.filesOnDisk(); len(disk) != 0 {
			t.Fatalf("files on disk = %v", disk)
		}
		if got := r.remote.runningNow(); got != 0 {
			t.Fatalf("%d downloads still running after RunNode returned", got)
		}
	})
}

func TestRunNode_PanicInADownload_IsLoggedSlotsAreReleasedOnceAndOtherNodesGoOn(t *testing.T) {
	// Catches: a panic that ends the process or the node loop, a slot that is not released (the
	// semaphore would shrink with every crash), a slot released twice (the second release blocks the
	// worker, which the bubble reports as a deadlock), a crashed file that is lost or counted as a
	// failed attempt, and a fault on one node that stops another node. Node n1 panics on the first
	// file and n2 downloads it normally.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		total := logsync.NewSemaphore(3)
		r.addSDL(1).panicOn = "n1"
		for number := 2; number <= 4; number++ {
			r.addSDL(number)
		}
		syncer := r.syncer(func(d *logsync.Deps) { d.TotalSlots = total })
		w1, w2 := start(syncer, "n1"), start(syncer, "n2")
		settle(20 * time.Second)
		crashes := r.logs.Find("download crashed")
		if len(crashes) != 1 || crashes[0].Level.String() != "ERROR" || crashes[0].Attrs["node"] != "n1" ||
			crashes[0].Attrs["panic"] != "remote exploded in GetOneFile" {
			t.Fatalf("crash log = %+v", crashes)
		}
		if stack := fmt.Sprint(crashes[0].Attrs["stack"]); !strings.Contains(stack, "goroutine") || !strings.Contains(stack, "GetOneFile") {
			t.Fatalf("crash log has no stack of the panic: %q", stack)
		}
		if got := syncer.ActiveDownloads("n1"); got != 0 {
			t.Fatalf("ActiveDownloads(n1) = %d after the crash", got)
		}
		for slot := range 3 {
			if !total.TryAcquire() {
				t.Fatalf("slot %d was never released", slot)
			}
		}
		if total.TryAcquire() {
			t.Fatal("more than 3 slots: a slot was released twice")
		}
		for range 3 {
			total.Release()
		}
		settle(40 * time.Second) // the hold of 30 s is over, n1 goes on with the other files
		byNode := map[string]int64{}
		for _, node := range r.report().Nodes {
			if node.Cluster != cluster1 {
				continue
			}
			byNode[node.Node] = node.Stored.Files
		}
		if byNode["n1"] != 3 || byNode["n2"] != 4 {
			t.Fatalf("stored per node = %v, want n1 3 (all but the crashing file) and n2 4", byNode)
		}
		rows := r.rows(sdlPath(1))
		if len(rows) != 2 {
			t.Fatalf("rows of the crashing file = %+v, want one per node", rows)
		}
		for _, item := range rows {
			if item.Attempts != 0 || item.Status == "lost" {
				t.Fatalf("a crash must not count an attempt or lose the file: %+v", rows)
			}
		}
		_ = w1.stop(t)
		_ = w2.stop(t)
	})
}

// discoverFailingStore fails Discover while failures is above zero.
type discoverFailingStore struct {
	logsync.Store
	failures *atomic.Int32
}

func (s discoverFailingStore) Discover(c context.Context, files []state.DiscoveredFile, full bool, now time.Time) (state.DiscoverResult, error) {
	if s.failures.Load() > 0 {
		s.failures.Add(-1)
		return state.DiscoverResult{}, errDisk
	}
	return s.Store.Discover(c, files, full, now)
}

func TestRunNode_DatabaseFailsDuringAListing_IsLoggedRetriedWithBackoffAndLosesNothing(t *testing.T) {
	// Catches: a database error that ends the node worker, one that is retried at a fixed rate,
	// one that advances the window (the files of that window would never be listed), and a listing
	// that is not recorded. Discover fails twice: listings at 0, 30 and 90 s, then it works.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		var failures atomic.Int32
		failures.Store(2)
		r.addSDL(1)
		w := start(r.syncer(func(d *logsync.Deps) { d.Store = discoverFailingStore{Store: d.Store, failures: &failures} }), "n1")
		settle(100 * time.Second)
		var at []time.Duration
		for _, call := range r.remote.listCalls() {
			at = append(at, call.At.Sub(epoch))
		}
		if fmt.Sprint(at[:3]) != fmt.Sprint([]time.Duration{0, 30 * time.Second, 90 * time.Second}) {
			t.Fatalf("listings at %v, want 0, 30 s, 90 s first", at)
		}
		logs := r.logs.Find("state update failed")
		if len(logs) != 2 || logs[0].Level.String() != "ERROR" || logs[0].Attrs["step"] != "discover" {
			t.Fatalf("logs = %+v", logs)
		}
		if row := r.only(sdlPath(1)); row.Status != "stored" {
			t.Fatalf("row = %+v after the database recovered", row)
		}
		// Every listing before the success was a full one, because none was recorded.
		for index, call := range r.remote.listCalls()[:3] {
			if call.Window != nil {
				t.Fatalf("listing %d had a window although no listing was recorded", index)
			}
		}
		_ = w.stop(t)
	})
}
