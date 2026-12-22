package logsync_test

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// Buffer contract 6, section 3: the buffer holds no file of 0 bytes. A version whose content is empty
// (a plain file of 0 bytes, a valid gzip of nothing) is not stored. It is recorded as handled: status
// ingested, node counter empty, an INFO line, no file and no day folder. These tests run the whole
// stack: fake node, real spool and real state.

const emptyInfo = "empty file not stored"

// nodeOf returns the report of c1/n1.
func nodeOf(r *rig) state.NodeReport {
	r.t.Helper()
	for _, node := range r.report().Nodes {
		if node.Cluster == cluster1 && node.Node == "n1" {
			return node
		}
	}
	r.t.Fatal("node c1/n1 is not in the report")
	return state.NodeReport{}
}

// logsEntries lists every file and folder below logs/ and .tmp/, so that a day folder made for
// nothing shows.
func logsEntries(r *rig) []string {
	r.t.Helper()
	var found []string
	for _, area := range []string{"logs", ".tmp"} {
		base := filepath.Join(r.data, area)
		_ = filepath.WalkDir(base, func(path string, _ fs.DirEntry, err error) error {
			if err == nil && path != base {
				relative, _ := filepath.Rel(r.data, path)
				found = append(found, filepath.ToSlash(relative))
			}
			return nil
		})
	}
	return found
}

// requireHandledAsEmpty checks what every empty version leaves behind: the row, the counters, the
// buffer and the log. wantSourceBytes is the number of transferred bytes.
func requireHandledAsEmpty(t *testing.T, r *rig, path string, wantSourceBytes int64) {
	t.Helper()
	if got := r.only(path); got != (row{Status: "ingested"}) {
		t.Fatalf("row = %+v, want ingested with 0 attempts, no lost reason and no path", got)
	}
	if got := logsEntries(r); len(got) != 0 {
		t.Fatalf("logs/ and .tmp/ hold %v, want nothing, not even a folder", got)
	}
	node := nodeOf(r)
	if node.Empty.Files != 1 || node.Empty.Bytes != 0 || node.Ingested.Files != 1 || node.Ingested.Bytes != 0 ||
		node.Stored.Files != 0 || node.Downloads.Files != 1 || node.Downloads.Bytes != 0 {
		t.Fatalf("node counters: empty %+v ingested %+v stored %+v downloads %+v; want empty 1/0, ingested 1/0, stored 0, downloads 1/0",
			node.Empty, node.Ingested, node.Stored, node.Downloads)
	}
	for _, c := range r.report().Clusters {
		if c.Cluster == cluster1 && (c.Ingested != 1 || c.Stored != 0 || c.Pending != 0 || c.Failed != 0) {
			t.Fatalf("cluster = %+v, want 1 ingested and nothing else", c)
		}
	}
	infos := r.logs.Find(emptyInfo)
	if len(infos) != 1 || infos[0].Level != slog.LevelInfo || fmt.Sprint(infos[0].Attrs["source_bytes"]) != fmt.Sprint(wantSourceBytes) {
		t.Fatalf("log = %+v, want one INFO with source_bytes %d", infos, wantSourceBytes)
	}
	for _, level := range []slog.Level{slog.LevelWarn, slog.LevelError} {
		if got := r.logs.AtLevel(level); len(got) != 0 {
			t.Fatalf("records at %v: %+v, want none (no SDL head warning and no folder warning for a file that is not stored)", level, got)
		}
	}
}

func TestRunNode_EmptyVersion_IsRecordedAsHandledStoresNoFileAndIsNotFetchedAgain(t *testing.T) {
	// Three kinds of empty content go through the bulk lane: a valid gzip of nothing, two such
	// members, and a plain file of 0 bytes. The SDL names would draw the head warning if they were
	// stored without a stamp, so the empty one must skip that check. Over 16 minutes (several
	// listings and a full reconcile) the file is fetched once. Catches: a stored empty file (contract
	// 5 behaviour: it would be evicted unread, because a filestream reader never reads it), a status
	// that stays pending, a day folder, a missing or a wrong counter, a missing INFO line, a warning
	// for a file that does not exist, and a refetch at every listing.
	emptyGzip := gz("")
	cases := []struct {
		name    string
		listed  func(r *rig) string // adds the file and returns its path
		settle  time.Duration
		sources int64
	}{
		{"gzip-of-nothing", func(r *rig) string {
			r.remote.addBytes(svcCM, sdlName(1), sdlPath(1), "d1", emptyGzip)
			return sdlPath(1)
		}, 16 * time.Minute, int64(len(emptyGzip))},
		{"two-empty-gzip-members", func(r *rig) string {
			r.remote.addBytes(svcCM, sdlName(1), sdlPath(1), "d1", append(gz(""), gz("")...))
			return sdlPath(1)
		}, 16 * time.Minute, int64(2 * len(emptyGzip))},
		{"plain-file-of-zero-bytes", func(r *rig) string {
			r.remote.addBytes(svcCM, "empty.txt", "/trace/empty.txt", "m1", []byte{})
			return "/trace/empty.txt"
		}, 16 * time.Minute, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, nil, func(t *testing.T, r *rig) {
				path := c.listed(r)
				w := r.startCoarse("n1", nil)
				settle(c.settle)
				requireHandledAsEmpty(t, r, path, c.sources)
				if got := len(r.remote.getCalls(path)); got != 1 {
					t.Fatalf("%d downloads in %v, want 1: the version is handled", got, c.settle)
				}
				if got := len(r.remote.listCalls()); got < 10 {
					t.Fatalf("test bug: only %d listings, the file was not relisted", got)
				}
				_ = w.stop(t)
			})
		})
	}
}

func TestRunNode_NewContentUnderThePathOfAnEmptyVersion_IsStoredNormally(t *testing.T) {
	// The first version was empty and is handled. The next version of the same path has content. It
	// is a new row and is stored under the plain name: an empty version recorded no path, so nothing
	// blocks it. Catches: an empty row that makes the path look taken (RecordsOtherContent over a row
	// with rel_path NULL) or that supersedes or hides the next version.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.addBytes(svcCM, sdlName(1), sdlPath(1), "d1", gz(""))
		w := start(r.syncer(nil), "n1")
		settle(10 * time.Second)
		if got := r.rows(sdlPath(1)); len(got) != 1 || got[0].Status != "ingested" {
			t.Fatalf("rows = %+v, want one ingested", got)
		}
		packed := gz("content 1\n")
		r.remote.update(sdlPath(1), func(f *remoteFile) {
			f.content, f.entry.ModifiedDate, f.entry.Size = packed, "d2", int64(len(packed))
		})
		settle(90 * time.Second)
		rows := r.rows(sdlPath(1))
		if len(rows) != 2 || rows[0].Status != "ingested" || rows[1].Status != "stored" || rows[1].RelPath != "logs/c1/n1/CiscoCallManager/2000-01-01/SDL001_100_000001.txt" {
			t.Fatalf("rows = %+v, want the empty one ingested and the new one stored as SDL001_100_000001.txt", rows)
		}
		if got := string(readStored(t, r, rows[1].RelPath)); got != "content 1\n" {
			t.Fatalf("stored file = %q", got)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_EmptyContentWithAWrongListedSize_IsAnAttemptNotAnEmptyVersion(t *testing.T) {
	// CUCM lists 5 bytes and the download delivers none. That is a cut transfer, not an empty file:
	// one failed attempt, nothing recorded as handled. Catches: the empty check that runs before the
	// size check (the version would be handled and its real content never fetched).
	inBubble(t, nil, func(t *testing.T, r *rig) {
		file := r.remote.addBytes(svcCM, "short.txt", "/trace/short.txt", "m1", []byte{})
		file.entry.Size = 5
		w := start(r.syncer(nil), "n1")
		settle(90 * time.Second) // the second listing at 60 s starts the try; the next one is due at 120 s
		row := r.only("/trace/short.txt")
		if row.Status != "failed" || row.Attempts != 1 {
			t.Fatalf("row = %+v, want failed with 1 attempt", row)
		}
		if node := nodeOf(r); node.Empty.Files != 0 || node.Ingested.Files != 0 {
			t.Fatalf("node counters empty %+v ingested %+v, want none", node.Empty, node.Ingested)
		}
		if got := r.logs.Find(emptyInfo); len(got) != 0 {
			t.Fatalf("log = %+v, want no empty-file record", got)
		}
		_ = w.stop(t)
	})
}

// failingEmpty fails MarkEmpty as long as the flag is set.
type failingEmpty struct {
	logsync.Store
	fail *atomic.Bool
}

func (f failingEmpty) MarkEmpty(ctx context.Context, key state.FileKey, now time.Time) error {
	if f.fail.Load() {
		return errDisk
	}
	return f.Store.MarkEmpty(ctx, key, now)
}

func TestRunNode_MarkEmptyFails_FileIsDeferredAndNodeHeldThenRecordedOnce(t *testing.T) {
	// The same failure handling as for MarkStored. The empty file costs a download per try, so it must
	// not be fetched at poll speed: tries come at 0, 30, 90, 210 and 450 s (five in the first 500 s),
	// the row stays pending with no attempt, and the failure is logged each time. When the database
	// works again, the next try (at 930 s) records the version once. Catches: a record failure that
	// is ignored (the version would be fetched for ever), one that counts an attempt, a refetch loop,
	// and a counter that is raised twice.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.addBytes(svcCM, sdlName(1), sdlPath(1), "d1", gz(""))
		var fail atomic.Bool
		fail.Store(true)
		w := start(r.syncer(func(d *logsync.Deps) { d.Store = failingEmpty{Store: d.Store, fail: &fail} }), "n1")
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
			t.Fatalf("row = %+v while MarkEmpty fails, want it untouched", row)
		}
		if got := len(r.logs.Find("stored file not recorded")); got != 5 {
			t.Fatalf("failure logged %d times, want 5", got)
		}
		fail.Store(false)
		settle(440 * time.Second)
		requireRecordedOnce(t, r)
		_ = w.stop(t)
	})
}

// requireRecordedOnce checks the row and the counters after a record that needed several tries.
func requireRecordedOnce(t *testing.T, r *rig) {
	t.Helper()
	if got := r.only(sdlPath(1)); got != (row{Status: "ingested"}) {
		t.Fatalf("row after recovery = %+v, want ingested", got)
	}
	if node := nodeOf(r); node.Empty.Files != 1 || node.Ingested.Files != 1 {
		t.Fatalf("node counters empty %+v ingested %+v, want 1 and 1", node.Empty, node.Ingested)
	}
	if got := logsEntries(r); len(got) != 0 {
		t.Fatalf("logs/ and .tmp/ hold %v, want nothing", got)
	}
}

func TestLive_AbsorbedClosedCallLogOfNoContent_IsRecordedAsEmptyAndStoresNoFile(t *testing.T) {
	// The store of an absorbed call log runs the same code as the bulk lane. The active file is empty
	// and CUCM closes it: the closed gz decodes to nothing, so no file lands in logs/ and the closed
	// row is recorded as handled (MarkEmpty, never MarkStored). Catches: a store path that does not
	// pass SkipEmpty (an empty call log in logs/), and one that does not call MarkEmpty (the row would
	// stay pending and be fetched again by the bulk lane).
	inBubble(t, nil, func(t *testing.T, r *rig) {
		counter := &markCounter{}
		r.addActive("")
		w := r.startCoarse("n1", r.closedDeps(nil, counter))
		settle(5 * time.Second)
		r.closeCallLog()
		settle(70 * time.Second)
		if got := r.only(closedLog); got != (row{Status: "ingested"}) {
			t.Fatalf("row = %+v, want ingested without a path", got)
		}
		for _, name := range r.filesOnDisk() {
			if len(name) > 5 && name[:5] == "logs/" {
				t.Fatalf("file %s in logs/, want none", name)
			}
		}
		if got := counter.count(); got != 0 {
			t.Fatalf("MarkStored ran %d times for the closed call log, want 0", got)
		}
		if node := nodeOf(r); node.Empty.Files != 1 {
			t.Fatalf("empty counter = %+v, want 1", node.Empty)
		}
		if got := len(r.remote.getCalls(closedLog)); got != 1 {
			t.Fatalf("%d fetches of the closed file, want 1 (the live lane fetched it)", got)
		}
		settle(40 * time.Minute) // the bulk lane must find nothing to do
		if got := len(r.remote.getCalls(closedLog)); got != 1 {
			t.Fatalf("%d fetches of the closed file after 40 minutes, want still 1", got)
		}
		_ = w.stop(t)
	})
}
