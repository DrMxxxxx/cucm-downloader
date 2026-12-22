package logsync_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
)

// Buffer contract 6, section 2.2: the producer never stores other content under a stored path that it
// still records, even after a reader deleted the file there. These tests run the whole stack with the
// real state and the real spool. catalina.out of Cisco Tomcat is a plain file (live_include is not
// set), so the bulk lane stores it after two identical listings.

const (
	catalinaPath  = tomcatDir + "catalina.out"
	catalinaStore = "logs/c1/n1/CiscoTomcat/2000-01-01/catalina.out"
	catalinaOne   = "first content\n"
	catalinaTwo   = "second content, other bytes\n"
)

// withPlainTomcat adds Cisco Tomcat without live files, so catalina.out is a bulk file.
func withPlainTomcat(c *config.Cluster) {
	c.Services = append(c.Services, config.Service{Name: svcTC, ListInterval: 60 * time.Second, Priority: 3})
}

// catalinaSuffixed is the stored path of a later version: catalina~<first 8 hex digits of the SHA-256
// of the new content>.out. The hash comes from crypto/sha256 in the test, never from the code.
func catalinaSuffixed(content string) string {
	return "logs/c1/n1/CiscoTomcat/2000-01-01/catalina~" + sha256Hex(content)[:8] + ".out"
}

// newCatalina puts a version of catalina.out on the node.
func newCatalina(r *rig, modified, content string) {
	r.remote.addBytes(svcTC, "catalina.out", catalinaPath, modified, []byte(content))
}

// readerDeletes stands for the reader: it deletes the file and the sweep marks the row ingested.
func readerDeletes(t *testing.T, r *rig, rel string) {
	t.Helper()
	page, err := r.store.StoredPage(ctx, 0, 10)
	if err != nil || len(page) != 1 || page[0].RelPath != rel {
		t.Fatalf("StoredPage = %+v, %v; want the one stored row %s", page, err, rel)
	}
	if err := os.Remove(filepath.Join(r.data, filepath.FromSlash(rel))); err != nil {
		t.Fatal(err)
	}
	if err := r.store.MarkIngested(ctx, page[0].ID, time.Now()); err != nil {
		t.Fatal(err)
	}
}

func TestRunNode_OtherContentAfterTheReaderDeletedThePath_GetsTheSuffixNameNotThePlainName(t *testing.T) {
	// Version 1 of catalina.out is stored, the reader deletes it, the row is ingested and kept (14
	// days). Version 2 has other bytes: it must not take catalina.out again (B19). Catches: the plain
	// name used for other content after the delete freed it (a reader with path identity would read
	// the new file from the offset of the old one), and a row of version 1 that loses its path.
	inBubble(t, withPlainTomcat, func(t *testing.T, r *rig) {
		newCatalina(r, "m1", catalinaOne)
		w := start(r.syncer(nil), "n1")
		settle(3 * time.Minute)
		rows := r.rows(catalinaPath)
		if len(rows) != 1 || rows[0].Status != "stored" || rows[0].RelPath != catalinaStore {
			t.Fatalf("rows = %+v, want version 1 stored as %s", rows, catalinaStore)
		}
		readerDeletes(t, r, catalinaStore)

		newCatalina(r, "m2", catalinaTwo)
		settle(3 * time.Minute)
		rows = r.rows(catalinaPath)
		wantTwo := catalinaSuffixed(catalinaTwo)
		if len(rows) != 2 || rows[0].Status != "ingested" || rows[0].RelPath != catalinaStore || rows[1].Status != "stored" || rows[1].RelPath != wantTwo {
			t.Fatalf("rows = %+v, want [ingested %s] and [stored %s]", rows, catalinaStore, wantTwo)
		}
		if disk := r.filesOnDisk(); len(disk) != 1 || disk[0] != wantTwo {
			t.Fatalf("files on disk = %v, want only %s: the plain name must stay unused", disk, wantTwo)
		}
		if got := string(readStored(t, r, wantTwo)); got != catalinaTwo {
			t.Fatalf("stored file = %q", got)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_SameBytesAfterTheReaderDeletedThePath_ReuseThePlainName(t *testing.T) {
	// Version 3 has the bytes of version 1 again (the file was rewritten to the same content, with a
	// new modified date). The state records the path with the same hash, so the path is free for the
	// same bytes: the file is placed again under catalina.out. Catches: a lookup that also
	// blocks the same bytes (every rewrite would get a suffix), and a hash that the callback gets in
	// another format than the state holds.
	inBubble(t, withPlainTomcat, func(t *testing.T, r *rig) {
		newCatalina(r, "m1", catalinaOne)
		w := start(r.syncer(nil), "n1")
		settle(3 * time.Minute)
		readerDeletes(t, r, catalinaStore)

		newCatalina(r, "m3", catalinaOne)
		settle(3 * time.Minute)
		rows := r.rows(catalinaPath)
		if len(rows) != 2 || rows[1].Status != "stored" || rows[1].RelPath != catalinaStore {
			t.Fatalf("rows = %+v, want version 3 stored as %s again", rows, catalinaStore)
		}
		if disk := r.filesOnDisk(); len(disk) != 1 || disk[0] != catalinaStore {
			t.Fatalf("files on disk = %v, want only %s", disk, catalinaStore)
		}
		if got := string(readStored(t, r, catalinaStore)); got != catalinaOne {
			t.Fatalf("stored file = %q", got)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_SameBytesAfterAFailedMarkStored_AreStoredAgainUnderTheSamePathWithoutACopy(t *testing.T) {
	// The file was placed and the row could not be written, so the state records no path. The retry
	// stores the same bytes: the path is free in the state, the disk holds the same bytes, so the file
	// is reused. Catches: a suffix copy beside the file that was placed (two files for one
	// version), and a refetch loop.
	inBubble(t, withPlainTomcat, func(t *testing.T, r *rig) {
		newCatalina(r, "m1", catalinaOne)
		var flags [3]atomic.Bool
		store := flakyStore{failStored: &flags[0], failFailed: &flags[1], failLost: &flags[2]}
		flags[0].Store(true)
		w := r.startCoarse("n1", func(d *logsync.Deps) { store.Store = d.Store; d.Store = store })
		settle(3 * time.Minute)
		if row := r.only(catalinaPath); row.Status != "pending" || row.RelPath != "" {
			t.Fatalf("row = %+v while MarkStored fails, want pending", row)
		}
		if disk := r.filesOnDisk(); len(disk) != 1 || disk[0] != catalinaStore {
			t.Fatalf("files on disk = %v, want the placed file %s", disk, catalinaStore)
		}
		flags[0].Store(false)
		settle(20 * time.Minute)
		if row := r.only(catalinaPath); row.Status != "stored" || row.RelPath != catalinaStore {
			t.Fatalf("row = %+v, want stored as %s", row, catalinaStore)
		}
		if disk := r.filesOnDisk(); len(disk) != 1 || disk[0] != catalinaStore {
			t.Fatalf("files on disk = %v, want still one file %s", disk, catalinaStore)
		}
		_ = w.stop(t)
	})
}

// failingLookup fails RecordsOtherContent as long as the flag is set.
type failingLookup struct {
	logsync.Store
	fail *atomic.Bool
}

func (f failingLookup) RecordsOtherContent(ctx context.Context, relPath, sha256 string) (bool, error) {
	if f.fail.Load() {
		return false, errDisk
	}
	return f.Store.RecordsOtherContent(ctx, relPath, sha256)
}

func TestRunNode_PathLookupFails_StoresNothingCountsNoAttemptDefersTheFileAndHoldsTheNode(t *testing.T) {
	// The state cannot say whether a path records other content. The file must not be placed under a
	// name that was not checked, the failure is no fault of the file (no attempt), the file waits 30,
	// 60, 120 and 240 s (tries at 0, 30, 90, 210, 450 s), and the node is held, not looped. When the
	// state works again, the file is stored. Catches: a lookup error that is taken as "free" (the
	// file placed unchecked), one that counts an attempt (the file is lost after a few retries
	// although it is fine), a refetch loop, a leftover in .tmp, and a missing log line.
	inBubble(t, withPlainTomcat, func(t *testing.T, r *rig) {
		newCatalina(r, "m1", catalinaOne)
		var fail atomic.Bool
		fail.Store(true)
		w := start(r.syncer(func(d *logsync.Deps) { d.Store = failingLookup{Store: d.Store, fail: &fail} }), "n1")
		settle(500 * time.Second)
		var at []time.Duration
		for _, call := range r.remote.getCalls(catalinaPath) {
			at = append(at, call.At.Sub(epoch))
		}
		// Two identical listings are needed first, so the tries start at the second listing (60 s).
		want := []time.Duration{60 * time.Second, 90 * time.Second, 150 * time.Second, 270 * time.Second}
		if fmt.Sprint(at) != fmt.Sprint(want) {
			t.Fatalf("attempt times = %v, want %v", at, want)
		}
		if row := r.only(catalinaPath); row.Status != "pending" || row.Attempts != 0 || row.RelPath != "" {
			t.Fatalf("row = %+v while the lookup fails, want pending with no attempt", row)
		}
		if disk := r.filesOnDisk(); len(disk) != 0 {
			t.Fatalf("files on disk = %v, want nothing visible and nothing in .tmp", disk)
		}
		logged := r.logs.Find("stored paths not checked, download will be retried")
		if len(logged) != len(want) || logged[0].Level.String() != "ERROR" {
			t.Fatalf("log = %+v, want %d ERROR records", logged, len(want))
		}
		fail.Store(false)
		settle(10 * time.Minute)
		if row := r.only(catalinaPath); row.Status != "stored" || row.Attempts != 0 || row.RelPath != catalinaStore {
			t.Fatalf("row after recovery = %+v, want stored as %s", row, catalinaStore)
		}
		if got := string(readStored(t, r, catalinaStore)); got != catalinaOne {
			t.Fatalf("stored file = %q", got)
		}
		_ = w.stop(t)
	})
}
