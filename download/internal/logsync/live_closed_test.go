package logsync_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// These tests cover the single fetch and the one store path of a closed call log (contract 5)
// through the whole stack, with the fake node of the harness. All data is
// synthetic. The bubble clock starts at 2000-01-01 UTC, so the day folder of a file stored early is
// 2000-01-01.

const (
	closedDay    = "logs/c1/n1/CiscoCallManager/2000-01-01/"
	unterminated = "closed call log ends without line feed"
)

// putHook wraps the spool of the bulk lane and of the store of a closed call log. before runs ahead
// of every Put of a call log with the number of that call (1, 2, ...). It may fail, block or panic.
type putHook struct {
	logsync.Files
	before func(call int32, ref spool.FileRef) error
	calls  atomic.Int32
	done   atomic.Int32
}

func (p *putHook) Put(ref spool.FileRef, src io.Reader, o spool.PutOptions) (spool.Stored, error) {
	call := p.calls.Add(1)
	if p.before != nil {
		if err := p.before(call, ref); err != nil {
			return spool.Stored{}, err
		}
	}
	stored, err := p.Files.Put(ref, src, o)
	if err == nil {
		p.done.Add(1)
	}
	return stored, err
}

// markCounter counts MarkStored of the closed call log.
type markCounter struct {
	logsync.Store
	mu     sync.Mutex
	stored int
}

func (m *markCounter) MarkStored(ctx context.Context, key state.FileKey, info state.StoredInfo, now time.Time) error {
	if key.RemotePath == closedLog {
		m.mu.Lock()
		m.stored++
		m.mu.Unlock()
	}
	return m.Store.MarkStored(ctx, key, info, now)
}

func (m *markCounter) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stored
}

// closedDeps switches the live mode on and puts the hook and the counter, if set, in front of the
// spool and the store.
func (r *rig) closedDeps(hook *putHook, counter *markCounter) func(*logsync.Deps) {
	withLive := r.withLive()
	return func(d *logsync.Deps) {
		withLive(d)
		if hook != nil {
			hook.Files = d.Files
			d.Files = hook
		}
		if counter != nil {
			counter.Store = d.Store
			d.Store = counter
		}
	}
}

func sha256Hex(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

func tmpFiles(r *rig) []string {
	var found []string
	for _, name := range r.filesOnDisk() {
		if strings.HasPrefix(name, ".tmp/") {
			found = append(found, name)
		}
	}
	return found
}

func TestLive_ContinuingClosedCallLog_StoredUnderTheGzipPathNameWithTheStagedHashAndSurvivesItsDeletionOnTheNode(t *testing.T) {
	// The content starts with an audit header, so the stored name carries the stamp ~a. The live lane
	// stores the file from its single fetch and must give exactly the name that the bulk lane gives
	// the same file as calllogs_00000001.txt.gz. The node deletes the closed file right after the
	// seal: logs/ still holds the full copy, the row stays stored, and nothing is fetched again.
	// Catches: a store with other options (no stamp, other folder, a collision suffix), a file that
	// differs from the staged bytes (the SHA-256 is worked out from the text), a row that is not
	// stored, and a refetch after the deletion.
	const livePart = "18:47:27.000 HDR|11/20/2026 hdr\n"
	const rest = "L2\nL3\n"
	const wantName = closedDay + "calllogs_00000001~a20261120T184727000.txt"
	var liveName string
	t.Run("live_lane", func(t *testing.T) {
		inBubble(t, nil, func(t *testing.T, r *rig) {
			r.addActive(livePart)
			w := start(r.syncer(r.withLive()), "n1")
			settle(5 * time.Second)
			r.grow(activeLog, rest)
			r.closeCallLog()
			settle(70 * time.Second)
			row := r.only(closedLog)
			liveName = row.RelPath
			if row.Status != "stored" || row.RelPath != wantName {
				t.Fatalf("row = %+v, want stored as %s", row, wantName)
			}
			if got := r.readData(row.RelPath); got != livePart+rest {
				t.Fatalf("logs/ holds %q, want the closed content", got)
			}
			if got := sha256Hex(r.readData(row.RelPath)); got != sha256Hex(livePart+rest) {
				t.Fatalf("SHA-256 of the stored file = %s", got)
			}
			r.remote.remove(closedLog)
			settle(35 * time.Minute)
			if again := r.only(closedLog); again != row {
				t.Fatalf("row after the deletion on the node = %+v, want %+v", again, row)
			}
			if got := r.readData(row.RelPath); got != livePart+rest {
				t.Fatalf("logs/ holds %q after the deletion", got)
			}
			if got := len(r.remote.getCalls(closedLog)); got != 1 {
				t.Fatalf("%d fetches of the closed file, want 1", got)
			}
			if err := w.stop(t); err != nil {
				t.Fatal(err)
			}
		})
	})
	var gzipName string
	t.Run("gzip_path", func(t *testing.T) {
		inBubble(t, nil, func(t *testing.T, r *rig) {
			r.remote.add(svcCM, "calllogs_00000001.txt.gz", closedLog, "m1", livePart+rest)
			w := start(r.syncer(nil), "n1")
			settle(70 * time.Second)
			gzipName = r.only(closedLog).RelPath
			if err := w.stop(t); err != nil {
				t.Fatal(err)
			}
		})
	})
	if gzipName != wantName || liveName != gzipName {
		t.Fatalf("names: live lane %q, gzip path %q, want both %q", liveName, gzipName, wantName)
	}
}

func TestLive_ClosedCallLog_LinesInLiveAndLogsAreEqualByteForByte(t *testing.T) {
	// The lines hold a CR before the LF and a 0xE9 byte (not UTF-8). Both copies come from the
	// same staged bytes, unconverted. live/ ends with a LF after the seal, logs/ keeps the bytes of
	// the closed file. A last line without LF gives one INFO and the count, a final LF none.
	// Catches: a CR that is stripped, a byte that is re-encoded in one copy only (0xE9 becoming
	// U+00E9), a LF added to logs/, a missing LF in live/, a missing or doubled INFO, and an INFO for
	// a file with a final LF.
	cases := []struct {
		name          string
		rest          string
		wantLive      string
		wantLogs      string
		wantInfo      int
		wantCounter   int64
		wantUnterm    bool
		wantLinesEach []string
	}{
		{"last_line_without_LF", "L4", "L1\r\nL\xe93\r\nL4\n", "L1\r\nL\xe93\r\nL4", 1, 1, true,
			[]string{"L1\r", "L\xe93\r", "L4"}},
		{"last_line_with_LF", "L4\r\n", "L1\r\nL\xe93\r\nL4\r\n", "L1\r\nL\xe93\r\nL4\r\n", 0, 0, false,
			[]string{"L1\r", "L\xe93\r", "L4\r"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, nil, func(t *testing.T, r *rig) {
				r.addActive("L1\r\nL\xe93\r\n")
				w := start(r.syncer(r.withLive()), "n1")
				settle(5 * time.Second)
				r.grow(activeLog, c.rest)
				r.closeCallLog()
				settle(70 * time.Second)
				live := r.readData(firstGen)
				logs := r.readData(r.only(closedLog).RelPath)
				if live != c.wantLive || logs != c.wantLogs {
					t.Fatalf("live/ = %q, logs/ = %q; want %q and %q", live, logs, c.wantLive, c.wantLogs)
				}
				liveLines := strings.Split(strings.TrimSuffix(live, "\n"), "\n")
				logsLines := strings.Split(strings.TrimSuffix(logs, "\n"), "\n")
				if strings.Join(liveLines, "|") != strings.Join(c.wantLinesEach, "|") || strings.Join(logsLines, "|") != strings.Join(c.wantLinesEach, "|") {
					t.Fatalf("lines: live/ %q, logs/ %q, want %q in both", liveLines, logsLines, c.wantLinesEach)
				}
				infos := r.logs.Find(unterminated)
				if len(infos) != c.wantInfo {
					t.Fatalf("%d INFO records, want %d: %+v", len(infos), c.wantInfo, infos)
				}
				if c.wantUnterm {
					got := infos[0]
					if got.Level != slog.LevelInfo || got.Attrs["remote_path"] != closedLog || got.Attrs["live_path"] != activeLog {
						t.Fatalf("record = %+v, want INFO with remote_path %s and live_path %s", got, closedLog, activeLog)
					}
				}
				if got := r.nodeLive().Unterminated; got != c.wantCounter {
					t.Fatalf("live_unterminated = %d, want %d", got, c.wantCounter)
				}
				if err := w.stop(t); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestLive_PutFailsInsideTheStore_RowIsFetchedAgainByTheBulkLaneAndStored(t *testing.T) {
	// A failed store after the seal leaves the row for the bulk lane, which fetches the file
	// again (a second fetch, the documented cost) and stores it. MarkStored runs once.
	// Catches: a row that is lost or marked stored by the failed attempt, a retry that never
	// happens, a staged file that stays in .tmp, and a double MarkStored.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		hook := &putHook{before: func(call int32, _ spool.FileRef) error {
			if call == 1 {
				return errors.New("simulated write failure")
			}
			return nil
		}}
		counter := &markCounter{}
		r.addActive("L1\nL2\n")
		w := r.startCoarse("n1", r.closedDeps(hook, counter))
		settle(5 * time.Second)
		r.closeCallLog()
		settle(70 * time.Second)
		if row := r.only(closedLog); row.Status == "stored" || row.Status == "lost" {
			t.Fatalf("row = %+v right after the failed store, want it open for the bulk lane", row)
		}
		if got := tmpFiles(r); len(got) != 0 {
			t.Fatalf("staged files left: %v", got)
		}
		settle(40 * time.Minute)
		row := r.only(closedLog)
		if row.Status != "stored" || !strings.HasSuffix(row.RelPath, "/calllogs_00000001.txt") || r.readData(row.RelPath) != "L1\nL2\n" {
			t.Fatalf("row = %+v, want it stored by the bulk lane", row)
		}
		if got := len(r.remote.getCalls(closedLog)); got != 2 {
			t.Fatalf("%d fetches, want 2 (the absorb and the bulk lane)", got)
		}
		if hook.calls.Load() != 2 || hook.done.Load() != 1 || counter.count() != 1 {
			t.Fatalf("Put calls %d, successful %d, MarkStored %d; want 2, 1, 1", hook.calls.Load(), hook.done.Load(), counter.count())
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_PutFailsInsideTheStoreAndTheNodeDeletedTheFile_RowEndsLostAndTheLiveCopyKeepsTheTail(t *testing.T) {
	// Risk: the fallback refetch finds the file gone. The row ends lost, which status shows,
	// and the live copy holds the whole content. Catches: a row that stays pending for ever, one that
	// is marked stored without a file, and a live copy without the tail.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		hook := &putHook{before: func(call int32, _ spool.FileRef) error {
			if call == 1 {
				return errors.New("simulated write failure")
			}
			return nil
		}}
		r.addActive("L1\nL2\n")
		w := r.startCoarse("n1", r.closedDeps(hook, nil))
		settle(5 * time.Second)
		r.grow(activeLog, "L3\n")
		r.closeCallLog()
		settle(70 * time.Second)
		r.remote.remove(closedLog)
		settle(40 * time.Minute)
		row := r.only(closedLog)
		if row.Status != "lost" || row.RelPath != "" {
			t.Fatalf("row = %+v, want lost without a file", row)
		}
		if got := r.readData(firstGen); got != "L1\nL2\nL3\n" {
			t.Fatalf("live copy = %q, want the whole content", got)
		}
		if got := r.filesOnDisk(); len(got) != 0 {
			t.Fatalf("files in logs/ and .tmp/ = %v, want none", got)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_PutPanicsInsideTheStore_StagedFileIsRemovedTheFlagIsClearedAndTheBulkLaneStoresIt(t *testing.T) {
	// The closure crashes. recoverJob logs it, the deferred close removes the staged file and the
	// deferred setInflight clears the guard, so the bulk lane can store the file later. Catches: a
	// staged file left in .tmp, a key that stays in flight for ever, and a crash that takes the node
	// worker down.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		hook := &putHook{before: func(call int32, _ spool.FileRef) error {
			if call == 1 {
				panic("simulated crash in the store")
			}
			return nil
		}}
		r.addActive("L1\nL2\n")
		w := r.startCoarse("n1", r.closedDeps(hook, nil))
		settle(5 * time.Second)
		r.closeCallLog()
		settle(70 * time.Second)
		if got := tmpFiles(r); len(got) != 0 {
			t.Fatalf("staged files left after the crash: %v", got)
		}
		if got := r.logs.Find("live job crashed"); len(got) != 1 || got[0].Level != slog.LevelError {
			t.Fatalf("log = %+v, want exactly one ERROR \"live job crashed\"", got)
		}
		settle(40 * time.Minute)
		row := r.only(closedLog)
		if row.Status != "stored" || r.readData(row.RelPath) != "L1\nL2\n" {
			t.Fatalf("row = %+v, want it stored by the bulk lane", row)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_BulkLaneWhileAnAbsorbStores_NeverDownloadsTheSameKeyAndMarkStoredRunsOnce(t *testing.T) {
	// The seal inserts the pending row before the store runs, so the bulk lane would pick it up. The
	// in-flight guard covers the whole absorb job. The store blocks for half an hour of fake time
	// while many listings and bulk rounds pass. Catches: a guard that is missing or released after
	// the seal (a second fetch, a Reused Put, a second MarkStored with an ERROR in the log).
	inBubble(t, nil, func(t *testing.T, r *rig) {
		release := make(chan struct{})
		entered := make(chan struct{}, 1)
		hook := &putHook{before: func(call int32, _ spool.FileRef) error {
			if call == 1 {
				entered <- struct{}{}
				<-release
			}
			return nil
		}}
		counter := &markCounter{}
		r.addActive("L1\nL2\n")
		w := r.startCoarse("n1", r.closedDeps(hook, counter))
		settle(5 * time.Second)
		r.closeCallLog()
		settle(70 * time.Second)
		select {
		case <-entered:
		default:
			t.Fatal("test bug: the store was not reached")
		}
		settle(30 * time.Minute)
		if got := len(r.remote.getCalls(closedLog)); got != 1 {
			t.Fatalf("%d fetches of the closed file while the absorb stores, want 1", got)
		}
		if hook.calls.Load() != 1 {
			t.Fatalf("%d Put calls while the absorb stores, want 1", hook.calls.Load())
		}
		close(release)
		settle(5 * time.Minute)
		row := r.only(closedLog)
		if row.Status != "stored" || r.readData(row.RelPath) != "L1\nL2\n" {
			t.Fatalf("row = %+v, want stored", row)
		}
		if hook.calls.Load() != 1 || hook.done.Load() != 1 || counter.count() != 1 {
			t.Fatalf("Put calls %d, successful %d, MarkStored %d; want 1, 1, 1", hook.calls.Load(), hook.done.Load(), counter.count())
		}
		if got := len(r.remote.getCalls(closedLog)); got != 1 {
			t.Fatalf("%d fetches in the end, want 1", got)
		}
		if got := r.logs.AtLevel(slog.LevelError); len(got) != 0 {
			t.Fatalf("ERROR records: %+v", got)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLive_ClosedFileThatCannotBeDecoded_IsNotStoredByTheAbsorbAndTheBulkLaneRetriesIt(t *testing.T) {
	// A corrupt closed file seals the entry as successor_mismatch without a store call.
	// Its pending row goes to the bulk lane, which fetches it a second time and retries it as corrupt.
	// Catches: a store call for unusable content, a row that stays pending, and files in logs/.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		hook := &putHook{}
		r.addActive("L1\nL2\n")
		w := r.startCoarse("n1", r.closedDeps(hook, nil))
		settle(5 * time.Second)
		r.remote.remove(activeLog)
		r.remote.addBytes(svcCM, "calllogs_00000001.txt.gz", closedLog, "m1", []byte("this is not gzip"))
		settle(40 * time.Minute)
		entry, _ := r.liveEntry(activeLog)
		if entry.SealReason != state.SealSuccessorMismatch {
			t.Fatalf("SealReason = %q, want %q", entry.SealReason, state.SealSuccessorMismatch)
		}
		if row := r.only(closedLog); row.Status != "failed" || row.Attempts < 1 || row.RelPath != "" {
			t.Fatalf("row = %+v, want it failed by the bulk lane (corrupt content is retried), without a file", row)
		}
		gets := int32(len(r.remote.getCalls(closedLog)))
		if gets < 2 {
			t.Fatalf("%d fetches, want at least 2 (the absorb and the bulk lane)", gets)
		}
		if got := hook.calls.Load(); got != gets-1 {
			t.Fatalf("%d Put calls for %d fetches, want one less (the absorb has no staged content and calls no Put)", got, gets)
		}
		if got := r.filesOnDisk(); len(got) != 0 {
			t.Fatalf("files in logs/ and .tmp/ = %v, want none", got)
		}
		if err := w.stop(t); err != nil {
			t.Fatal(err)
		}
	})
}
