package live_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// Buffer contract 6, section 7.2: after a failed or interrupted append, the file can end with an
// incomplete line. The producer never appends to such a file again (the next refresh starts a new
// generation at the committed offset), and it logs and counts the file once when it removes it.

const (
	incompleteMessage = "live file ended with an incomplete line"
	notCheckedMessage = "live file end not checked"
	twoLines          = "L1\nL2\n" // 6 bytes: the committed offset of every test below
	fourLines         = "L1\nL2\nL3\nL4\n"
)

// partialAppend is a Files whose next append writes only the first bytes of its source and then
// fails, as a full disk or a failing sync does.
type partialAppend struct {
	live.Files
	failNext bool
	partial  int64
}

func (p *partialAppend) AppendLive(relPath string, src io.Reader, create bool) (int64, error) {
	if !p.failNext {
		return p.Files.AppendLive(relPath, src, create)
	}
	p.failNext = false
	written, _ := p.Files.AppendLive(relPath, io.LimitReader(src, p.partial), create)
	return written, errors.New("no space left on device")
}

// uncheckable is a Files whose end check fails.
type uncheckable struct{ live.Files }

func (uncheckable) LiveUnterminated(string) (bool, error) {
	return false, errors.New("input/output error")
}

// failingIncompleteCounter is a Store that cannot record the incomplete counter.
type failingIncompleteCounter struct{ live.Store }

func (f failingIncompleteCounter) RecordLiveCounter(callCtx context.Context, cluster, node, name string, files, bytes int64) error {
	if name == state.CounterLiveIncomplete {
		return errors.New("database is locked")
	}
	return f.Store.RecordLiveCounter(callCtx, cluster, node, name, files, bytes)
}

// appendRaw writes behind the back of the mirror, as an append that was interrupted does.
func (r *rig) appendRaw(rel, text string) {
	r.t.Helper()
	file, err := os.OpenFile(filepath.Join(r.root, filepath.FromSlash(rel)), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := file.WriteString(text); err != nil {
		r.t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) closeReasons() []string {
	return r.query(`SELECT COALESCE(close_reason, '') FROM live_generations ORDER BY id`)
}

// ---------------------------------------------------------------------------------------------
// No append after a failed or interrupted append

func TestRefresh_FailedAppendThatLeftBytes_NeverAppendsToThatFileAgainAndTheNextRefreshStartsANewGeneration(t *testing.T) {
	// The first refresh took "L1\nL2\n" (6 bytes). The second tries to append "L3\nL4\n" and the
	// append writes p bytes and fails. The file then has 6 + p bytes, the state says 6, so the size
	// check finds the difference (reason missing). The next refresh starts a new generation at the
	// committed offset 6 and holds "L3\nL4\n" in full. The old file keeps exactly the bytes that were
	// written and gets nothing more. p = 1 leaves an incomplete line ("L"), p = 3 ends in a line feed
	// but is still not what the state recorded, and p = 6 wrote everything before the failure (the
	// lines then appear twice, section 7.3).
	// Catches: an append to the file after the failure (the incomplete line "L" would be glued to
	// "L3", a corrupt line), a new generation that starts at the end of the file instead of the
	// committed offset (lines lost), and an old file that is truncated.
	for _, partial := range []int64{1, 3, 6} {
		t.Run(string(rune('0'+partial))+"-bytes", func(t *testing.T) {
			var failing *partialAppend
			r := newRig(t, func(d *live.MirrorDeps) {
				failing = &partialAppend{Files: d.Files, partial: partial}
				d.Files = failing
			})
			r.refresh(callLog, "m1", twoLines, t0)
			failing.failNext = true
			outcome := r.refresh(callLog, "m2", fourLines, t0.Add(time.Minute))
			if !outcome.Retry || outcome.Appended != 0 || outcome.Started != "" {
				t.Fatalf("failed refresh = %+v, want only Retry", outcome)
			}
			wantOld := twoLines + fourLines[6:6+partial]
			if got := r.read(relFirst); got != wantOld {
				t.Fatalf("file after the failure = %q, want %q", got, wantOld)
			}
			if entry := r.entry(callLog); entry.Offset != 6 || entry.Generation.Size != 6 {
				t.Fatalf("state after the failure: offset %d size %d, want 6 and 6", entry.Offset, entry.Generation.Size)
			}

			outcome = r.refresh(callLog, "m2", fourLines, t0.Add(2*time.Minute))
			if outcome.Started != live.ReasonMissing || outcome.Appended != 6 {
				t.Fatalf("next refresh = %+v, want a new generation (missing) with 6 bytes", outcome)
			}
			entry := r.entry(callLog)
			if entry.Generation.RelPath == relFirst || entry.Generation.StartOffset != 6 || entry.Offset != 12 {
				t.Fatalf("generation %s starts at %d, offset %d; want a new file at 6 and offset 12", entry.Generation.RelPath, entry.Generation.StartOffset, entry.Offset)
			}
			if got := r.read(entry.Generation.RelPath); got != "L3\nL4\n" {
				t.Fatalf("new generation = %q, want L3 and L4 in full", got)
			}
			if got := r.read(relFirst); got != wantOld {
				t.Fatalf("old file = %q, want it unchanged at %q", got, wantOld)
			}
			if got := r.closeReasons(); len(got) != 2 || got[0] != "missing" || got[1] != "" {
				t.Fatalf("close reasons = %v, want the old generation closed as missing and the new one open", got)
			}
		})
	}
}

func TestRefresh_FailedAppendThatWroteNothing_IsRetriedOnTheSameFile(t *testing.T) {
	// The failure left the file as committed (size 6), so appending goes on in the same generation:
	// no new generation, no gap, no repeat. Catches: a failure counted as damage (a new generation and
	// a repeated line for every failed write that changed nothing).
	var failing *partialAppend
	r := newRig(t, func(d *live.MirrorDeps) { failing = &partialAppend{Files: d.Files, partial: 0}; d.Files = failing })
	r.refresh(callLog, "m1", twoLines, t0)
	failing.failNext = true
	if outcome := r.refresh(callLog, "m2", fourLines, t0.Add(time.Minute)); !outcome.Retry || outcome.Appended != 0 {
		t.Fatalf("failed refresh = %+v, want Retry", outcome)
	}
	outcome := r.refresh(callLog, "m2", fourLines, t0.Add(2*time.Minute))
	if outcome.Started != "" || outcome.Appended != 6 {
		t.Fatalf("next refresh = %+v, want 6 bytes appended and no new generation", outcome)
	}
	if got := r.read(relFirst); got != fourLines {
		t.Fatalf("file = %q, want %q", got, fourLines)
	}
	if entry := r.entry(callLog); entry.Generation.RelPath != relFirst || entry.Offset != 12 {
		t.Fatalf("generation %s offset %d, want the first generation and offset 12", entry.Generation.RelPath, entry.Offset)
	}
	if got := r.liveFiles(); len(got) != 1 {
		t.Fatalf("live files = %v, want one", got)
	}
}

func TestRefresh_ProducerStopsDuringAnAppend_NewMirrorStartsANewGenerationAtTheCommittedOffset(t *testing.T) {
	// A crash after some bytes reached the file and before the commit. The bytes are written
	// directly into the file, and a new Mirror (a restarted process) refreshes. Catches: an
	// append to the file that the dead process left, and a state that was rewritten from the disk.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", twoLines, t0)
	r.appendRaw(relFirst, "L3\nL")
	restarted := live.NewMirror(live.MirrorDeps{
		Store: r.store, Files: r.files, MaxContentBytes: maxContent, MaxAges: config.MaxAges{Default: 24 * time.Hour}, Log: r.logs.Logger(),
	})
	r.listIn("c1", callLog, "m2", int64(len(fourLines)))
	outcome, err := restarted.Refresh(ctx, jobOf("c1", callLog, "m2", int64(len(fourLines))), fetchOf(fourLines, nil), t0.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if outcome.Started != live.ReasonMissing || outcome.Appended != 6 {
		t.Fatalf("refresh = %+v, want a new generation (missing) with 6 bytes", outcome)
	}
	entry := r.entry(callLog)
	if entry.Generation.RelPath == relFirst || entry.Generation.StartOffset != 6 || r.read(entry.Generation.RelPath) != "L3\nL4\n" {
		t.Fatalf("generation %s at %d = %q, want a new file at 6 with L3 and L4", entry.Generation.RelPath, entry.Generation.StartOffset, r.read(entry.Generation.RelPath))
	}
	if got := r.read(relFirst); got != twoLines+"L3\nL" {
		t.Fatalf("old file = %q, want it as the crash left it", got)
	}
}

func TestRefresh_FailedCreateThatLeftBytes_IsNeverAppendedToAndTheFullLinesGoToAnotherFile(t *testing.T) {
	// The very first generation is created and its write fails after 4 bytes: the file exists, but no
	// row names it (an orphan). The next refresh, in another second, creates a new file with the
	// complete lines. Catches: an append to the orphan, and an orphan that is overwritten.
	var failing *partialAppend
	r := newRig(t, func(d *live.MirrorDeps) { failing = &partialAppend{Files: d.Files, partial: 4}; d.Files = failing })
	failing.failNext = true
	if outcome := r.refresh(callLog, "m1", twoLines, t0); !outcome.Retry || outcome.Appended != 0 {
		t.Fatalf("failed refresh = %+v, want Retry", outcome)
	}
	if got := r.read(relFirst); got != "L1\nL" {
		t.Fatalf("orphan = %q, want the 4 bytes that were written", got)
	}
	outcome := r.refresh(callLog, "m1", twoLines, t0.Add(time.Minute))
	if outcome.Started != live.ReasonFirst || outcome.Appended != 6 {
		t.Fatalf("next refresh = %+v, want a first generation with 6 bytes", outcome)
	}
	entry := r.entry(callLog)
	if entry.Generation.RelPath == relFirst || r.read(entry.Generation.RelPath) != twoLines {
		t.Fatalf("generation %s = %q, want a new file with the two lines", entry.Generation.RelPath, r.read(entry.Generation.RelPath))
	}
	if got := r.read(relFirst); got != "L1\nL" {
		t.Fatalf("orphan = %q, want it unchanged", got)
	}
}

// ---------------------------------------------------------------------------------------------
// The incomplete end is logged and counted once, when the file is removed

func (r *rig) incompleteWarnings() []string {
	var paths []string
	for _, record := range r.logs.Find(incompleteMessage) {
		if record.Level != slog.LevelWarn {
			r.t.Errorf("incomplete-line record has level %v, want WARN", record.Level)
		}
		paths = append(paths, record.Attrs["rel_path"].(string))
	}
	return paths
}

func TestSweep_ExpiredFileThatEndsWithoutLineFeed_IsCountedOnceAndLoggedWithItsPath(t *testing.T) {
	// The file ends with "L" after an interrupted append. When the sweep removes it, the counter
	// live_incomplete grows by 1 and one WARN names cluster, node and path. A second sweep finds no
	// file and counts nothing more. Catches: no count, a WARN without the path, a count at every
	// sweep, a count of the file's line count, and a count in the wrong cluster.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", twoLines, t0)
	r.appendRaw(relFirst, "L3\nL")
	for sweep := 1; sweep <= 2; sweep++ {
		result, err := r.mirror.Sweep(ctx, t0.Add(time.Duration(24+sweep)*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		if wantRemoved := 2 - sweep; result.Removed != wantRemoved || result.Failed != 0 {
			t.Fatalf("sweep %d = %+v, want %d removed", sweep, result, wantRemoved)
		}
		if got := r.counters("c1").Incomplete; got != 1 {
			t.Fatalf("live_incomplete after sweep %d = %d, want 1", sweep, got)
		}
	}
	if r.exists(relFirst) {
		t.Fatal("the file was not removed")
	}
	records := r.logs.Find(incompleteMessage)
	if len(records) != 1 || records[0].Level != slog.LevelWarn || records[0].Attrs["cluster"] != "c1" ||
		records[0].Attrs["node"] != "n1" || records[0].Attrs["rel_path"] != relFirst {
		t.Fatalf("log = %+v, want one WARN with cluster c1, node n1 and the path", records)
	}
	if got := r.counters("c2").Incomplete; got != 0 {
		t.Fatalf("live_incomplete of c2 = %d, want 0", got)
	}
}

func TestSweep_FilesThatEndWithALineFeed_AreNotCounted(t *testing.T) {
	// Normal files: a generation of whole lines, and one whose last line has a carriage return before
	// the line feed. Catches: a count of every removal.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", "L1\r\nL2\r\n", t0)
	result, err := r.mirror.Sweep(ctx, t0.Add(25*time.Hour))
	if err != nil || result.Removed != 1 {
		t.Fatalf("Sweep = %+v, %v; want 1 removed", result, err)
	}
	if got := r.counters("c1").Incomplete; got != 0 {
		t.Fatalf("live_incomplete = %d, want 0", got)
	}
	if got := r.logs.Find(incompleteMessage); len(got) != 0 {
		t.Fatalf("log = %+v, want no incomplete-line record", got)
	}
}

func TestSweep_SupersededGenerationOfAFailedAppend_IsCountedAndTheCurrentOneIsNot(t *testing.T) {
	// After a failed append (1 byte written), the old generation ends with "L" and is closed as
	// missing; the new one holds whole lines. The sweep removes both and counts exactly the old one.
	// Catches: a count only for the current generation or only for orphans (an abandoned generation
	// stays invisible), and a count of the generation that ends well.
	var failing *partialAppend
	r := newRig(t, func(d *live.MirrorDeps) { failing = &partialAppend{Files: d.Files, partial: 1}; d.Files = failing })
	r.refresh(callLog, "m1", twoLines, t0)
	failing.failNext = true
	r.refresh(callLog, "m2", fourLines, t0.Add(time.Minute))
	r.refresh(callLog, "m2", fourLines, t0.Add(2*time.Minute))
	result, err := r.mirror.Sweep(ctx, t0.Add(48*time.Hour))
	if err != nil || result.Removed != 2 || result.Failed != 0 {
		t.Fatalf("Sweep = %+v, %v; want both generations removed", result, err)
	}
	if got := r.counters("c1").Incomplete; got != 1 {
		t.Fatalf("live_incomplete = %d, want 1", got)
	}
	if got := r.incompleteWarnings(); len(got) != 1 || got[0] != relFirst {
		t.Fatalf("WARN paths = %v, want only %s", got, relFirst)
	}
}

func (r *rig) ageOrphan(rel, content string, now time.Time, age time.Duration) {
	r.t.Helper()
	if _, err := r.spool.AppendLive(rel, strings.NewReader(content), true); err != nil {
		r.t.Fatal(err)
	}
	modified := now.Add(-age)
	if err := os.Chtimes(filepath.Join(r.root, filepath.FromSlash(rel)), modified, modified); err != nil {
		r.t.Fatal(err)
	}
}

func TestSweep_Orphans_AreCountedAsIncompleteOnlyWhenTheyEndWithoutLineFeed(t *testing.T) {
	// Three orphans older than the max age of 24 h: an empty file, a file of whole lines and a file
	// that ends in "x". All three are orphans; one is incomplete. Catches: an empty file counted
	// (it never had a line), a missing count for orphans (the file that a crash left is exactly the
	// case), and an orphan counter that is not kept.
	r := newRig(t, nil)
	now := t0.Add(10 * time.Minute)
	age := 24*time.Hour + time.Second
	const dir = "live/c1/n1/CiscoTomcat/"
	r.ageOrphan(dir+"empty~g1.out", "", now, age)
	r.ageOrphan(dir+"whole~g1.out", "x\n", now, age)
	r.ageOrphan(dir+"partial~g1.out", "x", now, age)
	result, err := r.mirror.Sweep(ctx, now)
	if err != nil || result.Orphans != 3 || result.Failed != 0 {
		t.Fatalf("Sweep = %+v, %v; want 3 orphans", result, err)
	}
	counters := r.counters("c1")
	if counters.Orphans != 3 || counters.Incomplete != 1 {
		t.Fatalf("live_orphan = %d, live_incomplete = %d; want 3 and 1", counters.Orphans, counters.Incomplete)
	}
	if got := r.incompleteWarnings(); len(got) != 1 || got[0] != dir+"partial~g1.out" {
		t.Fatalf("WARN paths = %v, want only the partial orphan", got)
	}
	if got := r.logs.Find("live orphan removed"); len(got) != 3 {
		t.Fatalf("%d orphan records, want 3", len(got))
	}
}

func TestSweep_FailedRemoval_IsNotCountedAndIsCountedOnceByTheSweepThatRemovesTheFile(t *testing.T) {
	// The end is read before the removal, but the count waits for the removal to succeed: a file
	// whose removal fails is looked at again by the next sweep, which would count it a second time.
	// Catches: a count before RemoveLive (twice, or once for a file that is still there).
	cases := map[string]struct {
		prepare func(r *rig) (rel string)
	}{
		"generation": {func(r *rig) string {
			r.refresh(callLog, "m1", twoLines, t0)
			r.appendRaw(relFirst, "L3\nL")
			return relFirst
		}},
		"orphan": {func(r *rig) string {
			const rel = "live/c1/n1/CiscoTomcat/partial~g1.out"
			r.ageOrphan(rel, "x", t0.Add(25*time.Hour), 25*time.Hour)
			return rel
		}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			var wrapper *failingRemove
			r := newRig(t, func(d *live.MirrorDeps) { wrapper = &failingRemove{Files: d.Files, failures: 1}; d.Files = wrapper })
			rel := c.prepare(r)
			later := t0.Add(25 * time.Hour)
			result, err := r.mirror.Sweep(ctx, later)
			if err != nil || result.Failed != 1 || result.Removed != 0 || result.Orphans != 0 {
				t.Fatalf("first Sweep = %+v, %v; want 1 failure", result, err)
			}
			if got := r.counters("c1"); got.Incomplete != 0 || got.Orphans != 0 || got.Removed != 0 {
				t.Fatalf("counters after the failed removal = %+v, want none counted", got)
			}
			if got := r.incompleteWarnings(); len(got) != 0 {
				t.Fatalf("WARN paths = %v after the failed removal, want none", got)
			}
			if !r.exists(rel) {
				t.Fatal("the file is gone although its removal failed")
			}
			if _, err := r.mirror.Sweep(ctx, later.Add(time.Minute)); err != nil {
				t.Fatal(err)
			}
			if got := r.counters("c1").Incomplete; got != 1 {
				t.Fatalf("live_incomplete after the removal = %d, want 1", got)
			}
			if _, err := r.mirror.Sweep(ctx, later.Add(2*time.Minute)); err != nil {
				t.Fatal(err)
			}
			if got := r.counters("c1").Incomplete; got != 1 {
				t.Fatalf("live_incomplete after a third sweep = %d, want still 1", got)
			}
			if got := r.incompleteWarnings(); len(got) != 1 || got[0] != rel {
				t.Fatalf("WARN paths = %v, want one for %s", got, rel)
			}
			if wrapper.calls != 2 {
				t.Fatalf("RemoveLive calls = %d, want 2 (the failure and the retry)", wrapper.calls)
			}
		})
	}
}

func TestSweep_FileEndThatCannotBeRead_IsRemovedWarnedAndNotCounted(t *testing.T) {
	// The check fails with an I/O error. The removal must go on (a file that cannot be read must not
	// stay for ever), a WARN says that the end was not checked, and nothing is counted. Catches: a
	// failed check that stops the removal, one that counts, and a silent failure.
	r := newRig(t, func(d *live.MirrorDeps) { d.Files = uncheckable{Files: d.Files} })
	r.refresh(callLog, "m1", twoLines, t0)
	r.appendRaw(relFirst, "L3\nL")
	result, err := r.mirror.Sweep(ctx, t0.Add(25*time.Hour))
	if err != nil || result.Removed != 1 || result.Failed != 0 {
		t.Fatalf("Sweep = %+v, %v; want 1 removed", result, err)
	}
	if r.exists(relFirst) {
		t.Fatal("the file stays although only its check failed")
	}
	if got := r.counters("c1").Incomplete; got != 0 {
		t.Fatalf("live_incomplete = %d, want 0 for an unchecked file", got)
	}
	records := r.logs.Find(notCheckedMessage)
	if len(records) != 1 || records[0].Level != slog.LevelWarn || records[0].Attrs["rel_path"] != relFirst ||
		!strings.Contains(fmt.Sprint(records[0].Attrs["error"]), "input/output error") {
		t.Fatalf("log = %+v, want one WARN with the path and the cause", records)
	}
	if got := r.logs.Find(incompleteMessage); len(got) != 0 {
		t.Fatalf("log = %+v, want no incomplete-line record", got)
	}
}

func TestSweep_FileAlreadyGone_IsNotReportedAsAnUncheckedEnd(t *testing.T) {
	// A missing file is the normal case of a removal that already happened. Catches: a WARN for
	// every vanished file, and a count for it.
	r := newRig(t, nil)
	r.refresh(callLog, "m1", twoLines, t0)
	if err := os.Remove(filepath.Join(r.root, filepath.FromSlash(relFirst))); err != nil {
		t.Fatal(err)
	}
	result, err := r.mirror.Sweep(ctx, t0.Add(25*time.Hour))
	if err != nil || result.Removed != 1 {
		t.Fatalf("Sweep = %+v, %v; want 1 removed", result, err)
	}
	if got := r.logs.Find(notCheckedMessage); len(got) != 0 {
		t.Fatalf("log = %+v, want no record for a file that is gone", got)
	}
	if got := r.counters("c1").Incomplete; got != 0 {
		t.Fatalf("live_incomplete = %d, want 0", got)
	}
}

func TestSweep_CounterThatCannotBeRecorded_StillRemovesTheFileAndLogsTheError(t *testing.T) {
	// The removal succeeded, so the file counts as removed even if the database refuses the counter:
	// the count is lost and an ERROR says so. Catches: a removal that is reported as failed (and
	// retried for a file that is gone), and a lost count without a log line.
	r := newRig(t, func(d *live.MirrorDeps) { d.Store = failingIncompleteCounter{Store: d.Store} })
	r.refresh(callLog, "m1", twoLines, t0)
	r.appendRaw(relFirst, "L3\nL")
	result, err := r.mirror.Sweep(ctx, t0.Add(25*time.Hour))
	if err != nil || result.Removed != 1 || result.Failed != 0 {
		t.Fatalf("Sweep = %+v, %v; want 1 removed", result, err)
	}
	records := r.logs.Find("live counter not recorded")
	if len(records) != 1 || records[0].Level != slog.LevelError {
		t.Fatalf("log = %+v, want one ERROR", records)
	}
	if got := r.counters("c1").Incomplete; got != 0 {
		t.Fatalf("live_incomplete = %d, want 0 (the write failed)", got)
	}
}
