package capture_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/capture"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

var cleanNow = time.Date(2026, 11, 19, 10, 0, 0, 0, time.UTC)

const week = 168 * time.Hour

// makeDir creates a folder with a nested file, so that a removal has to be recursive.
func makeDir(t *testing.T, root, name string) {
	t.Helper()
	nested := filepath.Join(root, name, "logs", "c1")
	if err := os.MkdirAll(nested, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nested, "file.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func makeFile(t *testing.T, root, name string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(root, name), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func newArchive(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "archive")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestRemoveExpired_DeletesCapturesAtTheMaximumAgeAndKeepsEverythingElse(t *testing.T) {
	// Catches: a capture kept at exactly the maximum age (removal is at age >= maxAge), one removed a
	// second early, an id with a hyphen in the cluster that is not recognised, and any folder or
	// file the cleaner did not create being removed: other names, ids that do not parse, a file or
	// a symbolic link named like a capture (the target of the link must stay), the lock file and the
	// unfinished folder of a young capture. A stale unfinished folder is one of ours and goes.
	// Ages at now = 2026-11-19 10:00:00 UTC and maxAge 168 h: -7d is exactly 168 h.
	removed := []string{
		"capture-20261112T100000Z-c1",          // age exactly 168 h
		"capture-20261001T000000Z-cl-x",        // old, cluster with a hyphen
		".partial-capture-20261001T000000Z-c1", // old unfinished folder
	}
	kept := []string{
		"capture-20261112T100001Z-c1",          // age 167 h 59 min 59 s
		"capture-20261120T100000Z-c1",          // in the future
		".partial-capture-20261119T095900Z-c1", // young unfinished folder
		"other-folder",
		"capture-20261001T000000Z",   // no cluster
		"capture-20261001T000000Z-",  // empty cluster
		"capture-notatime-c1",        // no time
		"capture-20261001T000000-c1", // time without Z
		"Capture-20261001T000000Z-c1",
		"partial-capture-20261001T000000Z-c1", // not the unfinished prefix
	}
	for _, now := range []time.Time{cleanNow, cleanNow.In(time.FixedZone("test", 3600))} {
		t.Run("now-in-"+now.Location().String(), func(t *testing.T) {
			dir := newArchive(t)
			for _, name := range append(append([]string{}, removed...), kept...) {
				makeDir(t, dir, name)
			}
			makeFile(t, dir, "capture-20260101T000000Z-c9") // a file, not a folder
			outside := t.TempDir()
			makeFile(t, outside, "precious.txt")
			if err := os.Symlink(outside, filepath.Join(dir, "capture-20260101T000000Z-c2")); err != nil {
				t.Fatal(err)
			}

			err := capture.NewCleaner(dir, week, quiet).RemoveExpired(now)

			if err != nil {
				t.Fatalf("RemoveExpired: %v", err)
			}
			want := append([]string{".lock", "capture-20260101T000000Z-c2", "capture-20260101T000000Z-c9"}, kept...)
			slices.Sort(want)
			wantSorted := want
			if got := entries(t, dir); !reflect.DeepEqual(got, wantSorted) {
				t.Fatalf("archive holds %v, want %v", got, wantSorted)
			}
			if _, err := os.Stat(filepath.Join(outside, "precious.txt")); err != nil {
				t.Fatalf("the target of a link was touched: %v", err)
			}
			if _, err := os.Stat(filepath.Join(dir, "other-folder", "logs", "c1", "file.txt")); err != nil {
				t.Fatalf("a folder that is not a capture lost its content: %v", err)
			}
		})
	}
}

func TestRemoveExpired_MaximumAge_BoundaryIsInclusiveToTheSecond(t *testing.T) {
	// Catches: an off-by-one at the maximum age (n - 1, n, n + 1) with a maximum of 90 minutes.
	// At now = 10:00:00 the ids 08:30:01, 08:30:00 and 08:29:59 are 89 min 59 s, 90 min and
	// 90 min 1 s old. Only the first stays.
	dir := newArchive(t)
	for _, name := range []string{"capture-20261119T083001Z-c1", "capture-20261119T083000Z-c1", "capture-20261119T082959Z-c1"} {
		makeDir(t, dir, name)
	}
	if err := capture.NewCleaner(dir, 90*time.Minute, quiet).RemoveExpired(cleanNow); err != nil {
		t.Fatal(err)
	}
	if got, want := entries(t, dir), []string{".lock", "capture-20261119T083001Z-c1"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("archive holds %v, want %v", got, want)
	}
}

func TestRemoveExpired_MissingArchive_IsNoErrorAndCreatesNothing(t *testing.T) {
	// Catches: an error (or a created folder) on a host where no capture was ever made.
	dir := filepath.Join(t.TempDir(), "never-made")
	if err := capture.NewCleaner(dir, week, quiet).RemoveExpired(cleanNow); err != nil {
		t.Fatalf("RemoveExpired: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the archive folder was created: %v", err)
	}
}

func TestRemoveExpired_ArchiveLockedByACapture_DeletesNothingAndIsNoError(t *testing.T) {
	// Catches: a removal while a capture writes (it could delete the folder of the run or a
	// capture that is read), and a busy lock that is reported as an error every minute.
	dir := newArchive(t)
	makeDir(t, dir, "capture-20261001T000000Z-c1")
	makeDir(t, dir, ".partial-capture-20261001T000000Z-c1")
	holdLock(t, dir)
	if err := capture.NewCleaner(dir, week, quiet).RemoveExpired(cleanNow); err != nil {
		t.Fatalf("RemoveExpired: %v", err)
	}
	want := []string{".lock", ".partial-capture-20261001T000000Z-c1", "capture-20261001T000000Z-c1"}
	if got := entries(t, dir); !reflect.DeepEqual(got, want) {
		t.Fatalf("archive holds %v, want %v", got, want)
	}
}

func TestRemoveExpired_ReleasesTheLock_SoACaptureCanFollow(t *testing.T) {
	// Catches: a lock that stays held after the cleanup, so that every later capture is refused as busy.
	dir := newArchive(t)
	if err := capture.NewCleaner(dir, week, quiet).RemoveExpired(cleanNow); err != nil {
		t.Fatal(err)
	}
	row, content := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	r := newRig(t, row)
	r.stock(row, content)
	r.deps.ArchiveDir = dir
	r.archive = dir
	if _, err := run(t, r, request()); err != nil {
		t.Fatalf("Run after the cleanup: %v", err)
	}
}

// blockedRun is a capture that stands still inside its first file until release is called.
type blockedRun struct {
	entered chan struct{}
	proceed chan struct{}
	done    chan runOutcome
	once    sync.Once
	outcome *runOutcome
}

type runOutcome struct {
	result capture.Result
	err    error
}

// startBlockedRun starts a capture in the background. It returns when the capture has opened its
// first file, so the archive is locked and holds the unfinished folder.
func startBlockedRun(t *testing.T, r *rig) *blockedRun {
	t.Helper()
	b := &blockedRun{entered: make(chan struct{}), proceed: make(chan struct{}), done: make(chan runOutcome, 1)}
	var enter sync.Once
	r.buffer.onOpen = func(string) {
		enter.Do(func() { close(b.entered) })
		<-b.proceed
	}
	go func() {
		result, err := capture.Run(context.Background(), r.deps, request())
		b.done <- runOutcome{result, err}
	}()
	t.Cleanup(func() { b.release() })
	<-b.entered
	return b
}

// release lets the capture go on, waits for its end and returns its outcome.
func (b *blockedRun) release() runOutcome {
	b.once.Do(func() {
		close(b.proceed)
		outcome := <-b.done
		b.outcome = &outcome
	})
	return *b.outcome
}

func blockedRig(t *testing.T) *rig {
	t.Helper()
	row, content := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	r := newRig(t, row)
	r.stock(row, content)
	return r
}

func TestRun_TwoCapturesAtOnce_TheSecondIsBusyAndTheFirstFinishes(t *testing.T) {
	// Catches: two captures writing into one archive (no lock, or a lock that does not exclude), a
	// busy capture that waits or does work before it is refused (the store must not be asked), and
	// a lock that is not released at the end, which would refuse every later capture.
	r := blockedRig(t)
	first := startBlockedRun(t, r)

	secondStore := &fakeStore{rows: r.store.rows}
	secondDeps := r.deps
	secondDeps.Store = secondStore
	secondDeps.Now = func() time.Time { return captureTime.Add(time.Minute) }
	result, err := capture.Run(context.Background(), secondDeps, request())

	if !errors.Is(err, capture.ErrBusy) {
		t.Fatalf("second capture: err = %v, want ErrBusy", err)
	}
	if !reflect.DeepEqual(result, capture.Result{}) || secondStore.calls != 0 {
		t.Fatalf("second capture: result %+v, store calls %d", result, secondStore.calls)
	}
	if got := entries(t, r.archive); !reflect.DeepEqual(got, []string{".lock", ".partial-" + captureID}) {
		t.Fatalf("archive holds %v while the first capture runs", got)
	}

	outcome := first.release()
	if outcome.err != nil || outcome.result.ID != captureID {
		t.Fatalf("first capture: %+v, %v", outcome.result, outcome.err)
	}
	third, err := capture.Run(context.Background(), secondDeps, request())
	if err != nil || third.ID != "capture-20261119T101600Z-c1" {
		t.Fatalf("capture after the first: %+v, %v (the lock must be free)", third, err)
	}
}

func TestRun_TheLockOfAnotherProcess_IsBusy(t *testing.T) {
	// Catches: a lock that is only a flag inside the process. The lock is taken on the lock file by
	// the test itself, which is what a capture of another process does.
	row, content := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	r := newRig(t, row)
	r.stock(row, content)
	if err := os.MkdirAll(r.archive, 0o750); err != nil {
		t.Fatal(err)
	}
	holdLock(t, r.archive)
	_, err := run(t, r, request())
	if !errors.Is(err, capture.ErrBusy) {
		t.Fatalf("err = %v, want ErrBusy", err)
	}
	if r.store.calls != 0 || len(r.buffer.openedPaths()) != 0 {
		t.Fatal("a busy capture did work")
	}
}

func TestRun_FailedRun_ReleasesTheLock(t *testing.T) {
	// Catches: a lock leaked on an error path. A run that ends in ErrNothingToCapture is
	// followed by a run that works.
	r := newRig(t)
	if _, err := run(t, r, request()); !errors.Is(err, capture.ErrNothingToCapture) {
		t.Fatalf("first run: err = %v", err)
	}
	row, content := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	r.store.rows = []state.FileRecord{row}
	r.stock(row, content)
	if _, err := run(t, r, request()); err != nil {
		t.Fatalf("second run: %v", err)
	}
}

func TestRemoveExpired_WhileACaptureRuns_LeavesItsFolderAndOldCapturesAlone(t *testing.T) {
	// Catches: a cleanup that deletes under a running capture. An expired capture and the
	// unfinished folder of the run exist; the cleanup runs in the middle of the capture, with a
	// time far in the future so that even the running folder would be expired by age. Neither
	// may go, and the capture must finish and keep its content.
	r := blockedRig(t)
	if err := os.MkdirAll(r.archive, 0o750); err != nil {
		t.Fatal(err)
	}
	makeDir(t, r.archive, "capture-20250101T000000Z-c1")
	first := startBlockedRun(t, r)

	err := capture.NewCleaner(r.archive, week, quiet).RemoveExpired(captureTime.Add(100 * 24 * time.Hour))

	if err != nil {
		t.Fatalf("RemoveExpired: %v", err)
	}
	want := []string{".lock", ".partial-" + captureID, "capture-20250101T000000Z-c1"}
	if got := entries(t, r.archive); !reflect.DeepEqual(got, want) {
		t.Fatalf("archive holds %v, want %v", got, want)
	}
	outcome := first.release()
	if outcome.err != nil || outcome.result.Copied != 1 {
		t.Fatalf("capture: %+v, %v", outcome.result, outcome.err)
	}
	paths, _ := tree(t, outcome.result.Dir)
	if len(paths) != 2 {
		t.Fatalf("capture holds %v, want its file and capture.json", paths)
	}
}
