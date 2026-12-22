//go:build linux

package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

// holdLockFromOutside takes the flock of the service lock file with its own file, without the code
// under test, and releases it when the test ends. A second open of the file conflicts with it, as
// the lock belongs to the open file, not to the process.
func holdLockFromOutside(t *testing.T, stateDir string) {
	t.Helper()
	file, err := os.OpenFile(filepath.Join(stateDir, serviceLockName), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
}

func TestLockStateDir_SecondLockWhileHeld_ReturnsErrServiceRunningNamingThePath(t *testing.T) {
	// Catches: a second service that gets the lock, a conflict reported as another error (exit 1
	// instead of 78), and a message that does not name the file the operator must look at.
	dir := t.TempDir()
	unlock, err := lockStateDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unlock() })

	second, err := lockStateDir(dir)
	if !errors.Is(err, errServiceRunning) || second != nil {
		t.Fatalf("second lock: unlock=%v err=%v, want nil and errServiceRunning", second != nil, err)
	}
	if errors.Is(err, errStateDirNotWritable) {
		t.Fatalf("a held lock must not be reported as an unwritable directory: %v", err)
	}
	if want := filepath.Join(dir, "service.lock"); !strings.Contains(err.Error(), want) {
		t.Fatalf("err = %q, want it to name %q", err, want)
	}
}

func TestLockStateDir_AfterUnlock_CanBeTakenAgainAndTheFileStays(t *testing.T) {
	// Catches: an unlock that keeps the lock (the next start would fail), and a lock file that is
	// deleted (a deleted file lets a second service lock a new file next to the old one).
	dir := t.TempDir()
	unlock, err := lockStateDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := unlock(); err != nil {
		t.Fatal(err)
	}
	again, err := lockStateDir(dir)
	if err != nil {
		t.Fatalf("lock after unlock: %v", err)
	}
	if err := again(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "service.lock")); err != nil {
		t.Fatalf("the lock file must stay after the unlock: %v", err)
	}
}

func TestLockStateDir_DirectoryCannotBeOpened_ReturnsErrStateDirNotWritableNamingPathAndUID(t *testing.T) {
	// Catches: an unopenable lock file reported as a held lock or as a plain error (exit 1, a
	// restart loop), and a message without the path and the UID. A regular file stands in for the
	// state directory, which fails the same way for root.
	blocker := filepath.Join(t.TempDir(), "plainfile")
	mustWrite(t, blocker, "x")
	unlock, err := lockStateDir(filepath.Join(blocker, "state"))
	if !errors.Is(err, errStateDirNotWritable) || unlock != nil {
		t.Fatalf("unlock=%v err=%v, want nil and errStateDirNotWritable", unlock != nil, err)
	}
	if errors.Is(err, errServiceRunning) {
		t.Fatalf("an unopenable directory must not be reported as a running service: %v", err)
	}
	for _, want := range []string{filepath.Join(blocker, "state", "service.lock"), fmt.Sprintf("(uid %d)", os.Getuid())} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %q, want it to contain %q", err, want)
		}
	}
}

// treeOf lists every path below root, relative and sorted.
func treeOf(t *testing.T, root string) []string {
	t.Helper()
	var paths []string
	err := filepath.WalkDir(root, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path != root {
			rel, relErr := filepath.Rel(root, path)
			if relErr != nil {
				return relErr
			}
			paths = append(paths, rel)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(paths)
	return paths
}

func TestRun_LockHeldFromOutside_Returns78AndTouchesNeitherDataNorState(t *testing.T) {
	// Catches: a second service that starts, the lock taken after spool.New or CleanTemp (a second
	// service would delete the temporary files of the first one), a state.db created before the
	// lock, an exit code other than 78 (a restart loop is accepted only for 78) and a silent exit.
	configPath, stateDir := writeConfig(t)
	dataDir := filepath.Join(filepath.Dir(configPath), "data")
	staleTemp := filepath.Join(dataDir, ".tmp", "inflight.part")
	mustMkdir(t, filepath.Dir(staleTemp))
	mustWrite(t, staleTemp, "bytes of the running service")
	holdLockFromOutside(t, stateDir)

	code, stdout, stderr := execute("run", "--config", configPath)

	if code != exitConfig || stdout != "" {
		t.Fatalf("code=%d stdout=%q stderr=%q, want 78 and no stdout", code, stdout, stderr)
	}
	for _, want := range []string{"another service holds the lock", filepath.Join(stateDir, "service.lock")} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr lacks %q: %s", want, stderr)
		}
	}
	if got, err := os.ReadFile(staleTemp); err != nil || string(got) != "bytes of the running service" {
		t.Fatalf("the temporary file of the other service was touched: %q, %v", got, err)
	}
	if got, want := treeOf(t, dataDir), []string{".tmp", filepath.Join(".tmp", "inflight.part")}; !slices.Equal(got, want) {
		t.Fatalf("data dir = %v, want %v", got, want)
	}
	if got, want := treeOf(t, stateDir), []string{"service.lock"}; !slices.Equal(got, want) {
		t.Fatalf("state dir = %v, want %v (no state.db)", got, want)
	}
}

func TestRun_FailedStart_ReleasesTheLock(t *testing.T) {
	// Catches: a lock that stays held after run returned with an error (the next start of a restart
	// loop would report "another service"). The run fails at the data directory, after the lock was
	// taken, so the exit 78 comes from the storage check and not from the lock.
	dir := t.TempDir()
	blocker := filepath.Join(dir, "plainfile")
	mustWrite(t, blocker, "x")
	stateDir := filepath.Join(dir, "state")
	mustMkdir(t, stateDir)
	configPath := filepath.Join(dir, "config.yaml")
	mustWrite(t, configPath, "data_dir: "+filepath.Join(blocker, "data")+"\nstate_dir: "+stateDir+`
clusters:
  - name: cucm1
    publisher: cucm1.example.test
    services:
      - name: SDL
        list_interval: 60s
        priority: 1
`)

	code, _, stderr := execute("run", "--config", configPath)
	if code != exitConfig || !strings.Contains(stderr, "storage not writable") {
		t.Fatalf("code=%d stderr=%q, want 78 from the storage check", code, stderr)
	}
	unlock, err := lockStateDir(stateDir)
	if err != nil {
		t.Fatalf("the lock was not released after the failed run: %v", err)
	}
	if err := unlock(); err != nil {
		t.Fatal(err)
	}
}

func TestRun_StatusAndHealth_WorkWhileTheServiceLockIsHeld(t *testing.T) {
	// Catches: status or health that take the service lock (they would fail or block while the
	// service runs, which is when they are used). A fresh heartbeat makes health healthy, so the
	// exit code 0 can only come from a command that ignored the lock.
	configPath, stateDir := writeConfig(t)
	store := openSeed(t, stateDir)
	if err := store.Heartbeat(ctx, time.Now()); err != nil {
		t.Fatal(err)
	}
	holdLockFromOutside(t, stateDir)

	for _, args := range [][]string{{"status"}, {"status", "--json"}, {"health"}} {
		code, _, stderr := execute(append(args, "--config", configPath)...)
		if code != exitOK || stderr != "" {
			t.Errorf("%v: code=%d stderr=%q, want 0 and no stderr", args, code, stderr)
		}
	}
}
