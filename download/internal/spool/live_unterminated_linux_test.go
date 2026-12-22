//go:build linux

package spool_test

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// A name that is no regular file must not be opened: a FIFO would block the open for ever, and a
// symbolic link would lead out of live/. The sweep calls LiveUnterminated under the lock of an entry,
// so a blocked call would stop the sweep.

func TestLiveUnterminated_Fifo_ReturnsFalseWithoutBlocking(t *testing.T) {
	// Catches: an Open of the FIFO before the file type is known (the open of a FIFO with no writer
	// blocks), and a FIFO taken for a file that ends without a line feed.
	s, root := newSpool(t)
	dir := filepath.Join(root, "live", "lab", "cucm1", "CiscoCallManager")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(dir, "pipe~g1.txt"), 0o600); err != nil {
		t.Fatal(err)
	}
	type answer struct {
		unterminated bool
		err          error
	}
	done := make(chan answer, 1)
	go func() {
		got, err := s.LiveUnterminated("live/lab/cucm1/CiscoCallManager/pipe~g1.txt")
		done <- answer{got, err}
	}()
	select {
	case got := <-done:
		if got.unterminated || got.err != nil {
			t.Fatalf("LiveUnterminated of a FIFO = %v, %v; want false, nil", got.unterminated, got.err)
		}
	case <-time.After(10 * time.Second):
		// Unblock the stuck goroutine so that the test binary can end: open the FIFO for writing.
		if f, err := os.OpenFile(filepath.Join(dir, "pipe~g1.txt"), os.O_WRONLY, 0); err == nil {
			_ = f.Close()
		}
		t.Fatal("LiveUnterminated of a FIFO blocks")
	}
}

func TestLiveUnterminated_SymbolicLink_IsNotFollowed(t *testing.T) {
	// The link points to a file that ends without a line feed, once inside the root and once outside.
	// A link is no live file: the answer is false and nil, as for any file that is not regular.
	// Catches: a check that follows the link (it would answer true for the target, or fail with an
	// escape error for the target outside the root).
	s, root := newSpool(t)
	dir := filepath.Join(root, "live", "lab", "cucm1", "CiscoCallManager")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	inside := filepath.Join(root, "logs", "target.txt")
	outside := filepath.Join(t.TempDir(), "target.txt")
	for _, target := range []string{inside, outside} {
		if err := os.WriteFile(target, []byte("L1\nL2"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for name, target := range map[string]string{"inside~g1.txt": inside, "outside~g1.txt": outside} {
		if err := os.Symlink(target, filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
		got, err := s.LiveUnterminated("live/lab/cucm1/CiscoCallManager/" + name)
		if got || err != nil {
			t.Errorf("LiveUnterminated of the link %s = %v, %v; want false, nil", name, got, err)
		}
	}
}

func TestLiveUnterminated_Directory_ReturnsFalse(t *testing.T) {
	// Catches: a folder that is opened and read (the read of a directory fails, so the sweep would
	// log a failed check for every folder-named path) or taken for an incomplete file.
	s, root := newSpool(t)
	if err := os.MkdirAll(filepath.Join(root, "live", "lab", "cucm1", "CiscoCallManager", "folder~g1.txt"), 0o755); err != nil {
		t.Fatal(err)
	}
	got, err := s.LiveUnterminated("live/lab/cucm1/CiscoCallManager/folder~g1.txt")
	if got || err != nil {
		t.Fatalf("LiveUnterminated of a directory = %v, %v; want false, nil", got, err)
	}
}
