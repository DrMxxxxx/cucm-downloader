//go:build !linux

package capture

import (
	"errors"
	"os"
	"testing"
)

func TestLockArchive_OffLinux_ReturnsErrUnsupportedNilUnlockAndCreatesNoFile(t *testing.T) {
	// Catches: a lock that pretends to succeed, so a capture runs without the lock, a non-nil unlock
	// that a caller might call, an error that does not wrap errors.ErrUnsupported, and a stray lock
	// file left in the archive folder. Written for the platforms that the container cannot run.
	dir := t.TempDir()
	unlock, err := lockArchive(dir)
	if !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("err = %v, want errors.ErrUnsupported", err)
	}
	if unlock != nil {
		t.Error("unlock is not nil")
	}
	entries, readErr := os.ReadDir(dir)
	if readErr != nil || len(entries) != 0 {
		t.Fatalf("archive folder = %v, %v; want empty", entries, readErr)
	}
}
