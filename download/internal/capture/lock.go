package capture

import (
	"path/filepath"
)

const (
	lockName = ".lock"
	lockMode = 0o640
)

// lockArchive takes the exclusive lock of the archive without waiting.
//
// dir is the archive folder and must exist. The lock belongs to the open file, so the kernel
// releases it if the process dies.
//
// It returns the function that releases the lock, ErrBusy if the lock is already held, an error
// wrapping fs.ErrNotExist if dir does not exist (Linux only), and an error wrapping
// errors.ErrUnsupported on an operating system other than Linux, where no lock is implemented. The
// latter creates no file and does not look at dir.
func lockArchive(dir string) (unlock func() error, err error) {
	return lockPath(filepath.Join(dir, lockName))
}
