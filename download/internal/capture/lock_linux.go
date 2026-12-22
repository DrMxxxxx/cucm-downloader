//go:build linux

package capture

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// lockPath creates the lock file at path if needed and takes its exclusive flock without waiting.
//
// On success it returns file.Close as the release function. On failure it closes the file and
// returns ErrBusy if the lock is already held.
func lockPath(path string) (unlock func() error, err error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, lockMode)
	if err != nil {
		return nil, fmt.Errorf("capture: lock: %w", err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		closeErr := file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errors.Join(ErrBusy, closeErr)
		}
		return nil, fmt.Errorf("capture: lock: %w", errors.Join(err, closeErr))
	}
	return file.Close, nil
}
