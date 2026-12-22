//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

const serviceLockMode = 0o600

// lockStateDir takes the exclusive flock on service.lock in stateDir without waiting, creating the
// file if needed. The file is never deleted: the kernel drops the lock when the process ends.
//
// On success it returns file.Close as the release function. If the file cannot be opened it returns
// errStateDirNotWritable, and if another process holds the lock errServiceRunning. Any other flock
// error is returned as it is, and the file is closed on every failure.
func lockStateDir(stateDir string) (unlock func() error, err error) {
	path := filepath.Join(stateDir, serviceLockName)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, serviceLockMode)
	if err != nil {
		return nil, fmt.Errorf("%w: %s (uid %d): %v", errStateDirNotWritable, path, os.Getuid(), err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		closeErr := file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errors.Join(
				fmt.Errorf("%w: %s; only one service may use a state_dir", errServiceRunning, path), closeErr)
		}
		return nil, fmt.Errorf("lock %s: %w", path, errors.Join(err, closeErr))
	}
	return file.Close, nil
}
