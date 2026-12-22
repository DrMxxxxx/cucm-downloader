//go:build linux

package spool

import (
	"fmt"
	"syscall"
)

// FreeBytes returns the space available to this process on the file system of the root.
//
// It returns the error of the system call, if any.
func (s *Spool) FreeBytes() (uint64, error) {
	var stats syscall.Statfs_t
	if err := syscall.Statfs(s.root, &stats); err != nil {
		return 0, fmt.Errorf("spool: free bytes of %s: %w", s.root, err)
	}
	// Bavail counts blocks of the fundamental size Frsize, which Bsize can differ from.
	blockSize := uint64(stats.Frsize)
	if blockSize == 0 {
		blockSize = uint64(stats.Bsize)
	}
	return stats.Bavail * blockSize, nil
}
