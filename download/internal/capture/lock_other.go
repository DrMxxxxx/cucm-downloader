//go:build !linux

package capture

import (
	"errors"
	"fmt"
)

// lockPath refuses to lock on an operating system other than Linux.
//
// It touches no file and returns an error wrapping errors.ErrUnsupported, so a capture never runs
// without holding the lock.
func lockPath(string) (unlock func() error, err error) {
	return nil, fmt.Errorf("capture: lock: file locking on this operating system: %w", errors.ErrUnsupported)
}
