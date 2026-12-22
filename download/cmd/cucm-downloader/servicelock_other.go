//go:build !linux

package main

import (
	"errors"
	"fmt"
)

// lockStateDir always fails: the service lock relies on flock of Linux, and other systems must not
// pretend that a second service is excluded.
func lockStateDir(string) (unlock func() error, err error) {
	return nil, fmt.Errorf("service lock: %w", errors.ErrUnsupported)
}
