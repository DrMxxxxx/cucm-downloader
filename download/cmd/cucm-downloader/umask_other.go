//go:build !linux

package main

import (
	"errors"
	"fmt"
)

// setServiceUmask always fails: the service and the capture rely on the umask of Linux, so other
// systems must not pretend that the buffer permissions are set.
func setServiceUmask() error {
	return fmt.Errorf("set the service umask: %w", errors.ErrUnsupported)
}
