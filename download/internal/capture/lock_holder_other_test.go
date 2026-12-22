//go:build !linux

package capture_test

import "testing"

// holdLock only compiles here: the archive lock exists on Linux only, so the tests that
// need a foreign lock cannot run on another operating system.
func holdLock(t *testing.T, _ string) {
	t.Helper()
	t.Skip("the archive lock is supported on Linux only")
}
