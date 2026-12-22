//go:build linux

package main

import (
	"syscall"
	"testing"
)

func TestSetServiceUmask_OnLinux_SetsGroupWriteAndBlocksOthers(t *testing.T) {
	// Catches: a umask that is not applied, or a wrong value that hides the logs tree from the
	// Elastic Agent group (0o022) or opens it to others (0o000).
	previous := syscall.Umask(0o077)
	t.Cleanup(func() { syscall.Umask(previous) })

	if err := setServiceUmask(); err != nil {
		t.Fatal(err)
	}
	if got := syscall.Umask(0o077); got != 0o007 {
		t.Fatalf("umask = %#o, want 0o007", got)
	}
}
