//go:build !linux

package main

import (
	"errors"
	"testing"
)

func TestSetServiceUmask_OffLinux_FailsWithErrUnsupported(t *testing.T) {
	// Catches: a stub that returns nil, so the service starts without the umask that the shared
	// buffer relies on, and an error that callers cannot recognise as "unsupported".
	if err := setServiceUmask(); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("setServiceUmask = %v, want errors.ErrUnsupported", err)
	}
}
