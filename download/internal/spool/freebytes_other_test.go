//go:build !linux

package spool_test

import (
	"errors"
	"testing"
)

func TestFreeBytes_OffLinux_ReturnsErrUnsupported(t *testing.T) {
	// Catches: a fake free-space figure off Linux, which would hide that the check does not work.
	s, _ := newSpool(t)
	got, err := s.FreeBytes()
	if !errors.Is(err, errors.ErrUnsupported) || got != 0 {
		t.Fatalf("FreeBytes = %d, %v, want 0 and ErrUnsupported", got, err)
	}
}
