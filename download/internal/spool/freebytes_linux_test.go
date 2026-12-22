//go:build linux

package spool_test

import "testing"

func TestFreeBytes_OnTheDataDirectory_IsPositive(t *testing.T) {
	// Catches: a zero result from a wrong statfs conversion, which would pause downloads forever.
	s, _ := newSpool(t)
	got, err := s.FreeBytes()
	if err != nil || got == 0 {
		t.Fatalf("FreeBytes = %d, %v", got, err)
	}
}
