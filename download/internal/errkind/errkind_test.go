package errkind_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/errkind"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

func TestOf_Sentinel_Kind(t *testing.T) {
	// Catches: a sentinel mapped to the wrong kind, or not found when wrapped.
	tests := []struct {
		name string
		err  error
		want errkind.Kind
	}{
		{"auth", cucm.ErrAuth, errkind.Auth},
		{"throttled", cucm.ErrThrottled, errkind.NodeFault},
		{"unavailable", cucm.ErrUnavailable, errkind.NodeFault},
		{"not writable", spool.ErrNotWritable, errkind.BufferUnwritable},
		{"file gone", cucm.ErrFileGone, errkind.FileGone},
		{"cucm too large", cucm.ErrTooLarge, errkind.TooLarge},
		{"spool too large", spool.ErrTooLarge, errkind.TooLarge},
		{"corrupt", spool.ErrCorrupt, errkind.Corrupt},
		{"size mismatch", spool.ErrSizeMismatch, errkind.SizeMismatch},
		{"invalid name", spool.ErrInvalidName, errkind.InvalidName},
		{"protocol", cucm.ErrProtocol, errkind.Protocol},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := errkind.Of(test.err); got != test.want {
				t.Fatalf("Of(plain) = %d, want %d", got, test.want)
			}
			wrapped := fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", test.err))
			if got := errkind.Of(wrapped); got != test.want {
				t.Fatalf("Of(wrapped) = %d, want %d", got, test.want)
			}
		})
	}
}

func TestOf_NilAndPlainError_Other(t *testing.T) {
	// Catches: nil or an unknown error being classified as a fault.
	if got := errkind.Of(nil); got != errkind.Other {
		t.Fatalf("Of(nil) = %d", got)
	}
	if got := errkind.Of(errors.New("unrelated")); got != errkind.Other {
		t.Fatalf("Of(plain) = %d", got)
	}
}

func TestOf_TwoSentinels_EarlierKindWins(t *testing.T) {
	// Catches: a changed check order. A joined error holds both sentinels; the earlier kind must win
	// whichever side is joined first.
	tests := []struct {
		name  string
		first error
		later error
		want  errkind.Kind
	}{
		{"auth over node fault", cucm.ErrAuth, cucm.ErrThrottled, errkind.Auth},
		{"node fault over buffer", cucm.ErrUnavailable, spool.ErrNotWritable, errkind.NodeFault},
		{"buffer over file gone", spool.ErrNotWritable, cucm.ErrFileGone, errkind.BufferUnwritable},
		{"file gone over too large", cucm.ErrFileGone, spool.ErrTooLarge, errkind.FileGone},
		{"too large over corrupt", cucm.ErrTooLarge, spool.ErrCorrupt, errkind.TooLarge},
		{"corrupt over size mismatch", spool.ErrCorrupt, spool.ErrSizeMismatch, errkind.Corrupt},
		{"size mismatch over invalid name", spool.ErrSizeMismatch, spool.ErrInvalidName, errkind.SizeMismatch},
		{"invalid name over protocol", spool.ErrInvalidName, cucm.ErrProtocol, errkind.InvalidName},
		{"protocol over plain", cucm.ErrProtocol, errors.New("x"), errkind.Protocol},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := errkind.Of(errors.Join(test.first, test.later)); got != test.want {
				t.Fatalf("Of(first, later) = %d, want %d", got, test.want)
			}
			if got := errkind.Of(errors.Join(test.later, test.first)); got != test.want {
				t.Fatalf("Of(later, first) = %d, want %d", got, test.want)
			}
		})
	}
}

func TestBelongsToFile_Error_Result(t *testing.T) {
	// Catches: a node-wide fault treated as a fault of one file, which would skip the file and
	// hide an outage, or a file fault treated as node-wide.
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"auth", cucm.ErrAuth, false},
		{"throttled", cucm.ErrThrottled, false},
		{"unavailable", cucm.ErrUnavailable, false},
		{"not writable", spool.ErrNotWritable, false},
		{"other", errors.New("x"), false},
		{"nil", nil, false},
		{"file gone", cucm.ErrFileGone, true},
		{"cucm too large", cucm.ErrTooLarge, true},
		{"spool too large", spool.ErrTooLarge, true},
		{"corrupt", spool.ErrCorrupt, true},
		{"size mismatch", spool.ErrSizeMismatch, true},
		{"invalid name", spool.ErrInvalidName, true},
		{"protocol", cucm.ErrProtocol, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := errkind.BelongsToFile(test.err); got != test.want {
				t.Fatalf("BelongsToFile = %v, want %v", got, test.want)
			}
		})
	}
}
