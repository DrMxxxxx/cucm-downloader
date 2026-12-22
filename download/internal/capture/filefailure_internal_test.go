package capture

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// TestFileFailure_sentinel_missingOrAbort pins how fileFailure sorts every sentinel: an error of the
// file costs only the file, a node fault also blocks the node, everything else aborts the capture.
func TestFileFailure_sentinel_missingOrAbort(t *testing.T) {
	cases := []struct {
		name        string
		err         error
		wantAbort   bool
		wantBlocked bool
	}{
		{"spool-corrupt", spool.ErrCorrupt, false, false},
		{"spool-size-mismatch", spool.ErrSizeMismatch, false, false},
		{"spool-too-large", spool.ErrTooLarge, false, false},
		{"spool-invalid-name", spool.ErrInvalidName, false, false},
		{"cucm-file-gone", cucm.ErrFileGone, false, false},
		{"cucm-protocol", cucm.ErrProtocol, false, false},
		{"cucm-too-large", cucm.ErrTooLarge, false, false},
		{"wrapped-protocol", fmt.Errorf("get: %w", cucm.ErrProtocol), false, false},
		{"cucm-throttled", cucm.ErrThrottled, false, true},
		{"cucm-unavailable", cucm.ErrUnavailable, false, true},
		{"cucm-auth", cucm.ErrAuth, true, false},
		{"spool-not-writable", spool.ErrNotWritable, true, false},
		{"unknown", errors.New("boom"), true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := newTestSession()
			row := state.FileRecord{Key: state.FileKey{Node: "n1"}, Service: "svc", Name: "f.gz"}
			err := s.fileFailure(context.Background(), row, c.err)
			if (err != nil) != c.wantAbort {
				t.Fatalf("abort = %v (%v), want %v", err != nil, err, c.wantAbort)
			}
			if c.wantAbort {
				if !errors.Is(err, c.err) || len(s.result.Missing) != 0 {
					t.Fatalf("abort error %v, missing %v", err, s.result.Missing)
				}
				return
			}
			want := []Missing{{Node: "n1", Service: "svc", Name: "f.gz", Reason: c.err.Error()}}
			if len(s.result.Missing) != 1 || s.result.Missing[0] != want[0] {
				t.Fatalf("missing = %v, want %v", s.result.Missing, want)
			}
			if _, blocked := s.blocked["n1"]; blocked != c.wantBlocked {
				t.Fatalf("blocked = %v, want %v", blocked, c.wantBlocked)
			}
		})
	}
}

// TestFileFailure_cancelledContext_abortsBeforeAnySentinel pins that ctx.Err() wins over a file error.
func TestFileFailure_cancelledContext_abortsBeforeAnySentinel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s := newTestSession()
	err := s.fileFailure(ctx, state.FileRecord{}, cucm.ErrFileGone)
	if !errors.Is(err, context.Canceled) || len(s.result.Missing) != 0 {
		t.Fatalf("err = %v, missing = %v", err, s.result.Missing)
	}
}

func newTestSession() *session {
	return &session{
		deps:    Deps{Log: slog.New(slog.NewTextHandler(io.Discard, nil))},
		blocked: make(map[string]string), result: Result{Missing: []Missing{}},
	}
}
