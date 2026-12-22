package live_test

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logcapture"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

// The hash that the entry stores after a step is the one the scanner took while the bytes
// streamed in. The staged file is not read for it. All data is synthetic.

// zeroingFiles wraps the spool. After every Stage it overwrites the staged file with zero bytes of
// the same length, so a hash that is read back from the staged file is the hash of zeros. It counts
// the bytes that AppendLive reads from the staged file.
type zeroingFiles struct {
	live.Files
	root     string
	staged   int
	appended int64
}

func (z *zeroingFiles) Stage(src io.Reader, o spool.StageOptions) (*spool.Staged, error) {
	staged, err := z.Files.Stage(src, o)
	if err != nil {
		return nil, err
	}
	z.staged++
	entries, err := os.ReadDir(filepath.Join(z.root, ".tmp"))
	if err != nil || len(entries) != 1 {
		return nil, io.ErrUnexpectedEOF
	}
	name := filepath.Join(z.root, ".tmp", entries[0].Name())
	if err := os.WriteFile(name, make([]byte, staged.Size), 0o600); err != nil {
		return nil, err
	}
	return staged, nil
}

func (z *zeroingFiles) AppendLive(relPath string, src io.Reader, create bool) (int64, error) {
	return z.Files.AppendLive(relPath, &countingReader{source: src, count: &z.appended}, create)
}

type countingReader struct {
	source io.Reader
	count  *int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.source.Read(p)
	*c.count += int64(n)
	return n, err
}

// zeroedRig is a rig whose mirror stages through a zeroingFiles.
func zeroedRig(t *testing.T) (*rig, *zeroingFiles) {
	t.Helper()
	r := newRig(t, nil)
	wrapped := &zeroingFiles{Files: r.spool, root: r.root}
	r.files = wrapped
	r.logs = logcapture.New()
	r.mirror = live.NewMirror(live.MirrorDeps{Store: r.store, Files: wrapped, MaxContentBytes: maxContent, MaxAges: config.MaxAges{Default: 24 * time.Hour}, Log: r.logs.Logger()})
	return r, wrapped
}

type hashStep struct {
	name       string
	absorb     bool
	text       string
	wantOffset int64
	// wantHashed is the remote text whose SHA-256 the entry must store: the first wantOffset bytes.
	wantHashed string
}

func TestPrefixHash_AfterGrowthRewriteAndSeal_IsTheHashOfTheRemoteBytesNotOfTheStagedFile(t *testing.T) {
	// Each step lists the content, the offset worked out by hand (the end of the last complete line, or
	// the whole content for a seal) and the text whose hash must be stored. The staged file holds
	// zeros, so a hash that comes from a second read of it differs from the hash of the remote
	// bytes. Catches: a prefix hash read from the staged file (the zeros are hashed), a snapshot at
	// the wrong offset (the last line feed, the end, the prefix), a stale hash kept when the offset
	// moved, and a hash that includes the line feed that a seal adds.
	cases := []struct {
		name  string
		steps []hashStep
	}{
		{"growth-and-kept-prefix", []hashStep{
			{name: "first sight", text: "L1\nL2\npart", wantOffset: 6, wantHashed: "L1\nL2\n"},
			{name: "two more lines", text: "L1\nL2\nL3\nL4\npa", wantOffset: 12, wantHashed: "L1\nL2\nL3\nL4\n"},
			{name: "only a longer tail", text: "L1\nL2\nL3\nL4\npartial", wantOffset: 12, wantHashed: "L1\nL2\nL3\nL4\n"},
			{name: "the tail is finished", text: "L1\nL2\nL3\nL4\npartial\n", wantOffset: 20, wantHashed: "L1\nL2\nL3\nL4\npartial\n"},
		}},
		{"first-sight-without-a-line-feed", []hashStep{
			{name: "first sight", text: "abc", wantOffset: 0, wantHashed: ""},
			{name: "the line completes", text: "abc\nd", wantOffset: 4, wantHashed: "abc\n"},
		}},
		{"rewrite-by-other-bytes-and-by-truncation", []hashStep{
			{name: "first sight", text: "L1\nL2\n", wantOffset: 6, wantHashed: "L1\nL2\n"},
			{name: "other bytes", text: "X1\nX2\nX3\ntail", wantOffset: 9, wantHashed: "X1\nX2\nX3\n"},
			{name: "shorter and without line feed", text: "Z", wantOffset: 0, wantHashed: ""},
			{name: "grows again after the rewrite", text: "Z1\nZ2\nrest", wantOffset: 6, wantHashed: "Z1\nZ2\n"},
		}},
		{"seal-without-a-final-line-feed", []hashStep{
			{name: "first sight", text: "L1\nL2\npart", wantOffset: 6, wantHashed: "L1\nL2\n"},
			{name: "seal", absorb: true, text: "L1\nL2\nL3\nL4", wantOffset: 11, wantHashed: "L1\nL2\nL3\nL4"},
		}},
		{"seal-with-a-final-line-feed", []hashStep{
			{name: "first sight", text: "L1\nL2\n", wantOffset: 6, wantHashed: "L1\nL2\n"},
			{name: "seal", absorb: true, text: "L1\nL2\nL3\n", wantOffset: 9, wantHashed: "L1\nL2\nL3\n"},
		}},
		{"seal-of-an-entry-that-took-nothing", []hashStep{
			{name: "seal", absorb: true, text: "A\nB", wantOffset: 3, wantHashed: "A\nB"},
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r, files := zeroedRig(t)
			for number, step := range c.steps {
				now := t0.Add(time.Duration(number) * time.Minute)
				if step.absorb {
					if number == 0 {
						r.list(callLog, "m0", 0)
					}
					r.absorb(t, step.text, now)
				} else {
					r.refresh(callLog, "m"+string(rune('1'+number)), step.text, now)
				}
				entry := r.entry(callLog)
				if entry.Offset != step.wantOffset || entry.PrefixSHA256 != sum(step.wantHashed) {
					t.Fatalf("step %d (%s): offset %d, hash %s; want offset %d, hash of %q (%s)",
						number+1, step.name, entry.Offset, entry.PrefixSHA256, step.wantOffset, step.wantHashed, sum(step.wantHashed))
				}
			}
			if files.staged != len(c.steps) {
				t.Fatalf("%d files were staged, want %d, so the zeroing was in effect for every step", files.staged, len(c.steps))
			}
		})
	}
}

func TestPrefixHash_StagedFileIsReadOnlyForTheBytesThatAreAppended(t *testing.T) {
	// The first refresh appends "L1\nL2\n" (6 bytes), the second the new lines "L3\nL4\n" (6 bytes).
	// The staged file of the second refresh holds 14 bytes in all. Expected by hand: AppendLive reads
	// 6 + 6 = 12 bytes from staged files in total, and the appended file holds zeros, which proves that
	// the zeroed staged file was the source of the append and the hash did not depend on it. Catches: a
	// second read of the staged prefix that goes through the append path, a re-read of bytes that were
	// appended before, and a test that did not zero anything.
	r, files := zeroedRig(t)
	r.refresh(callLog, "m1", "L1\nL2\npart", t0)
	r.refresh(callLog, "m2", "L1\nL2\nL3\nL4\npa", t0.Add(time.Minute))
	if files.appended != 12 {
		t.Fatalf("AppendLive read %d bytes from staged files, want 12", files.appended)
	}
	if got, want := r.read(relFirst), strings.Repeat("\x00", 12); got != want {
		t.Fatalf("live file = %q, want 12 zero bytes (the zeroed staged content)", got)
	}
	if entry := r.entry(callLog); entry.PrefixSHA256 != sum("L1\nL2\nL3\nL4\n") || entry.Offset != 12 {
		t.Fatalf("entry = %+v, want the hash of the real remote bytes", entry)
	}
}
