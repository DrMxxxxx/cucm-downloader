package spool_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

func sha(text string) string {
	digest := sha256.Sum256([]byte(text))
	return hex.EncodeToString(digest[:])
}

func stagePlainExact(size int64) spool.StageOptions {
	return spool.StageOptions{
		Encoding: spool.EncodingPlain, ExpectedSourceSize: size, MinSourceSize: spool.SizeNotSet, MaxContentBytes: limit,
	}
}

func stagePlainMin(size int64) spool.StageOptions {
	return spool.StageOptions{
		Encoding: spool.EncodingPlain, ExpectedSourceSize: spool.SizeNotSet, MinSourceSize: size, MaxContentBytes: limit,
	}
}

func stageGzipExact(size int64) spool.StageOptions {
	return spool.StageOptions{
		Encoding: spool.EncodingGzip, ExpectedSourceSize: size, MinSourceSize: spool.SizeNotSet, MaxContentBytes: limit,
	}
}

// mustStage stages a source and fails the test on an error. The staged file is closed at the end.
func mustStage(t *testing.T, s *spool.Spool, src io.Reader, o spool.StageOptions) *spool.Staged {
	t.Helper()
	staged, err := s.Stage(src, o)
	if err != nil {
		t.Fatalf("Stage: %v", err)
	}
	t.Cleanup(func() { _ = staged.Close() })
	return staged
}

func readSection(t *testing.T, r io.Reader) string {
	t.Helper()
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestStage_PlainWithMinimumSize_DeliveringExactlyTheMinimumSucceeds(t *testing.T) {
	// n: 10 bytes listed, 10 delivered. Catches: a minimum check that is "more than", and wrong
	// Size, SourceSize or hash.
	s, _ := newSpool(t)
	text := "0123456789"
	staged := mustStage(t, s, strings.NewReader(text), stagePlainMin(10))
	if staged.Size != 10 || staged.SourceSize != 10 || staged.SHA256 != sha(text) {
		t.Fatalf("staged = %+v, want size 10, source size 10, sha of the text", staged)
	}
	if got := readSection(t, staged.Section(0, 10)); got != text {
		t.Fatalf("content = %q", got)
	}
}

func TestStage_PlainWithMinimumSize_DeliveringMoreIsNormal(t *testing.T) {
	// n + 1: a growing file delivers more than its listing said. Catches: an exact check
	// where a minimum is meant, which would refuse every file that grew during the transfer.
	s, _ := newSpool(t)
	text := "0123456789A"
	staged := mustStage(t, s, strings.NewReader(text), stagePlainMin(10))
	if staged.Size != 11 || staged.SourceSize != 11 || staged.SHA256 != sha(text) {
		t.Fatalf("staged = %+v, want size 11", staged)
	}
}

func TestStage_PlainWithMinimumSize_DeliveringLessIsASizeMismatchAndLeavesNoFile(t *testing.T) {
	// n - 1. Catches: a missing minimum check (a truncated transfer would be mirrored), a wrong
	// error, and a temporary file that stays.
	s, root := newSpool(t)
	staged, err := s.Stage(strings.NewReader("012345678"), stagePlainMin(10))
	if !errors.Is(err, spool.ErrSizeMismatch) || staged != nil {
		t.Fatalf("Stage = %v, %v; want nil and ErrSizeMismatch", staged, err)
	}
	if got := entries(t, root, ".tmp"); len(got) != 0 {
		t.Fatalf(".tmp holds %v, want nothing", got)
	}
}

func TestStage_PlainWithMinimumZero_AcceptsAnEmptySource(t *testing.T) {
	// 0 is a valid size, not "not set". Catches: a minimum of 0 that counts as unset and so makes
	// both options unset (ErrInvalidOptions), and a wrong hash of no bytes.
	s, _ := newSpool(t)
	staged := mustStage(t, s, strings.NewReader(""), stagePlainMin(0))
	if staged.Size != 0 || staged.SourceSize != 0 || staged.SHA256 != shaEmpty {
		t.Fatalf("staged = %+v, want an empty file", staged)
	}
}

func TestStage_PlainWithExpectedSize_NeedsExactlyThatManyBytes(t *testing.T) {
	// n - 1, n, n + 1 against the exact check of Put. Catches: an exact check that behaves as a
	// minimum, or as a maximum.
	cases := []struct {
		name    string
		text    string
		wantErr error
	}{
		{"one-byte-less", "012345678", spool.ErrSizeMismatch},
		{"exact", "0123456789", nil},
		{"one-byte-more", "0123456789A", spool.ErrSizeMismatch},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, root := newSpool(t)
			staged, err := s.Stage(strings.NewReader(c.text), stagePlainExact(10))
			if !errors.Is(err, c.wantErr) {
				t.Fatalf("err = %v, want %v", err, c.wantErr)
			}
			if err != nil {
				if got := entries(t, root, ".tmp"); len(got) != 0 {
					t.Fatalf(".tmp holds %v after an error", got)
				}
				return
			}
			defer staged.Close()
			if staged.Size != 10 {
				t.Fatalf("Size = %d, want 10", staged.Size)
			}
		})
	}
}

func TestStage_InvalidOptions_ReturnErrInvalidOptionsBeforeAnythingIsRead(t *testing.T) {
	// Decision 2: exactly one of ExpectedSourceSize and MinSourceSize must be >= 0. The zero value
	// sets both to 0, which is two values. Catches: a zero StageOptions that is accepted, both set,
	// none set, a missing limit, an unknown encoding and a nil source, and a source that is read
	// or a temporary file that is made although the options are invalid.
	cases := []struct {
		name    string
		options spool.StageOptions
		source  io.Reader
	}{
		{"zero-value", spool.StageOptions{}, strings.NewReader("x")},
		{"both-set", spool.StageOptions{Encoding: spool.EncodingPlain, ExpectedSourceSize: 1, MinSourceSize: 1, MaxContentBytes: limit}, strings.NewReader("x")},
		{"both-zero", spool.StageOptions{Encoding: spool.EncodingPlain, ExpectedSourceSize: 0, MinSourceSize: 0, MaxContentBytes: limit}, strings.NewReader("x")},
		{"neither-set", spool.StageOptions{Encoding: spool.EncodingPlain, ExpectedSourceSize: spool.SizeNotSet, MinSourceSize: spool.SizeNotSet, MaxContentBytes: limit}, strings.NewReader("x")},
		{"no-limit", spool.StageOptions{Encoding: spool.EncodingPlain, ExpectedSourceSize: spool.SizeNotSet, MinSourceSize: 1}, strings.NewReader("x")},
		{"negative-limit", spool.StageOptions{Encoding: spool.EncodingPlain, ExpectedSourceSize: spool.SizeNotSet, MinSourceSize: 1, MaxContentBytes: -1}, strings.NewReader("x")},
		{"unknown-encoding", spool.StageOptions{Encoding: "zip", ExpectedSourceSize: spool.SizeNotSet, MinSourceSize: 1, MaxContentBytes: limit}, strings.NewReader("x")},
		{"no-encoding", spool.StageOptions{ExpectedSourceSize: spool.SizeNotSet, MinSourceSize: 1, MaxContentBytes: limit}, strings.NewReader("x")},
		{"nil-source", stagePlainMin(1), nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, root := newSpool(t)
			staged, err := s.Stage(c.source, c.options)
			if !errors.Is(err, spool.ErrInvalidOptions) || staged != nil {
				t.Fatalf("Stage = %v, %v; want nil and ErrInvalidOptions", staged, err)
			}
			if got := entries(t, root, ".tmp"); len(got) != 0 {
				t.Fatalf(".tmp holds %v", got)
			}
			if r, ok := c.source.(*strings.Reader); ok && r.Len() != 1 {
				t.Fatalf("the source was read (%d bytes left of 1)", r.Len())
			}
		})
	}
}

func TestStage_ContentAboveTheLimit_ReturnsErrTooLargeAtOneByteOver(t *testing.T) {
	// n - 1, n, n + 1 around a limit of 10 decoded bytes. Catches: ">=" for ">", a limit that is
	// not enforced on a plain stream, and a temporary file that stays.
	cases := []struct {
		name    string
		size    int
		wantErr error
	}{
		{"nine", 9, nil}, {"ten", 10, nil}, {"eleven", 11, spool.ErrTooLarge},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, root := newSpool(t)
			options := stagePlainMin(0)
			options.MaxContentBytes = 10
			staged, err := s.Stage(strings.NewReader(strings.Repeat("a", c.size)), options)
			if !errors.Is(err, c.wantErr) {
				t.Fatalf("err = %v, want %v", err, c.wantErr)
			}
			if err != nil {
				if got := entries(t, root, ".tmp"); len(got) != 0 {
					t.Fatalf(".tmp holds %v after an error", got)
				}
				return
			}
			defer staged.Close()
		})
	}
}

func TestStage_GzipBomb_IsStoppedAtTheLimitOfTheDecodedBytes(t *testing.T) {
	// 100 KiB of one byte packs to a few hundred bytes. With a limit of 1 KiB the decoded size
	// decides, not the small source. Catches: a limit that is applied to the source.
	s, root := newSpool(t)
	packed := pack(t, strings.Repeat("a", 100<<10))
	options := stageGzipExact(int64(len(packed)))
	options.MaxContentBytes = 1 << 10
	if _, err := s.Stage(bytes.NewReader(packed), options); !errors.Is(err, spool.ErrTooLarge) {
		t.Fatalf("err = %v, want ErrTooLarge", err)
	}
	if got := entries(t, root, ".tmp"); len(got) != 0 {
		t.Fatalf(".tmp holds %v", got)
	}
}

func TestStage_Gzip_DecodesAndReportsDecodedAndSourceSizes(t *testing.T) {
	// Catches: gzip bytes kept, the hash of the packed bytes, and a Size that is the packed size.
	s, _ := newSpool(t)
	text := "line one\nline two\n"
	packed := pack(t, text)
	staged := mustStage(t, s, bytes.NewReader(packed), stageGzipExact(int64(len(packed))))
	if staged.Size != int64(len(text)) || staged.SourceSize != int64(len(packed)) || staged.SHA256 != sha(text) {
		t.Fatalf("staged = %+v, want size %d, source size %d, sha of the decoded text", staged, len(text), len(packed))
	}
	if staged.Size == staged.SourceSize {
		t.Fatal("test bug: decoded and packed sizes are equal")
	}
	if got := readSection(t, staged.Section(0, staged.Size)); got != text {
		t.Fatalf("content = %q, want the decoded text", got)
	}
}

func TestStage_GzipWithMinimumSize_ChecksThePackedBytes(t *testing.T) {
	// The minimum counts transferred bytes, not decoded ones. Min = packed + 1 fails although the
	// decoded content is longer than that. Catches: a minimum compared with the decoded size.
	s, _ := newSpool(t)
	packed := pack(t, strings.Repeat("0123456789", 100))
	options := spool.StageOptions{
		Encoding: spool.EncodingGzip, ExpectedSourceSize: spool.SizeNotSet, MinSourceSize: int64(len(packed)) + 1, MaxContentBytes: limit,
	}
	if _, err := s.Stage(bytes.NewReader(packed), options); !errors.Is(err, spool.ErrSizeMismatch) {
		t.Fatalf("err = %v, want ErrSizeMismatch", err)
	}
	options.MinSourceSize = int64(len(packed))
	staged := mustStage(t, s, bytes.NewReader(packed), options)
	if staged.Size != 1000 {
		t.Fatalf("Size = %d, want 1000", staged.Size)
	}
}

func TestStage_GzipListedSizeDiffers_ReturnsErrSizeMismatch(t *testing.T) {
	// The exact check of an absorbed closed file is against the packed bytes. Catches: a
	// wrong listed size that is accepted.
	s, _ := newSpool(t)
	packed := pack(t, "text\n")
	for _, listed := range []int64{int64(len(packed)) - 1, int64(len(packed)) + 1} {
		if _, err := s.Stage(bytes.NewReader(packed), stageGzipExact(listed)); !errors.Is(err, spool.ErrSizeMismatch) {
			t.Errorf("listed %d (packed %d): err = %v, want ErrSizeMismatch", listed, len(packed), err)
		}
	}
}

func TestStage_GzipConcatenatedMembers_AreDecodedTogether(t *testing.T) {
	// Catches: only the first member decoded.
	s, _ := newSpool(t)
	packed := append(pack(t, "one\n"), pack(t, "two\n")...)
	staged := mustStage(t, s, bytes.NewReader(packed), stageGzipExact(int64(len(packed))))
	if got := readSection(t, staged.Section(0, staged.Size)); got != "one\ntwo\n" {
		t.Fatalf("content = %q", got)
	}
}

func TestStage_CorruptGzip_ReturnsErrCorruptAndLeavesNoFile(t *testing.T) {
	// An empty source, a bad header, a truncated stream and trailing garbage. Catches: a corrupt
	// source that is staged as content, and a wrong error class.
	good := pack(t, strings.Repeat("0123456789\n", 50))
	cases := map[string][]byte{
		"empty":            {},
		"bad-header":       []byte("not gzip at all"),
		"truncated":        good[:len(good)-12],
		"trailing-garbage": append(append([]byte{}, good...), "garbage"...),
	}
	for name, source := range cases {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			staged, err := s.Stage(bytes.NewReader(source), stageGzipExact(int64(len(source))))
			if !errors.Is(err, spool.ErrCorrupt) || staged != nil {
				t.Fatalf("Stage = %v, %v; want nil and ErrCorrupt", staged, err)
			}
			if got := entries(t, root, ".tmp"); len(got) != 0 {
				t.Fatalf(".tmp holds %v", got)
			}
		})
	}
}

func TestStage_SourceReadError_IsWrappedAndNeverCorrupt(t *testing.T) {
	// A broken transfer must stay distinguishable from a corrupt file (a corrupt file seals the
	// entry, a transfer error retries). Catches: a read error reported as ErrCorrupt, for gzip and
	// plain alike, and a swallowed error.
	cause := errors.New("connection reset")
	packed := pack(t, strings.Repeat("0123456789\n", 50))
	cases := map[string]struct {
		options spool.StageOptions
		data    string
	}{
		"plain": {stagePlainMin(0), "0123456789"},
		"gzip":  {stageGzipExact(int64(len(packed))), string(packed[:len(packed)/2])},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			staged, err := s.Stage(&brokenSource{data: c.data, err: cause}, c.options)
			if !errors.Is(err, cause) || errors.Is(err, spool.ErrCorrupt) || staged != nil {
				t.Fatalf("Stage = %v, %v; want nil and the cause, not ErrCorrupt", staged, err)
			}
			if got := entries(t, root, ".tmp"); len(got) != 0 {
				t.Fatalf(".tmp holds %v", got)
			}
		})
	}
}

func TestStage_Observer_SeesTheDecodedContentOnceAndInOrder(t *testing.T) {
	// Catches: an observer that sees the packed bytes, sees nothing, or sees the content twice.
	s, _ := newSpool(t)
	text := strings.Repeat("alpha\nbeta\n", 500)
	packed := pack(t, text)
	var seen bytes.Buffer
	options := stageGzipExact(int64(len(packed)))
	options.Observer = &seen
	staged := mustStage(t, s, bytes.NewReader(packed), options)
	if seen.String() != text || staged.Size != int64(len(text)) {
		t.Fatalf("observer saw %d bytes, staged %d, want %d each", seen.Len(), staged.Size, len(text))
	}
}

func TestStage_ObserverOfContentAboveTheLimit_NeverSeesMoreThanTheLimit(t *testing.T) {
	// The limit sits before the observer in the chain. Catches: an observer that hashes
	// bytes that are refused.
	s, _ := newSpool(t)
	var seen bytes.Buffer
	options := stagePlainMin(0)
	options.MaxContentBytes = 10
	options.Observer = &seen
	if _, err := s.Stage(strings.NewReader(strings.Repeat("a", 25)), options); !errors.Is(err, spool.ErrTooLarge) {
		t.Fatalf("err = %v, want ErrTooLarge", err)
	}
	if seen.Len() > 10 {
		t.Fatalf("the observer saw %d bytes, limit 10", seen.Len())
	}
}

func TestStaged_Section_ReadsRangesIndependentlyAndClampsBadRanges(t *testing.T) {
	// Content "0123456789". Catches: sections that move each other (a shared offset), a range that
	// is off by one at either end, a negative start that panics, and a range past the end.
	s, _ := newSpool(t)
	staged := mustStage(t, s, strings.NewReader("0123456789"), stagePlainMin(10))
	second := staged.Section(5, 8)
	first := staged.Section(0, 3)
	if got := readSection(t, second); got != "567" {
		t.Fatalf("Section(5, 8) = %q, want 567", got)
	}
	if got := readSection(t, first); got != "012" {
		t.Fatalf("Section(0, 3) after another section = %q, want 012", got)
	}
	cases := []struct {
		name     string
		from, to int64
		want     string
	}{
		{"whole", 0, 10, "0123456789"},
		{"last-byte", 9, 10, "9"},
		{"empty-at-the-start", 0, 0, ""},
		{"empty-in-the-middle", 4, 4, ""},
		{"reversed", 6, 2, ""},
		{"past-the-end", 8, 20, "89"},
		{"entirely-past-the-end", 11, 15, ""},
		{"negative-start-is-clamped-and-keeps-the-end", -3, 2, "01"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := readSection(t, staged.Section(c.from, c.to)); got != c.want {
				t.Fatalf("Section(%d, %d) = %q, want %q", c.from, c.to, got, c.want)
			}
		})
	}
}

func TestStaged_Close_RemovesTheTemporaryFile(t *testing.T) {
	// Catches: a temporary file that stays after Close (the area would fill up, one file per
	// refresh), and a staged file that is visible below logs/ or live/ (Stage makes nothing visible).
	s, root := newSpool(t)
	staged, err := s.Stage(strings.NewReader("abc"), stagePlainMin(3))
	if err != nil {
		t.Fatal(err)
	}
	if got := entries(t, root, ".tmp"); len(got) != 1 {
		t.Fatalf(".tmp holds %v while staged, want exactly one file", got)
	}
	if got := entries(t, root, "logs"); len(got) != 0 {
		t.Fatalf("logs/ holds %v", got)
	}
	if got := entries(t, root, "live"); len(got) != 0 {
		t.Fatalf("live/ holds %v", got)
	}
	if err := staged.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := entries(t, root, ".tmp"); len(got) != 0 {
		t.Fatalf(".tmp holds %v after Close, want nothing", got)
	}
}

func TestStage_ContentAboveTheLimit_ErrorNamesTheStageOperation(t *testing.T) {
	// Catches: a Stage error that still reads "spool: put:" because the shared transfer hard-codes it.
	s, _ := newSpool(t)
	o := stagePlainExact(5)
	o.MaxContentBytes = 3
	_, err := s.Stage(strings.NewReader("hello"), o)
	if !errors.Is(err, spool.ErrTooLarge) {
		t.Fatalf("err = %v, want ErrTooLarge", err)
	}
	if !strings.HasPrefix(err.Error(), "spool: stage: ") {
		t.Fatalf("err = %q, want the prefix %q", err, "spool: stage: ")
	}
}
