package spool_test

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

// Buffer contract 6, section 3: the producer does not store a file of 0 bytes, plain or a valid empty
// gzip. PutOptions.SkipEmpty turns that on for the downloads. Every expected value is worked out by
// hand: the SHA-256 of nothing is shaEmpty, and the transferred bytes of a gzip are the length of the
// source the test built.

func skipEmpty(o spool.PutOptions) spool.PutOptions {
	o.SkipEmpty = true
	return o
}

func TestPut_SkipEmptyWithPlainSourceOfZeroBytes_ReturnsEmptyAndStoresNothing(t *testing.T) {
	// Catches: an empty file in logs/ (a filestream reader never reads or deletes it, so it would be
	// evicted unread after buffer_max_age), a day folder that is created for a file that is not
	// stored, a temporary file left in .tmp, a wrong SHA-256 of the empty content, and a RelPath or
	// Size that describes a file that does not exist.
	s, root := newSpool(t)
	stored, err := s.Put(ref("empty.txt"), strings.NewReader(""), skipEmpty(plain(0)))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	want := spool.Stored{SHA256: shaEmpty, Empty: true}
	if stored != want {
		t.Fatalf("Stored = %+v, want %+v", stored, want)
	}
	assertNothingVisible(t, root)
	if got := entries(t, root, "logs"); len(got) != 0 {
		t.Fatalf("logs/ holds %v, want nothing, not even a folder", got)
	}
}

func TestPut_SkipEmptyWithGzipOfEmptyContent_ReturnsEmptyWithTheTransferredBytes(t *testing.T) {
	// A valid gzip stream of 0 content bytes is still a checked transfer: the source size, the CRC and
	// the length were verified. SourceSize is the length of the gzip source, which the test built.
	// Catches: SourceSize 0 for a gzip (the download counter would show nothing transferred), the
	// empty gzip stored as an empty file (contract 5 behaviour), and a day folder.
	s, root := newSpool(t)
	packed := pack(t, "")
	stored, err := s.Put(ref("empty.txt.gz"), bytes.NewReader(packed), skipEmpty(gzipped(int64(len(packed)))))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	want := spool.Stored{SHA256: shaEmpty, SourceSize: int64(len(packed)), Empty: true}
	if stored != want {
		t.Fatalf("Stored = %+v, want %+v", stored, want)
	}
	assertNothingVisible(t, root)
}

func TestPut_SkipEmptyWithGzipOfOnlyEmptyMembers_ReturnsEmpty(t *testing.T) {
	// Two members that decode to nothing give 0 decoded bytes in total. Catches: a check of the
	// first member only, and a count of members instead of decoded bytes.
	s, root := newSpool(t)
	packed := append(pack(t, ""), pack(t, "")...)
	stored, err := s.Put(ref("empty.txt.gz"), bytes.NewReader(packed), skipEmpty(gzipped(int64(len(packed)))))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	want := spool.Stored{SHA256: shaEmpty, SourceSize: int64(len(packed)), Empty: true}
	if stored != want {
		t.Fatalf("Stored = %+v, want %+v", stored, want)
	}
	assertNothingVisible(t, root)
}

func TestPut_SkipEmptyWithAnEmptyMemberBeforeContent_StoresTheContent(t *testing.T) {
	// The empty first member adds nothing, the second one decodes to "abc" (SHA-256 shaAbc, well
	// known). Catches: a decision on the first member that drops the file as empty (data loss).
	s, root := newSpool(t)
	packed := append(pack(t, ""), pack(t, "abc")...)
	stored, err := s.Put(ref("late.txt.gz"), bytes.NewReader(packed), skipEmpty(gzipped(int64(len(packed)))))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if stored.Empty || stored.Size != 3 || stored.SHA256 != shaAbc || stored.RelPath != dayDir+"/late.txt" {
		t.Fatalf("Stored = %+v, want late.txt with 3 bytes and the hash of abc", stored)
	}
	if got := readFile(t, root, stored.RelPath); got != "abc" {
		t.Fatalf("file = %q, want abc", got)
	}
}

func TestPut_SkipEmptyWithContent_StoresLikeWithoutTheOption(t *testing.T) {
	// One byte is not empty, a line feed included. Catches: a SkipEmpty that tests the size with <=
	// 1, that drops whitespace-only files, or that changes the normal result (path, size, hash).
	cases := map[string]struct {
		content string
		sha     string
	}{
		"one-line-feed": {"\n", "01ba4719c80b6fe911b091a7c05124b64eeece964e09c058ef8f9805daca546b"},
		"abc":           {"abc", shaAbc},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			stored, err := s.Put(ref("f.txt"), strings.NewReader(c.content), skipEmpty(plain(int64(len(c.content)))))
			if err != nil {
				t.Fatalf("Put: %v", err)
			}
			want := spool.Stored{RelPath: dayDir + "/f.txt", SHA256: c.sha, Size: int64(len(c.content)), SourceSize: int64(len(c.content))}
			if stored != want {
				t.Fatalf("Stored = %+v, want %+v", stored, want)
			}
			if got := readFile(t, root, stored.RelPath); got != c.content {
				t.Fatalf("file = %q, want %q", got, c.content)
			}
		})
	}
}

func TestPut_WithoutSkipEmptyAndSourceOfZeroBytes_StillStoresAnEmptyFile(t *testing.T) {
	// The incident capture archive keeps empty files (section 3 of the contract), and it never sets
	// SkipEmpty. Catches: an empty check that ignores the option, so that the capture loses files.
	cases := map[string]func(t *testing.T, s *spool.Spool) (spool.Stored, error){
		"plain": func(t *testing.T, s *spool.Spool) (spool.Stored, error) {
			return s.Put(ref("empty.txt"), strings.NewReader(""), plain(0))
		},
		"gzip": func(t *testing.T, s *spool.Spool) (spool.Stored, error) {
			packed := pack(t, "")
			return s.Put(ref("empty.txt.gz"), bytes.NewReader(packed), gzipped(int64(len(packed))))
		},
	}
	for name, put := range cases {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			stored, err := put(t, s)
			if err != nil {
				t.Fatalf("Put: %v", err)
			}
			if stored.Empty || stored.RelPath != dayDir+"/empty.txt" || stored.Size != 0 || stored.SHA256 != shaEmpty {
				t.Fatalf("Stored = %+v, want a stored file empty.txt of 0 bytes", stored)
			}
			if got := readFile(t, root, stored.RelPath); got != "" {
				t.Fatalf("file = %q, want empty", got)
			}
		})
	}
}

func TestPut_SkipEmptyWithGzipSourceOfZeroBytes_StillReturnsErrCorrupt(t *testing.T) {
	// A source of 0 bytes is no gzip stream (it has no header), unlike a valid gzip of empty content.
	// Catches: a SkipEmpty check that runs before the gzip check and takes a failed download for an
	// empty file (the version would be recorded as handled and the real content never fetched).
	s, root := newSpool(t)
	_, err := s.Put(ref("x.txt.gz"), bytes.NewReader(nil), skipEmpty(gzipped(0)))
	if !errors.Is(err, spool.ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
	assertNothingVisible(t, root)
}

func TestPut_SkipEmptyWithBrokenGzip_StillReturnsErrCorrupt(t *testing.T) {
	// The member header is complete but the stream is cut before the trailer, so no content bytes
	// were decoded. Catches: a decode error that is swallowed because the output is 0 bytes.
	member := pack(t, "")
	cut := member[:len(member)-4]
	s, root := newSpool(t)
	_, err := s.Put(ref("x.txt.gz"), bytes.NewReader(cut), skipEmpty(gzipped(int64(len(cut)))))
	if !errors.Is(err, spool.ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
	assertNothingVisible(t, root)
}

func TestPut_SkipEmptyWithPlainSizeMismatch_StillReturnsErrSizeMismatch(t *testing.T) {
	// CUCM listed 5 bytes and delivered 0. Catches: a SkipEmpty check that runs before the source
	// size check, so that a cut download (0 bytes) is recorded as an empty file.
	s, root := newSpool(t)
	_, err := s.Put(ref("x.txt"), strings.NewReader(""), skipEmpty(plain(5)))
	if !errors.Is(err, spool.ErrSizeMismatch) {
		t.Fatalf("err = %v, want ErrSizeMismatch", err)
	}
	assertNothingVisible(t, root)
}

func TestPut_SkipEmptyWithGzipSizeMismatch_StillReturnsErrSizeMismatch(t *testing.T) {
	// The empty gzip has the length of the test's own source; the listed size is one byte more.
	// Catches: a size check that is skipped for empty content.
	s, root := newSpool(t)
	packed := pack(t, "")
	_, err := s.Put(ref("x.txt.gz"), bytes.NewReader(packed), skipEmpty(gzipped(int64(len(packed))+1)))
	if !errors.Is(err, spool.ErrSizeMismatch) {
		t.Fatalf("err = %v, want ErrSizeMismatch", err)
	}
	assertNothingVisible(t, root)
}

func TestPut_SkipEmpty_DoesNotAskPathTakenAndLeavesAStoredFileOfTheSameNameAlone(t *testing.T) {
	// An empty version needs no name, so the state is not asked about a path (a failing state must
	// not stop an empty file from being recorded as handled), and a file of the same name that is
	// already stored stays as it is. Catches: a callback that runs for an empty file, and an empty
	// version that replaces or removes the stored file.
	s, root := newSpool(t)
	first := mustPut(t, s, "same.txt", "kept")
	calls := 0
	options := skipEmpty(plain(0))
	options.PathTaken = func(string, string) (bool, error) {
		calls++
		return false, errors.New("state down")
	}
	stored, err := s.Put(ref("same.txt"), strings.NewReader(""), options)
	if err != nil || !stored.Empty {
		t.Fatalf("Put = %+v, %v; want Empty and no error", stored, err)
	}
	if calls != 0 {
		t.Fatalf("PathTaken was called %d times for an empty file, want 0", calls)
	}
	if got := readFile(t, root, first.RelPath); got != "kept" {
		t.Fatalf("stored file = %q, want it unchanged", got)
	}
	if got := entries(t, root, "logs"); len(got) != 5 { // c1, n1, service, day folder and the file
		t.Fatalf("logs/ holds %v, want only the first file and its folders", got)
	}
}
