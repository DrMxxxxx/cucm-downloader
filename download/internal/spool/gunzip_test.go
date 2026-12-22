package spool_test

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

// This file checks buffer contract 3 at the Put interface: a file listed with a lower-case .gz name
// is stored decompressed. Every expected value is built by hand in the test:
// the content is a known plain string, the source is that string packed by the test, and checksums
// come from sumOf (crypto/sha256 of the plain string), never from the code under test.

// putGzip packs content and stores it under the listed name with the size check on.
func putGzip(t *testing.T, s *spool.Spool, name, content string) spool.Stored {
	t.Helper()
	packed := pack(t, content)
	stored, err := s.Put(ref(name), bytes.NewReader(packed), gzipped(int64(len(packed))))
	if err != nil {
		t.Fatalf("Put %s: %v", name, err)
	}
	return stored
}

func TestPut_GzipTrailingOrBrokenData_ReturnsErrCorruptAndLeavesNothingVisible(t *testing.T) {
	// Catches: bytes after the last member being ignored (the decoded part would be stored as if the
	// file were complete), a second member that is cut being dropped, zero padding being accepted,
	// and a file made visible although the decode failed after some bytes were written to .tmp.
	member := pack(t, "one\n")
	cut := pack(t, "two\n")
	cases := map[string][]byte{
		"one-trailing-byte":       append(bytes.Clone(member), 'x'),
		"trailing-zero-padding":   append(bytes.Clone(member), make([]byte, 16)...),
		"trailing-text":           append(bytes.Clone(member), []byte("not a gzip member")...),
		"second-member-truncated": append(bytes.Clone(member), cut[:len(cut)-3]...),
		"second-member-header":    append(bytes.Clone(member), cut[:4]...),
		"plain-text-as-gz":        []byte("one\ntwo\n"),
		"gzip-magic-only":         {0x1f, 0x8b},
	}
	for name, source := range cases {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			_, err := s.Put(ref("x.txt.gz"), bytes.NewReader(source), gzipped(int64(len(source))))
			if !errors.Is(err, spool.ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
			assertNothingVisible(t, root)
		})
	}
}

func TestPut_GzipEmptySource_ReturnsErrCorruptAndLeavesNothingVisible(t *testing.T) {
	// A source of zero bytes is no gzip stream, unlike a valid gzip of empty content.
	// Catches: an empty download being stored as an empty file (the Agent would read an empty log
	// and the real content would never arrive), and an io.EOF of the decoder passed on as success.
	s, root := newSpool(t)
	_, err := s.Put(ref("x.txt.gz"), bytes.NewReader(nil), gzipped(0))
	if !errors.Is(err, spool.ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
	assertNothingVisible(t, root)
}

func TestPut_GzipNameCaseAndSuffix_OnlyLowerCaseDotGzIsAGzipName(t *testing.T) {
	// logsync decides the encoding by the lower-case suffix, so Put with EncodingGzip must
	// not accept another spelling.
	// Catches: a case-insensitive suffix check in Put, which would decode a file that logsync
	// stores as it is.
	for _, name := range []string{"x.txt.GZ", "x.txt.Gz", "x.txt.gZ", "x.txt"} {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			packed := pack(t, "x")
			_, err := s.Put(ref(name), bytes.NewReader(packed), gzipped(int64(len(packed))))
			if !errors.Is(err, spool.ErrInvalidName) {
				t.Fatalf("err = %v, want ErrInvalidName", err)
			}
			assertNothingVisible(t, root)
		})
	}
}

func TestPut_GzipNameWithEmptyDotOrDotDotBase_IsRejectedWithErrInvalidName(t *testing.T) {
	// The .gz is dropped first and the base name is validated.
	// Catches: a base name "" (a file named ".gz" stored as a directory entry without a name),
	// "." and ".." (path traversal through the base name), checked on the listed name instead.
	for name, listed := range map[string]string{"empty": ".gz", "dot": "..gz", "dotdot": "...gz"} {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			packed := pack(t, "x")
			_, err := s.Put(ref(listed), bytes.NewReader(packed), gzipped(int64(len(packed))))
			if !errors.Is(err, spool.ErrInvalidName) {
				t.Fatalf("err = %v, want ErrInvalidName", err)
			}
			assertNothingVisible(t, root)
		})
	}
}

func TestPut_GzipBaseNameInvalidAfterDroppingTheSuffix_IsRejected(t *testing.T) {
	// Catches: a separator or control character in the base name that the listed name check let
	// through, and a base name that is not UTF-8.
	for name, listed := range map[string]string{
		"slash":     "a/b.txt.gz",
		"backslash": `a\b.txt.gz`,
		"newline":   "a\nb.txt.gz",
		"latin1":    "M\xfcller.txt.gz",
	} {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			packed := pack(t, "x")
			_, err := s.Put(ref(listed), bytes.NewReader(packed), gzipped(int64(len(packed))))
			if !errors.Is(err, spool.ErrInvalidName) {
				t.Fatalf("err = %v, want ErrInvalidName", err)
			}
			assertNothingVisible(t, root)
		})
	}
}

func TestPut_GzipBaseNameOf190Or191Bytes_OnlyTheFirstIsStored(t *testing.T) {
	// The 190 byte limit applies to the base name. The listed name is 3 bytes longer.
	// Catches: the limit still applied to the listed name (193 bytes refused although the base
	// fits), and a limit that is one too generous (a base of 191 bytes stored, which no collision
	// suffix could extend within 255 bytes). The content has no head, so no stamp is added.
	cases := []struct {
		name  string
		base  int
		valid bool
	}{{"base_189", 189, true}, {"base_190", 190, true}, {"base_191", 191, false}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			base := longName(c.base, ".txt")
			if len(base) != c.base || len(base+".gz") != c.base+3 {
				t.Fatalf("test bug: base %d bytes, listed %d bytes", len(base), len(base+".gz"))
			}
			s, root := newSpool(t)
			packed := pack(t, "plain content\n")
			stored, err := s.Put(ref(base+".gz"), bytes.NewReader(packed), gzipped(int64(len(packed))))
			if !c.valid {
				if !errors.Is(err, spool.ErrInvalidName) {
					t.Fatalf("err = %v, want ErrInvalidName", err)
				}
				assertNothingVisible(t, root)
				return
			}
			if err != nil {
				t.Fatalf("Put: %v", err)
			}
			if want := dayDir + "/" + base; stored.RelPath != want || stored.Stamped {
				t.Fatalf("stored = %+v, want path %s unstamped", stored, want)
			}
		})
	}
}

func TestPut_GzipBaseNameLimitCountsBytesNotCharacters(t *testing.T) {
	// With multi-byte characters: 93 times U+00FC is 186 bytes, plus ".txt" is 190 bytes.
	// Catches: a limit counted in characters or runes on the base name.
	atLimit := strings.Repeat("ü", 93) + ".txt"
	if len(atLimit) != 190 {
		t.Fatalf("test bug: %d bytes", len(atLimit))
	}
	s, _ := newSpool(t)
	if stored := putGzip(t, s, atLimit+".gz", "x"); stored.RelPath != dayDir+"/"+atLimit {
		t.Fatalf("stored at %s", stored.RelPath)
	}
	over := strings.Repeat("ü", 94) + ".txt" // 192 bytes
	s2, root2 := newSpool(t)
	packed := pack(t, "x")
	if _, err := s2.Put(ref(over+".gz"), bytes.NewReader(packed), gzipped(int64(len(packed)))); !errors.Is(err, spool.ErrInvalidName) {
		t.Fatalf("192 bytes: err = %v, want ErrInvalidName", err)
	}
	assertNothingVisible(t, root2)
}

func TestPut_GzipListedSizeIsCheckedAgainstThePackedBytes(t *testing.T) {
	// ExpectedSourceSize is the listed (compressed) size, compared with the transferred bytes.
	// Catches: the check made against the decoded size (a correct listing would fail every file,
	// since content and packed size differ), and the check skipped for gzip. 1000 equal bytes pack to
	// far fewer bytes, so the two sizes cannot be confused.
	content := strings.Repeat("a", 1000)
	packed := pack(t, content)
	if len(packed) == len(content) {
		t.Fatal("test bug: packed and decoded sizes are equal")
	}
	t.Run("decoded_size_listed_is_a_mismatch", func(t *testing.T) {
		s, root := newSpool(t)
		_, err := s.Put(ref("a.txt.gz"), bytes.NewReader(packed), gzipped(int64(len(content))))
		if !errors.Is(err, spool.ErrSizeMismatch) {
			t.Fatalf("err = %v, want ErrSizeMismatch", err)
		}
		assertNothingVisible(t, root)
	})
	t.Run("packed_size_listed_is_accepted", func(t *testing.T) {
		s, _ := newSpool(t)
		stored := putGzip(t, s, "a.txt.gz", content)
		if stored.Size != int64(len(content)) || stored.SourceSize != int64(len(packed)) {
			t.Fatalf("stored = %+v, want Size %d and SourceSize %d", stored, len(content), len(packed))
		}
	})
}

func TestPut_GzipBombStopsReadingTheSourceEarly(t *testing.T) {
	// The limit sits first in the writer chain and stops the copy. 32 MiB of zeros pack to
	// about 32 KB. With a limit of 64 KiB the decoder needs a small part of the source.
	// Catches: a limit that is checked only after the whole stream is decoded (the bomb would be
	// written to disk and read to its end), and a decode that drains the source before it checks.
	bomb := pack(t, strings.Repeat("\x00", 32<<20))
	source := &countingSource{data: bomb}
	s, root := newSpool(t)
	options := spool.PutOptions{Encoding: spool.EncodingGzip, ExpectedSourceSize: -1, MaxContentBytes: 64 << 10}
	_, err := s.Put(ref("bomb.txt.gz"), source, options)
	if !errors.Is(err, spool.ErrTooLarge) || errors.Is(err, spool.ErrCorrupt) {
		t.Fatalf("err = %v, want ErrTooLarge only", err)
	}
	if source.read >= len(bomb)/2 {
		t.Fatalf("read %d of %d source bytes, want the copy to stop early", source.read, len(bomb))
	}
	assertNothingVisible(t, root)
}

// countingSource counts the bytes handed out.
type countingSource struct {
	data []byte
	read int
}

func (c *countingSource) Read(p []byte) (int, error) {
	if len(c.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, c.data)
	c.data = c.data[n:]
	c.read += n
	return n, nil
}

func TestPut_GzipLimitCountsOnlyTheDecodedStreamNotEachMemberAlone(t *testing.T) {
	// Catches: a limit that restarts with every gzip member, so that many small members add up to
	// more than MaxContentBytes. Three members of 400 bytes are 1200 bytes.
	member := strings.Repeat("b", 400)
	packed := append(append(pack(t, member), pack(t, member)...), pack(t, member)...)
	for _, c := range []struct {
		name    string
		max     int64
		wantErr bool
	}{{"limit_is_1199", 1199, true}, {"limit_is_1200", 1200, false}} {
		t.Run(c.name, func(t *testing.T) {
			s, root := newSpool(t)
			options := spool.PutOptions{Encoding: spool.EncodingGzip, ExpectedSourceSize: int64(len(packed)), MaxContentBytes: c.max}
			stored, err := s.Put(ref("m.txt.gz"), bytes.NewReader(packed), options)
			if c.wantErr {
				if !errors.Is(err, spool.ErrTooLarge) {
					t.Fatalf("err = %v, want ErrTooLarge", err)
				}
				assertNothingVisible(t, root)
				return
			}
			if err != nil || stored.Size != 1200 {
				t.Fatalf("stored = %+v, err = %v, want Size 1200", stored, err)
			}
		})
	}
}

// watchingSource reports the state of the buffer on every read of the source, so that a file that
// becomes visible while the content is still arriving is noticed.
type watchingSource struct {
	data  []byte
	check func()
}

func (w *watchingSource) Read(p []byte) (int, error) {
	w.check()
	if len(w.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, w.data[:min(len(p), 512, len(w.data))])
	w.data = w.data[n:]
	return n, nil
}

func TestPut_GzipLargeContent_IsStoredExactlyAndAppearsOnlyWhenComplete(t *testing.T) {
	// 300000 bytes of fixed pseudo-random text, so that the decoder hands the content over in many
	// chunks of different sizes. The source is read in pieces of at most 512 bytes.
	// Catches: bytes lost or repeated at a chunk boundary, a checksum or size that counts something
	// else than the stored bytes, and a file that is visible below logs/ before the decode is done
	// (the Agent could read half a file, decompression happens in .tmp).
	rng := rand.New(rand.NewPCG(1, 2))
	var builder strings.Builder
	for builder.Len() < 300000 {
		builder.WriteString(string(rune('a' + rng.IntN(26))))
		if rng.IntN(9) == 0 {
			builder.WriteString("\n")
		}
	}
	content := builder.String()
	packed := pack(t, content)
	s, root := newSpool(t)
	source := &watchingSource{data: packed}
	source.check = func() {
		if got := entries(t, root, "logs"); len(got) != 0 {
			t.Errorf("a file is visible before the decode is complete: %v", got)
		}
	}
	stored, err := s.Put(ref("big.txt.gz"), source, gzipped(int64(len(packed))))
	if err != nil {
		t.Fatal(err)
	}
	if stored.Size != int64(len(content)) || stored.SHA256 != sumOf([]byte(content)) || stored.SourceSize != int64(len(packed)) {
		t.Fatalf("stored = %+v, want Size %d, SourceSize %d and the checksum of the content", stored, len(content), len(packed))
	}
	if got := readFile(t, root, stored.RelPath); got != content {
		t.Fatal("the stored bytes differ from the decoded content")
	}
	if got := entries(t, root, ".tmp"); len(got) != 0 {
		t.Fatalf(".tmp = %v, want nothing left", got)
	}
}

func TestPut_GzipHeaderName_IsIgnoredAndTheListedNameDecides(t *testing.T) {
	// A gzip header may carry a file name, a comment and extra data. They are metadata of the
	// source and must not reach the stored file or its name.
	// Catches: the name of the header used for the stored file (path traversal), and the header
	// fields written into the content.
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	writer.Name = "../../evil.txt"
	writer.Comment = "comment"
	writer.Extra = []byte("ex")
	if _, err := io.WriteString(writer, "body\n"); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	s, root := newSpool(t)
	stored, err := s.Put(ref("real.txt.gz"), bytes.NewReader(buffer.Bytes()), gzipped(int64(buffer.Len())))
	if err != nil {
		t.Fatal(err)
	}
	if stored.RelPath != dayDir+"/real.txt" {
		t.Fatalf("RelPath = %s", stored.RelPath)
	}
	if got := readFile(t, root, stored.RelPath); got != "body\n" {
		t.Fatalf("content = %q", got)
	}
	if got := entries(t, root, dayDir); len(got) != 1 || got[0] != stored.RelPath {
		t.Fatalf("files = %v, want only %s", got, stored.RelPath)
	}
}

func TestPut_GzipSameContentPackedDifferently_IsReusedNotStoredTwice(t *testing.T) {
	// Contract 3: identity is the SHA-256 of the decoded bytes. The same content packed at
	// two compression levels gives two different source streams.
	// Catches: the checksum or the size comparison made over the packed bytes (a second file or a
	// suffix for equal content), and Reused false.
	content := strings.Repeat("same log line\n", 50)
	pack1 := packLevel(t, content, gzip.BestSpeed)
	pack9 := packLevel(t, content, gzip.BestCompression)
	if bytes.Equal(pack1, pack9) {
		t.Fatal("test bug: both levels gave the same stream")
	}
	s, root := newSpool(t)
	one, err := s.Put(ref("x.txt.gz"), bytes.NewReader(pack1), gzipped(int64(len(pack1))))
	if err != nil {
		t.Fatal(err)
	}
	two, err := s.Put(ref("x.txt.gz"), bytes.NewReader(pack9), gzipped(int64(len(pack9))))
	if err != nil {
		t.Fatal(err)
	}
	if one.Reused || !two.Reused || one.RelPath != dayDir+"/x.txt" || two.RelPath != one.RelPath {
		t.Fatalf("one = %+v, two = %+v, want the same path %s/x.txt and only the second reused", one, two, dayDir)
	}
	if got := entries(t, root, dayDir); len(got) != 1 {
		t.Fatalf("files = %v, want one", got)
	}
}

func packLevel(t *testing.T, content string, level int) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer, err := gzip.NewWriterLevel(&buffer, level)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(writer, content); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

func TestPut_DecodedGzipAndPlainFileOfTheSameName_FollowTheCollisionRules(t *testing.T) {
	// A decompressed X.txt and a plain listed X.txt share one folder and one name space.
	// Identical bytes are reused (same path, Reused true), other bytes get ~<sha8> of the stored
	// bytes before the extension, in either order of arrival.
	// Catches: a second file for identical bytes, the suffix computed from the packed bytes, the
	// suffix after the extension, a stored file overwritten, and Reused false for the shared file.
	const same = "identical bytes\n"
	const other = "other bytes\n"
	t.Run("gzip_first_then_identical_plain_reuses", func(t *testing.T) {
		s, root := newSpool(t)
		one := putGzip(t, s, "x.txt.gz", same)
		two := mustPut(t, s, "x.txt", same)
		if one.Reused || !two.Reused || one.RelPath != dayDir+"/x.txt" || two.RelPath != one.RelPath {
			t.Fatalf("one = %+v, two = %+v", one, two)
		}
		if got := entries(t, root, dayDir); len(got) != 1 {
			t.Fatalf("files = %v, want one", got)
		}
	})
	t.Run("plain_first_then_identical_gzip_reuses", func(t *testing.T) {
		s, root := newSpool(t)
		one := mustPut(t, s, "x.txt", same)
		two := putGzip(t, s, "x.txt.gz", same)
		if one.Reused || !two.Reused || one.RelPath != dayDir+"/x.txt" || two.RelPath != one.RelPath {
			t.Fatalf("one = %+v, two = %+v", one, two)
		}
		if got := entries(t, root, dayDir); len(got) != 1 {
			t.Fatalf("files = %v, want one", got)
		}
	})
	t.Run("plain_first_then_other_gzip_gets_the_suffix_of_the_decoded_bytes", func(t *testing.T) {
		s, root := newSpool(t)
		one := mustPut(t, s, "x.txt", same)
		two := putGzip(t, s, "x.txt.gz", other)
		want := dayDir + "/x~" + sumOf([]byte(other))[:8] + ".txt"
		if two.RelPath != want || two.Reused {
			t.Fatalf("two = %+v, want path %s", two, want)
		}
		if got := readFile(t, root, one.RelPath); got != same {
			t.Fatal("the plain file was changed")
		}
		if got := readFile(t, root, two.RelPath); got != other {
			t.Fatalf("the suffixed file holds %q", got)
		}
	})
	t.Run("gzip_first_then_other_plain_gets_the_suffix", func(t *testing.T) {
		s, root := newSpool(t)
		one := putGzip(t, s, "x.txt.gz", same)
		two := mustPut(t, s, "x.txt", other)
		want := dayDir + "/x~" + sumOf([]byte(other))[:8] + ".txt"
		if two.RelPath != want || two.Reused {
			t.Fatalf("two = %+v, want path %s", two, want)
		}
		if got := readFile(t, root, one.RelPath); got != same {
			t.Fatal("the decoded file was changed")
		}
	})
}

func TestPut_ContractTwoGzFileInTheBuffer_IsNotTouchedByAContractThreePut(t *testing.T) {
	// A x.txt.gz that an older image stored is just another file. A decoded x.txt beside it
	// is a different name.
	// Catches: a Put that looks for, reuses, renames or removes a .gz file of the same stem.
	s, root := newSpool(t)
	oldPacked := pack(t, "old content\n")
	stored := mustPut(t, s, "x.txt.gz", string(oldPacked)) // plain Put of the packed bytes is the contract 2 state
	fresh := putGzip(t, s, "x.txt.gz", "new content\n")
	if fresh.RelPath != dayDir+"/x.txt" || fresh.Reused {
		t.Fatalf("fresh = %+v, want %s/x.txt, not reused", fresh, dayDir)
	}
	if got := readFile(t, root, stored.RelPath); got != string(oldPacked) {
		t.Fatal("the contract 2 file was changed")
	}
	if got := entries(t, root, dayDir); len(got) != 2 {
		t.Fatalf("files = %v, want the old .gz and the new .txt", got)
	}
}
