package spool_test

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

const (
	logLine   = "99999999.999 |99:99:99.999 |aaaaaa\n"
	logLineSz = 35 // 12 + 1 + 1 + 12 + 1 + 1 + 6 characters and the newline

	shaAbc    = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	shaEmpty  = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	shaLine   = "b83fa94c43663021fb72fb8a635bda150059b96abcb2acd1d47d9eed6801649c"
	first     = "first version"
	second    = "second version"
	secondSha = "ebfa015966891a400bf353bdf8ef30444a71b1751e2808ef6c014db34d168d85"
	firstSha  = "80d8f975e768eecac59d22a788bf8e811e51ca85e309ee47f1e821e3e58280f2"

	dayDir = "logs/c1/n1/CiscoCallManager/2026-11-06"
	limit  = 1 << 20
)

var day = time.Date(2026, 11, 6, 9, 0, 0, 0, time.UTC)

func newSpool(t *testing.T) (*spool.Spool, string) {
	t.Helper()
	root := t.TempDir()
	s, err := spool.New(root)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s, root
}

func ref(name string) spool.FileRef {
	return spool.FileRef{Cluster: "c1", Node: "n1", Service: "Cisco CallManager", Name: name, Day: day}
}

func plain(size int64) spool.PutOptions {
	return spool.PutOptions{Encoding: spool.EncodingPlain, ExpectedSourceSize: size, MaxContentBytes: limit}
}

func gzipped(size int64) spool.PutOptions {
	return spool.PutOptions{Encoding: spool.EncodingGzip, ExpectedSourceSize: size, MaxContentBytes: limit}
}

func pack(t *testing.T, content string) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	if _, err := io.WriteString(writer, content); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

// entries lists every file and folder below dir, relative to root, sorted.
func entries(t *testing.T, root, dir string) []string {
	t.Helper()
	var found []string
	base := filepath.Join(root, dir)
	err := filepath.WalkDir(base, func(path string, _ fs.DirEntry, err error) error {
		if err != nil || path == base {
			return err
		}
		relative, _ := filepath.Rel(root, path)
		found = append(found, filepath.ToSlash(relative))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(found)
	return found
}

func readFile(t *testing.T, root, rel string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, rel))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	return string(data)
}

func mustPut(t *testing.T, s *spool.Spool, name, content string) spool.Stored {
	t.Helper()
	stored, err := s.Put(ref(name), strings.NewReader(content), plain(int64(len(content))))
	if err != nil {
		t.Fatalf("Put %s: %v", name, err)
	}
	return stored
}

func assertNothingVisible(t *testing.T, root string) {
	t.Helper()
	if got := entries(t, root, "logs"); len(got) != 0 {
		t.Fatalf("logs/ is not empty: %v", got)
	}
	if got := entries(t, root, ".tmp"); len(got) != 0 {
		t.Fatalf(".tmp is not empty: %v", got)
	}
}

func TestNew_Areas_GetExactModesAndNoProbeLeftovers(t *testing.T) {
	// Catches: a temporary area open to the Agent group, a missing group write on logs (the Agent
	// could not delete), and probe files left behind. The old mode of .tmp is loose on purpose.
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, ".tmp"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := spool.New(root); err != nil {
		t.Fatal(err)
	}
	for area, want := range map[string]fs.FileMode{"logs": 0o770, ".tmp": 0o700} {
		info, err := os.Stat(filepath.Join(root, area))
		if err != nil || info.Mode().Perm() != want {
			t.Fatalf("%s: mode=%v err=%v, want %v", area, info.Mode().Perm(), err, want)
		}
	}
	assertNothingVisible(t, root)
}

func TestNew_UnusableRoot_WrapsErrNotWritable(t *testing.T) {
	// Catches: a relative root being accepted, and a failed area setup not being ErrNotWritable.
	if _, err := spool.New("relative/dir"); !errors.Is(err, spool.ErrNotWritable) {
		t.Fatalf("relative: err = %v", err)
	}
	file := filepath.Join(t.TempDir(), "plainfile")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := spool.New(file); !errors.Is(err, spool.ErrNotWritable) {
		t.Fatalf("file as root: err = %v", err)
	}
}

func TestPut_PlainFile_StoresExactBytesAtDayPath(t *testing.T) {
	// Catches: a wrong path layout, altered content, a wrong checksum or size, a wrong file mode,
	// a day taken from the local zone instead of UTC, and a temporary file left behind.
	s, root := newSpool(t)
	// 23:30 at UTC-5 is 04:30 on the 7th in UTC.
	localDay := time.Date(2026, 11, 6, 23, 30, 0, 0, time.FixedZone("west", -5*3600))
	reference := ref("a.txt")
	reference.Day = localDay
	stored, err := s.Put(reference, strings.NewReader("abc"), plain(3))
	if err != nil {
		t.Fatal(err)
	}
	want := spool.Stored{
		RelPath: "logs/c1/n1/CiscoCallManager/2026-11-07/a.txt", SHA256: shaAbc, Size: 3, SourceSize: 3,
	}
	if stored != want {
		t.Fatalf("stored = %+v, want %+v", stored, want)
	}
	if got := readFile(t, root, stored.RelPath); got != "abc" {
		t.Fatalf("content = %q", got)
	}
	info, _ := os.Stat(filepath.Join(root, stored.RelPath))
	if info.Mode().Perm() != 0o640 {
		t.Fatalf("mode = %v, want 0640", info.Mode().Perm())
	}
	if got := entries(t, root, ".tmp"); len(got) != 0 {
		t.Fatalf(".tmp = %v", got)
	}
}

func TestPut_EmptyFile_IsStoredWithEmptyChecksum(t *testing.T) {
	// Catches: an empty source being treated as an error or producing no file.
	s, root := newSpool(t)
	stored := mustPut(t, s, "empty.txt", "")
	if stored.Size != 0 || stored.SHA256 != shaEmpty {
		t.Fatalf("stored = %+v", stored)
	}
	if got := readFile(t, root, stored.RelPath); got != "" {
		t.Fatalf("content = %q", got)
	}
}

func TestPut_GzipSource_StoresTheDecodedBytesUnderTheBaseName(t *testing.T) {
	// Contract 3. The expected values are fixed by hand: the content is logLine (35 bytes, checksum
	// shaLine, taken from sha256sum), and the source is its gzip form.
	// Catches: the packed bytes being stored, the .gz suffix kept, hash or size describing the
	// packed bytes instead of the stored bytes, and SourceSize not counting the transferred bytes.
	s, root := newSpool(t)
	packed := pack(t, logLine)
	stored, err := s.Put(ref("SDL001_100_000001.txt.gz"), bytes.NewReader(packed), gzipped(int64(len(packed))))
	if err != nil {
		t.Fatal(err)
	}
	want := spool.Stored{
		RelPath: dayDir + "/SDL001_100_000001.txt", SHA256: shaLine,
		Size: logLineSz, SourceSize: int64(len(packed)),
	}
	if stored != want {
		t.Fatalf("stored = %+v, want %+v", stored, want)
	}
	if got := readFile(t, root, stored.RelPath); got != logLine {
		t.Fatalf("content = %q, want the decoded log line", got)
	}
	if int64(len(packed)) == logLineSz {
		t.Fatal("test bug: packed and decoded sizes are equal, so Size and SourceSize cannot differ")
	}
	if got := entries(t, root, dayDir); len(got) != 1 {
		t.Fatalf("files = %v, want only the decoded file", got)
	}
}

func TestPut_ConcatenatedGzipMembers_AreAllDecodedAndConcatenated(t *testing.T) {
	// Catches: a second gzip member being dropped silently (lost log lines), the members stored in
	// another order, and a checksum over the packed bytes. The checksum of "one\ntwo\n" comes from
	// sha256sum.
	const shaOneTwo = "c3f9c8c283a2b1f2f1896f27a01cbe3cddc0c9d93f752e4639035a0f5b36f6e8"
	s, root := newSpool(t)
	packed := append(pack(t, "one\n"), pack(t, "two\n")...)
	stored, err := s.Put(ref("m.txt.gz"), bytes.NewReader(packed), gzipped(-1))
	if err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, root, stored.RelPath); got != "one\ntwo\n" {
		t.Fatalf("content = %q", got)
	}
	if stored.RelPath != dayDir+"/m.txt" || stored.SHA256 != shaOneTwo || stored.Size != 8 || stored.SourceSize != int64(len(packed)) {
		t.Fatalf("stored = %+v", stored)
	}
}

func TestPut_GzipOfEmptyContent_IsStoredAsAnEmptyFileUnderTheBaseName(t *testing.T) {
	// A valid gzip stream may carry no bytes. That is an empty log, not a corrupt file.
	// Catches: a valid empty gzip refused as corrupt, no file made, a checksum other than that of
	// the empty string, and SourceSize 0 (the packed stream still has a header and a trailer).
	s, root := newSpool(t)
	packed := pack(t, "")
	stored, err := s.Put(ref("empty.txt.gz"), bytes.NewReader(packed), gzipped(int64(len(packed))))
	if err != nil {
		t.Fatal(err)
	}
	want := spool.Stored{RelPath: dayDir + "/empty.txt", SHA256: shaEmpty, Size: 0, SourceSize: int64(len(packed))}
	if stored != want {
		t.Fatalf("stored = %+v, want %+v", stored, want)
	}
	if got := readFile(t, root, stored.RelPath); got != "" {
		t.Fatalf("content = %q", got)
	}
}

func TestPut_GzipWithEmptyMemberBetweenOthers_KeepsTheContentOfTheOthers(t *testing.T) {
	// Catches: an empty gzip member in the middle ending the decode early, which would lose the
	// third member.
	s, root := newSpool(t)
	packed := append(append(pack(t, "one\n"), pack(t, "")...), pack(t, "two\n")...)
	stored, err := s.Put(ref("m.txt.gz"), bytes.NewReader(packed), gzipped(int64(len(packed))))
	if err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, root, stored.RelPath); got != "one\ntwo\n" {
		t.Fatalf("content = %q", got)
	}
}

func TestPut_NameReuseWithNewContent_IsStoredAsNewVersionAndNeverOverwrites(t *testing.T) {
	// Catches: Put overwriting a stored file (a rename instead of a link), a new version without
	// the hash suffix, and the extension not staying last.
	s, root := newSpool(t)
	original := mustPut(t, s, "a.txt", first)
	reused := mustPut(t, s, "a.txt", second)
	if original.RelPath != dayDir+"/a.txt" {
		t.Fatalf("original path = %s", original.RelPath)
	}
	if want := dayDir + "/a~ebfa0159.txt"; reused.RelPath != want || reused.Reused {
		t.Fatalf("second = %+v, want path %s and Reused false", reused, want)
	}
	if got := readFile(t, root, original.RelPath); got != first {
		t.Fatalf("original was changed to %q", got)
	}
	if got := readFile(t, root, reused.RelPath); got != second {
		t.Fatalf("new version = %q", got)
	}
	if original.SHA256 != firstSha || reused.SHA256 != secondSha {
		t.Fatalf("checksums %s %s", original.SHA256, reused.SHA256)
	}
}

func TestPut_IdenticalContentAtKnownName_IsReusedWithoutSecondFile(t *testing.T) {
	// Catches: identical content creating a duplicate file, or Reused not being reported for both
	// the plain and the suffixed name.
	s, root := newSpool(t)
	mustPut(t, s, "a.txt", first)
	mustPut(t, s, "a.txt", second)
	again := mustPut(t, s, "a.txt", first)
	if again.RelPath != dayDir+"/a.txt" || !again.Reused {
		t.Fatalf("again = %+v", again)
	}
	againSecond := mustPut(t, s, "a.txt", second)
	if againSecond.RelPath != dayDir+"/a~ebfa0159.txt" || !againSecond.Reused {
		t.Fatalf("againSecond = %+v", againSecond)
	}
	want := []string{dayDir + "/a.txt", dayDir + "/a~ebfa0159.txt"}
	if got := entries(t, root, dayDir); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("files = %v, want %v", got, want)
	}
}

func TestPut_ShortHashNameTakenByOtherContent_UsesLongerSuffixes(t *testing.T) {
	// Catches: overwriting or failing when a file already holds the 8-digit suffixed name, and a
	// suffix ladder that is not 8, 16, 64 digits.
	s, root := newSpool(t)
	mustPut(t, s, "a.txt", first)
	dir := filepath.Join(root, dayDir)
	if err := os.WriteFile(filepath.Join(dir, "a~ebfa0159.txt"), []byte("squatter 1"), 0o640); err != nil {
		t.Fatal(err)
	}
	sixteen := mustPut(t, s, "a.txt", second)
	if want := dayDir + "/a~ebfa015966891a40.txt"; sixteen.RelPath != want {
		t.Fatalf("path = %s, want %s", sixteen.RelPath, want)
	}
	if got := readFile(t, root, dayDir+"/a~ebfa0159.txt"); got != "squatter 1" {
		t.Fatalf("squatter 1 was overwritten: %q", got)
	}
}

func TestPut_AllShorterNamesTaken_UsesFullHash(t *testing.T) {
	// Catches: the last rung of the suffix ladder (64 digits) being missing.
	s, root := newSpool(t)
	mustPut(t, s, "a.txt", first)
	dir := filepath.Join(root, dayDir)
	for _, squatter := range []string{"a~ebfa0159.txt", "a~ebfa015966891a40.txt"} {
		if err := os.WriteFile(filepath.Join(dir, squatter), []byte("squatter"), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	stored := mustPut(t, s, "a.txt", second)
	if want := dayDir + "/a~" + secondSha + ".txt"; stored.RelPath != want {
		t.Fatalf("path = %s, want %s", stored.RelPath, want)
	}
}

func TestPut_ServiceWithSpaces_LosesTheSpacesInTheFolder(t *testing.T) {
	// Catches: a service name with a space becoming a path with a space.
	s, _ := newSpool(t)
	if got := mustPut(t, s, "a.txt", "x").RelPath; !strings.HasPrefix(got, "logs/c1/n1/CiscoCallManager/") {
		t.Fatalf("path = %s", got)
	}
}

func TestPut_CorruptSources_ReturnErrCorruptAndLeaveNothingVisible(t *testing.T) {
	// Catches: a partial or corrupt file becoming visible, a corrupt stream accepted, a missing
	// checksum check, trailing garbage ignored, and a temporary file left behind.
	packed := pack(t, strings.Repeat(logLine, 200))
	badCRC := bytes.Clone(packed)
	badCRC[len(badCRC)-8] ^= 0xFF // first byte of the CRC32 trailer
	cases := map[string][]byte{
		"not-gzip-at-all":    []byte("this is plain text, not gzip"),
		"empty-source":       {},
		"truncated-trailer":  packed[:len(packed)-5],
		"truncated-half":     packed[:len(packed)/2],
		"header-only":        packed[:10],
		"wrong-checksum":     badCRC,
		"trailing-garbage":   append(bytes.Clone(packed), []byte("garbage-after-member")...),
		"one-byte-of-header": packed[:1],
	}
	for name, source := range cases {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			_, err := s.Put(ref("x.txt.gz"), bytes.NewReader(source), gzipped(-1))
			if !errors.Is(err, spool.ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
			assertNothingVisible(t, root)
		})
	}
}

func TestPut_CorruptSourceForKnownName_LeavesStoredFileUntouched(t *testing.T) {
	// Catches: a failed download damaging the file that is already stored under that name.
	s, root := newSpool(t)
	stored := mustPut(t, s, "x.txt", first)
	_, err := s.Put(ref("x.txt.gz"), strings.NewReader("garbage"), gzipped(-1))
	if !errors.Is(err, spool.ErrCorrupt) {
		t.Fatalf("err = %v", err)
	}
	if got := readFile(t, root, stored.RelPath); got != first {
		t.Fatalf("stored file = %q", got)
	}
	if got := entries(t, root, dayDir); len(got) != 1 {
		t.Fatalf("files = %v", got)
	}
}

func TestPut_ListedSizeOffByOne_ReturnsErrSizeMismatchAndLeavesNothing(t *testing.T) {
	// Catches: a short or long transfer being stored (n-1 and n+1), and the exact size being
	// refused (n). Plain and gzip count the transferred bytes.
	packed := pack(t, logLine)
	cases := []struct {
		name     string
		options  func(size int64) spool.PutOptions
		source   []byte
		size     int64
		wantFail bool
	}{
		{"plain-listed-one-less", plain, []byte("0123456789"), 9, true},
		{"plain-listed-exact", plain, []byte("0123456789"), 10, false},
		{"plain-listed-one-more", plain, []byte("0123456789"), 11, true},
		{"gzip-listed-one-less", gzipped, packed, int64(len(packed)) - 1, true},
		{"gzip-listed-exact", gzipped, packed, int64(len(packed)), false},
		{"gzip-listed-one-more", gzipped, packed, int64(len(packed)) + 1, true},
		{"plain-negative-skips-check", plain, []byte("0123456789"), -1, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, root := newSpool(t)
			name := "x.txt"
			if c.options(0).Encoding == spool.EncodingGzip {
				name = "x.txt.gz"
			}
			_, err := s.Put(ref(name), bytes.NewReader(c.source), c.options(c.size))
			if c.wantFail {
				if !errors.Is(err, spool.ErrSizeMismatch) {
					t.Fatalf("err = %v, want ErrSizeMismatch", err)
				}
				assertNothingVisible(t, root)
				return
			}
			if err != nil {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

func TestPut_OutputLimit_BoundaryAndBomb(t *testing.T) {
	// Catches: an off-by-one in the content limit (n-1, n, n+1 bytes) measured on the decoded size,
	// the limit measuring the packed bytes instead of the content (the packed form of 1000 equal
	// bytes is far below 999), no limit on the decoded stream, and a gzip bomb being accepted.
	const size = 1000
	content := strings.Repeat("a", size)
	packed := pack(t, content)
	for _, c := range []struct {
		name    string
		max     int64
		wantErr bool
	}{{"limit-is-size-minus-one", size - 1, true}, {"limit-is-size", size, false}, {"limit-is-size-plus-one", size + 1, false}} {
		t.Run(c.name, func(t *testing.T) {
			s, root := newSpool(t)
			options := spool.PutOptions{Encoding: spool.EncodingGzip, ExpectedSourceSize: -1, MaxContentBytes: c.max}
			stored, err := s.Put(ref("big.txt.gz"), bytes.NewReader(packed), options)
			if c.wantErr {
				if !errors.Is(err, spool.ErrTooLarge) || errors.Is(err, spool.ErrCorrupt) {
					t.Fatalf("err = %v, want ErrTooLarge only", err)
				}
				assertNothingVisible(t, root)
				return
			}
			if err != nil || stored.Size != size || stored.SourceSize != int64(len(packed)) {
				t.Fatalf("stored = %+v, err = %v, want Size %d (decoded) and SourceSize %d (packed)", stored, err, size, len(packed))
			}
			if got := readFile(t, root, stored.RelPath); got != content {
				t.Fatal("stored bytes differ from the decoded content")
			}
		})
	}
	t.Run("bomb", func(t *testing.T) {
		s, root := newSpool(t)
		bomb := pack(t, strings.Repeat("\x00", 8<<20)) // about 8 KB packed, 8 MiB unpacked
		options := spool.PutOptions{Encoding: spool.EncodingGzip, ExpectedSourceSize: -1, MaxContentBytes: 1 << 20}
		if _, err := s.Put(ref("bomb.txt.gz"), bytes.NewReader(bomb), options); !errors.Is(err, spool.ErrTooLarge) {
			t.Fatalf("err = %v, want ErrTooLarge", err)
		}
		assertNothingVisible(t, root)
	})
	t.Run("plain", func(t *testing.T) {
		s, root := newSpool(t)
		options := spool.PutOptions{Encoding: spool.EncodingPlain, ExpectedSourceSize: -1, MaxContentBytes: 4}
		if _, err := s.Put(ref("p.txt"), strings.NewReader("12345"), options); !errors.Is(err, spool.ErrTooLarge) {
			t.Fatalf("err = %v, want ErrTooLarge", err)
		}
		assertNothingVisible(t, root)
	})
}

type failingReader struct {
	data []byte
	err  error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

func TestPut_SourceReadFails_IsNotReportedAsCorruptAndLeavesNothing(t *testing.T) {
	// Catches: a network error being classed as a corrupt file, and a partial file staying.
	broken := errors.New("connection reset")
	for name, c := range map[string]struct {
		encoding spool.Encoding
		data     []byte
	}{
		"plain": {spool.EncodingPlain, []byte("partial")},
		"gzip":  {spool.EncodingGzip, pack(t, strings.Repeat(logLine, 50))[:12]},
	} {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			options := spool.PutOptions{Encoding: c.encoding, ExpectedSourceSize: -1, MaxContentBytes: limit}
			_, err := s.Put(ref("x.txt.gz"), &failingReader{data: c.data, err: broken}, options)
			if !errors.Is(err, broken) || errors.Is(err, spool.ErrCorrupt) {
				t.Fatalf("err = %v, want the read error and not ErrCorrupt", err)
			}
			assertNothingVisible(t, root)
		})
	}
}

func TestPut_InvalidReference_IsRejectedBeforeTheDiskIsTouched(t *testing.T) {
	// Catches: path traversal through any path part, control characters in names, a name that
	// cannot be extended by a hash suffix, and folders created before validation.
	long := func(n int) string { return strings.Repeat("n", n-4) + ".txt" }
	cases := map[string]spool.FileRef{
		"cluster-traversal":  {Cluster: "..", Node: "n1", Service: "S", Name: "a", Day: day},
		"cluster-slash":      {Cluster: "a/b", Node: "n1", Service: "S", Name: "a", Day: day},
		"cluster-empty":      {Cluster: "", Node: "n1", Service: "S", Name: "a", Day: day},
		"node-empty":         {Cluster: "c1", Node: "", Service: "S", Name: "a", Day: day},
		"node-leading-dot":   {Cluster: "c1", Node: ".hidden", Service: "S", Name: "a", Day: day},
		"service-slash":      {Cluster: "c1", Node: "n1", Service: "a/../b", Name: "a", Day: day},
		"service-only-space": {Cluster: "c1", Node: "n1", Service: " ", Name: "a", Day: day},
		"name-empty":         {Cluster: "c1", Node: "n1", Service: "S", Name: "", Day: day},
		"name-dot":           {Cluster: "c1", Node: "n1", Service: "S", Name: ".", Day: day},
		"name-dotdot":        {Cluster: "c1", Node: "n1", Service: "S", Name: "..", Day: day},
		"name-slash":         {Cluster: "c1", Node: "n1", Service: "S", Name: "a/b", Day: day},
		"name-backslash":     {Cluster: "c1", Node: "n1", Service: "S", Name: `a\b`, Day: day},
		"name-newline":       {Cluster: "c1", Node: "n1", Service: "S", Name: "a\nb", Day: day},
		"name-191-bytes":     {Cluster: "c1", Node: "n1", Service: "S", Name: long(191), Day: day},
		"day-zero":           {Cluster: "c1", Node: "n1", Service: "S", Name: "a"},
	}
	for name, reference := range cases {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			_, err := s.Put(reference, strings.NewReader("x"), plain(1))
			if !errors.Is(err, spool.ErrInvalidName) {
				t.Fatalf("err = %v, want ErrInvalidName", err)
			}
			assertNothingVisible(t, root)
		})
	}
	t.Run("name-190-bytes-is-valid", func(t *testing.T) {
		s, _ := newSpool(t)
		reference := ref(long(190))
		if _, err := s.Put(reference, strings.NewReader("x"), plain(1)); err != nil {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestPut_GzipNameWithoutSuffix_IsRejected(t *testing.T) {
	// Catches: a gzip file stored under a name that still claims to be packed or has no stem.
	for _, name := range []string{"a.txt", ".gz", "a.gz.txt"} {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			_, err := s.Put(ref(name), bytes.NewReader(pack(t, "x")), gzipped(-1))
			if !errors.Is(err, spool.ErrInvalidName) {
				t.Fatalf("err = %v, want ErrInvalidName", err)
			}
			assertNothingVisible(t, root)
		})
	}
}

func TestPut_InvalidOptions_AreRejected(t *testing.T) {
	// Catches: a missing source (nil pointer), an unknown encoding, and a non-positive limit
	// being accepted (which would store nothing or everything).
	s, root := newSpool(t)
	source := strings.NewReader("x")
	cases := map[string]struct {
		src     io.Reader
		options spool.PutOptions
	}{
		"nil-source":     {nil, plain(1)},
		"unknown-enc":    {source, spool.PutOptions{Encoding: "zip", ExpectedSourceSize: -1, MaxContentBytes: limit}},
		"limit-zero":     {source, spool.PutOptions{Encoding: spool.EncodingPlain, ExpectedSourceSize: -1, MaxContentBytes: 0}},
		"limit-negative": {source, spool.PutOptions{Encoding: spool.EncodingPlain, ExpectedSourceSize: -1, MaxContentBytes: -1}},
	}
	for name, c := range cases {
		if _, err := s.Put(ref("a.txt"), c.src, c.options); err == nil {
			t.Fatalf("%s: no error", name)
		}
	}
	assertNothingVisible(t, root)
}

func TestPut_ConcurrentSameName_NeverLosesOrOverwritesAVersion(t *testing.T) {
	// Catches: a race in link/compare that overwrites a version or loses a file when several
	// downloads of one reused name finish together. Run with -race.
	s, root := newSpool(t)
	const writers = 8
	paths := make([]string, writers)
	var group sync.WaitGroup
	for index := range writers {
		group.Add(1)
		go func() {
			defer group.Done()
			content := strings.Repeat("v", index+1)
			stored, err := s.Put(ref("a.txt"), strings.NewReader(content), plain(int64(len(content))))
			if err != nil {
				t.Errorf("writer %d: %v", index, err)
				return
			}
			paths[index] = stored.RelPath
		}()
	}
	group.Wait()
	seen := map[string]bool{}
	for index, path := range paths {
		if seen[path] {
			t.Fatalf("two versions share %s", path)
		}
		seen[path] = true
		if got := readFile(t, root, path); got != strings.Repeat("v", index+1) {
			t.Fatalf("%s holds %q", path, got)
		}
	}
	if got := entries(t, root, dayDir); len(got) != writers {
		t.Fatalf("files = %v, want %d", got, writers)
	}
}

func TestExistsAndRemove_PathsOutsideLogs_AreRefused(t *testing.T) {
	// Catches: Remove deleting the volume marker, the temporary area or anything outside logs/
	// through absolute paths, "..", or a path that is only the logs folder.
	s, root := newSpool(t)
	if _, err := s.CreateVolumeID(); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"../x", "/etc/passwd", ".volume-id", "logs", ".tmp/part-1", "logs/../.volume-id", ""} {
		if _, err := s.Exists(path); !errors.Is(err, spool.ErrOutsideRoot) {
			t.Errorf("Exists(%q) err = %v, want ErrOutsideRoot", path, err)
		}
		if err := s.Remove(path); !errors.Is(err, spool.ErrOutsideRoot) {
			t.Errorf("Remove(%q) err = %v, want ErrOutsideRoot", path, err)
		}
	}
	if _, err := os.Stat(filepath.Join(root, ".volume-id")); err != nil {
		t.Fatalf("marker was removed: %v", err)
	}
}

func TestExistsAndRemove_SymlinkOutOfRoot_IsRefusedAndTargetSurvives(t *testing.T) {
	// Catches: following a link out of the data directory and deleting foreign data.
	s, root := newSpool(t)
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "victim"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "logs", "link")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exists("logs/link/victim"); !errors.Is(err, spool.ErrOutsideRoot) {
		t.Fatalf("Exists err = %v", err)
	}
	if err := s.Remove("logs/link/victim"); !errors.Is(err, spool.ErrOutsideRoot) {
		t.Fatalf("Remove err = %v", err)
	}
	if got := readFile(t, outside, "victim"); got != "keep" {
		t.Fatalf("victim = %q", got)
	}
}

func TestExistsAndRemove_StoredFile_ReportsAndDeletes(t *testing.T) {
	// Catches: Exists staying true after the delete, Remove of a missing file passing silently
	// (the sweep needs fs.ErrNotExist), and Remove deleting the folder.
	s, root := newSpool(t)
	stored := mustPut(t, s, "a.txt", first)
	if ok, err := s.Exists(stored.RelPath); err != nil || !ok {
		t.Fatalf("Exists = %v, %v, want true", ok, err)
	}
	if err := s.Remove(stored.RelPath); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.Exists(stored.RelPath); err != nil || ok {
		t.Fatalf("Exists after Remove = %v, %v, want false", ok, err)
	}
	if err := s.Remove(stored.RelPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("second Remove err = %v, want fs.ErrNotExist", err)
	}
	if got := entries(t, root, dayDir); len(got) != 0 {
		t.Fatalf("files = %v", got)
	}
	if ok, err := s.Exists("logs/c1/n1/none/2026-01-01/x"); err != nil || ok {
		t.Fatalf("missing folder: %v, %v, want false and no error", ok, err)
	}
}

func TestPruneEmptyDays_KeepsTodayAndYesterdayInUTC(t *testing.T) {
	// Catches: removing today's or yesterday's folder (a race with Put), keeping old empty ones,
	// removing a folder that holds a file, touching folders that are no dates, and using the
	// local day instead of the UTC day.
	build := func(t *testing.T, root string) {
		for _, name := range []string{"2026-11-02", "2026-11-03", "2026-11-04", "2026-11-05", "2026-11-06", "notaday"} {
			if err := os.MkdirAll(filepath.Join(root, "logs/c1/n1/S", name), 0o770); err != nil {
				t.Fatal(err)
			}
		}
		keep := filepath.Join(root, "logs/c1/n1/S/2026-11-02/f.txt")
		if err := os.WriteFile(keep, []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		name    string
		now     time.Time
		removed []string
	}{
		// Yesterday is 11-05, so 11-03 and 11-04 go; 11-02 holds a file.
		{"utc-midday", time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC), []string{"2026-11-03", "2026-11-04"}},
		// 00:30 at UTC+2 is 22:30 UTC on the 5th, so yesterday is 11-04 and only 11-03 goes.
		{"local-day-differs", time.Date(2026, 11, 6, 0, 30, 0, 0, time.FixedZone("east", 2*3600)), []string{"2026-11-03"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, root := newSpool(t)
			build(t, root)
			pruned, err := s.PruneEmptyDays(c.now)
			if err != nil {
				t.Fatal(err)
			}
			if pruned != len(c.removed) {
				t.Fatalf("pruned = %d, want %d", pruned, len(c.removed))
			}
			for _, name := range []string{"2026-11-03", "2026-11-04"} {
				_, err := os.Stat(filepath.Join(root, "logs/c1/n1/S", name))
				gone := errors.Is(err, fs.ErrNotExist)
				want := false
				for _, removed := range c.removed {
					want = want || removed == name
				}
				if gone != want {
					t.Fatalf("%s gone=%v, want %v", name, gone, want)
				}
			}
			for _, name := range []string{"2026-11-02", "2026-11-05", "2026-11-06", "notaday"} {
				if _, err := os.Stat(filepath.Join(root, "logs/c1/n1/S", name)); err != nil {
					t.Fatalf("%s must stay: %v", name, err)
				}
			}
		})
	}
}

func TestVolumeID_CreateAndRead_RoundTripOutsideLogs(t *testing.T) {
	// Catches: a marker inside logs/ (the Agent would delete it), a marker that is not read back,
	// whitespace around the id, and a missing marker not reading as "".
	s, root := newSpool(t)
	if got, err := s.ReadVolumeID(); err != nil || got != "" {
		t.Fatalf("missing marker: %q, %v, want empty and no error", got, err)
	}
	id, err := s.CreateVolumeID()
	if err != nil || id == "" {
		t.Fatalf("CreateVolumeID = %q, %v", id, err)
	}
	if got := readFile(t, root, ".volume-id"); got != id {
		t.Fatalf("marker holds %q, want %q", got, id)
	}
	if got, err := s.ReadVolumeID(); err != nil || got != id {
		t.Fatalf("ReadVolumeID = %q, %v, want %q", got, err, id)
	}
	if got := entries(t, root, "logs"); len(got) != 0 {
		t.Fatalf("logs/ = %v", got)
	}
	if got := entries(t, root, ".tmp"); len(got) != 0 {
		t.Fatalf(".tmp = %v", got)
	}
	if err := os.WriteFile(filepath.Join(root, ".volume-id"), []byte("  abc \n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.ReadVolumeID(); got != "abc" {
		t.Fatalf("trimmed = %q, want abc", got)
	}
}

func TestVolumeID_MarkerUnreadable_ReturnsErrorNotEmpty(t *testing.T) {
	// Catches: a read error being mistaken for a missing marker (which would adopt the volume).
	s, root := newSpool(t)
	if err := os.Mkdir(filepath.Join(root, ".volume-id"), 0o700); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ReadVolumeID(); err == nil {
		t.Fatalf("ReadVolumeID = %q, nil; want an error", got)
	}
}

func TestCleanTemp_RemovesLeftoversOfAnEarlierProcessOnly(t *testing.T) {
	// Catches: leftovers piling up in .tmp and CleanTemp touching the visible files.
	s, root := newSpool(t)
	stored := mustPut(t, s, "a.txt", first)
	if err := os.WriteFile(filepath.Join(root, ".tmp", "part-1"), []byte("half"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, ".tmp", "dir", "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := s.CleanTemp(); err != nil {
		t.Fatal(err)
	}
	if got := entries(t, root, ".tmp"); len(got) != 0 {
		t.Fatalf(".tmp = %v", got)
	}
	if got := readFile(t, root, stored.RelPath); got != first {
		t.Fatalf("stored file = %q", got)
	}
}
