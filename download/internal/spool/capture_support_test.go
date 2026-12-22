package spool_test

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

func readAll(t *testing.T, r io.ReadCloser) string {
	t.Helper()
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(data)
}

func names(t *testing.T, dir string) []string {
	t.Helper()
	list, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := []string{}
	for _, entry := range list {
		out = append(out, entry.Name())
	}
	return out
}

func TestOpen_StoredFile_ReturnsItsContent(t *testing.T) {
	// Catches: a wrong root for the path, and content that is not the stored bytes.
	s, _ := newSpool(t)
	stored, err := s.Put(ref("a.txt"), strings.NewReader("hello"), plain(5))
	if err != nil {
		t.Fatal(err)
	}
	body, err := s.Open(stored.RelPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := readAll(t, body); got != "hello" {
		t.Fatalf("content = %q, want hello", got)
	}
}

func TestOpen_MissingFile_WrapsErrNotExist(t *testing.T) {
	// Catches: a missing file reported as another error, so that the capture cannot tell "deleted by
	// the Agent" (fetch it again) from a real failure.
	s, _ := newSpool(t)
	_, err := s.Open("logs/c1/n1/CiscoCallManager/2026-11-06/missing.txt")
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want fs.ErrNotExist", err)
	}
	if errors.Is(err, spool.ErrOutsideRoot) {
		t.Fatalf("a missing file must not be ErrOutsideRoot: %v", err)
	}
}

func TestOpen_PathOutsideLogs_IsRefused(t *testing.T) {
	// Catches: a read outside the logs area: the volume marker and the temporary area beside
	// logs/, a path that climbs out, an absolute path, the logs folder itself and an empty path.
	s, root := newSpool(t)
	if err := os.WriteFile(filepath.Join(root, ".volume-id"), []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{
		".volume-id", ".tmp/x", "../x", "logs/../.volume-id", "logs/../../x", filepath.Join(root, ".volume-id"), "logs", "", ".",
	} {
		t.Run(rel, func(t *testing.T) {
			body, err := s.Open(rel)
			if body != nil {
				body.Close()
			}
			if !errors.Is(err, spool.ErrOutsideRoot) {
				t.Fatalf("err = %v, want ErrOutsideRoot", err)
			}
		})
	}
}

// linkOutOfTheRoot creates a spool whose logs/ area holds a link to a file and a link to a folder,
// both outside the data directory.
func linkOutOfTheRoot(t *testing.T) *spool.Spool {
	t.Helper()
	s, root := newSpool(t)
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "secret.txt"), []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	logs := filepath.Join(root, "logs")
	if err := os.Symlink(filepath.Join(outside, "secret.txt"), filepath.Join(logs, "file-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(logs, "dir-link")); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestOpen_SymbolicLinkOutOfTheRoot_IsNeverRead(t *testing.T) {
	// Catches: a link below logs/ that leads out of the data directory and lets a read through. One
	// link points to a file, one to a folder; both lie outside the root. The error class is
	// checked in the tests below.
	s := linkOutOfTheRoot(t)
	for _, rel := range []string{"logs/file-link", "logs/dir-link/secret.txt"} {
		t.Run(rel, func(t *testing.T) {
			body, err := s.Open(rel)
			if body != nil {
				body.Close()
			}
			if err == nil || body != nil {
				t.Fatalf("Open returned a reader or no error: %v, %v", body, err)
			}
		})
	}
}

func TestOpen_LinkToAFolderOutOfTheRoot_ReturnsErrOutsideRoot(t *testing.T) {
	// Catches: a path through a linked folder that is not reported as ErrOutsideRoot, as the doc
	// comment of Open promises.
	s := linkOutOfTheRoot(t)
	body, err := s.Open("logs/dir-link/secret.txt")
	if body != nil {
		body.Close()
	}
	if !errors.Is(err, spool.ErrOutsideRoot) {
		t.Fatalf("err = %v, want ErrOutsideRoot", err)
	}
}

func TestOpen_LinkAsTheLastSegmentOutOfTheRoot_ReturnsErrOutsideRoot(t *testing.T) {
	// Catches: the doc comment of Open says a path "that leaves the root through a symbolic link" is
	// ErrOutsideRoot. For a link that is the file itself the error is the raw "path escapes from
	// parent" instead, because the check for a link stops before the last segment.
	s := linkOutOfTheRoot(t)
	body, err := s.Open("logs/file-link")
	if body != nil {
		body.Close()
	}
	if !errors.Is(err, spool.ErrOutsideRoot) {
		t.Fatalf("err = %v, want ErrOutsideRoot", err)
	}
}

func TestOpen_FileDeletedWhileOpen_StaysReadable(t *testing.T) {
	// Catches: a reader that fails when the Agent deletes the file during the copy (the file is
	// opened once and the handle stays valid).
	s, root := newSpool(t)
	stored, err := s.Put(ref("a.txt"), strings.NewReader("hello"), plain(5))
	if err != nil {
		t.Fatal(err)
	}
	body, err := s.Open(stored.RelPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, stored.RelPath)); err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, body); got != "hello" {
		t.Fatalf("content = %q, want hello", got)
	}
}

func TestOpenExisting_DataDirectoryWithLogs_ReadsAndWritesNothing(t *testing.T) {
	// Catches: a reader that creates folders (.tmp, the volume marker) or probe files in the
	// buffer of the Agent, and one that cannot read. The root holds only logs/ with one file.
	root := t.TempDir()
	dir := filepath.Join(root, "logs", "c1")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "f.txt"), []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := spool.OpenExisting(root)
	if err != nil {
		t.Fatalf("OpenExisting: %v", err)
	}
	body, err := s.Open("logs/c1/f.txt")
	if err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, body); got != "data" {
		t.Fatalf("content = %q", got)
	}
	if got := names(t, root); !reflect.DeepEqual(got, []string{"logs"}) {
		t.Fatalf("the data directory holds %v, want only logs", got)
	}
	if got := names(t, dir); !reflect.DeepEqual(got, []string{"f.txt"}) {
		t.Fatalf("logs/c1 holds %v", got)
	}
}

func TestOpenExisting_Refusals(t *testing.T) {
	// Catches: a relative root accepted, a data directory without logs/ accepted or created, and a
	// file named logs accepted. A missing logs/ wraps fs.ErrNotExist and is not created.
	t.Run("relative-root", func(t *testing.T) {
		if _, err := spool.OpenExisting("relative/path"); err == nil {
			t.Fatal("no error for a relative root")
		}
	})
	t.Run("no-logs-folder", func(t *testing.T) {
		root := t.TempDir()
		_, err := spool.OpenExisting(root)
		if !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("err = %v, want fs.ErrNotExist", err)
		}
		if got := names(t, root); len(got) != 0 {
			t.Fatalf("the root holds %v, want it empty", got)
		}
	})
	t.Run("missing-root", func(t *testing.T) {
		_, err := spool.OpenExisting(filepath.Join(t.TempDir(), "nope"))
		if !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("err = %v, want fs.ErrNotExist", err)
		}
	})
	t.Run("logs-is-a-file", func(t *testing.T) {
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, "logs"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := spool.OpenExisting(root); err == nil {
			t.Fatal("no error for a file named logs")
		}
	})
}

func TestStampTime_ValidStamps_GiveTheUTCInstant(t *testing.T) {
	// Catches: an offset that is ignored, added instead of subtracted, or read as decimal hours; the
	// milliseconds dropped; a day that does not roll back across midnight; and the largest offset
	// (+14:00) refused. Each instant is worked out by hand: local time minus the offset.
	cases := []struct {
		name string
		in   string
		want time.Time
	}{
		{"utc-with-milliseconds", "SDL001_100_000001~h20261119T095500123+0000.txt", time.Date(2026, 11, 19, 9, 55, 0, 123_000_000, time.UTC)},
		{"east-offset", "x~h20261119T105500000+0100.txt", time.Date(2026, 11, 19, 9, 55, 0, 0, time.UTC)},
		{"west-offset", "x~h20261119T095500000-0530.txt", time.Date(2026, 11, 19, 15, 25, 0, 0, time.UTC)},
		{"offset-with-minutes", "x~h20261119T100000000+0545.txt", time.Date(2026, 11, 19, 4, 15, 0, 0, time.UTC)},
		{"day-rolls-back", "x~h20261119T003000000+0100.txt", time.Date(2026, 11, 18, 23, 30, 0, 0, time.UTC)},
		{"day-rolls-forward", "x~h20261119T233000000-0100.txt", time.Date(2026, 11, 20, 0, 30, 0, 0, time.UTC)},
		{"largest-offset", "x~h20261119T120000000+1400.txt", time.Date(2026, 11, 18, 22, 0, 0, 0, time.UTC)},
		{"first-marker-is-no-stamp", "a~hzz~h20261119T095500000+0000.txt", time.Date(2026, 11, 19, 9, 55, 0, 0, time.UTC)},
		{"first-valid-stamp-counts", "a~h20261119T095500000+0000~h20261120T100000000+0000.txt", time.Date(2026, 11, 19, 9, 55, 0, 0, time.UTC)},
		{"leap-day", "x~h20240229T120000000+0000.txt", time.Date(2024, 2, 29, 12, 0, 0, 0, time.UTC)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok := spool.StampTime(c.in)
			if !ok || !got.Equal(c.want) || got.Location() != time.UTC {
				t.Fatalf("StampTime(%q) = %v, %v; want %v, true (UTC)", c.in, got, ok, c.want)
			}
		})
	}
}

func TestStampTime_NoValidStamp_ReturnsFalse(t *testing.T) {
	// Catches: a stamp accepted that the contract does not allow: an impossible date or time (month
	// 13, 31 November, 29 February 2027, hour 24, minute 60, second 60), an offset above 14:00 or
	// with minutes of 60 or more, a stamp cut short, lower-case "t", a missing sign, no marker, and
	// an empty name.
	cases := map[string]string{
		"no-marker":          "SDL001_100_000001.txt",
		"empty":              "",
		"marker-at-the-end":  "x~h",
		"cut-short":          "x~h20261119T0955",
		"month-13":           "x~h20261319T095500000+0000.txt",
		"month-0":            "x~h20260019T095500000+0000.txt",
		"31-november":        "x~h20261131T095500000+0000.txt",
		"29-february-2027":   "x~h20270229T095500000+0000.txt",
		"day-0":              "x~h20261100T095500000+0000.txt",
		"hour-24":            "x~h20261119T245500000+0000.txt",
		"minute-60":          "x~h20261119T096000000+0000.txt",
		"second-60":          "x~h20261119T095560000+0000.txt",
		"offset-minute-60":   "x~h20261119T095500000+0160.txt",
		"offset-14h01":       "x~h20261119T095500000+1401.txt",
		"offset-15h":         "x~h20261119T095500000+1500.txt",
		"lower-case-t":       "x~h20261119t095500000+0000.txt",
		"missing-sign":       "x~h20261119T095500000 0000.txt",
		"short-milliseconds": "x~h20261119T0955001+0000.txt",
	}
	for name, in := range cases {
		t.Run(name, func(t *testing.T) {
			if got, ok := spool.StampTime(in); ok {
				t.Fatalf("StampTime(%q) = %v, true; want false", in, got)
			}
		})
	}
}

func TestEncodingFor_LowerCaseGzSuffixOnly(t *testing.T) {
	// Catches: a name that CUCM does not compress treated as gzip (it would fail as corrupt), a
	// compressed one stored as it is, and a case-insensitive match (CUCM names are lower-case).
	cases := map[string]spool.Encoding{
		"SDL001_100_000001.txt.gz":  spool.EncodingGzip,
		"calllogs_000012.gz":        spool.EncodingGzip,
		".gz":                       spool.EncodingGzip,
		"SDL001_100_000001.txt":     spool.EncodingPlain,
		"SDL001_100_000001.txt.gzo": spool.EncodingPlain,
		"a.GZ":                      spool.EncodingPlain,
		"a.gz.txt":                  spool.EncodingPlain,
		"gz":                        spool.EncodingPlain,
		"":                          spool.EncodingPlain,
	}
	for name, want := range cases {
		t.Run(name, func(t *testing.T) {
			if got := spool.EncodingFor(name); got != want {
				t.Fatalf("EncodingFor(%q) = %q, want %q", name, got, want)
			}
		})
	}
}

func TestStoredDay_ReadsTheDayFolderOfAStoredPath(t *testing.T) {
	// Catches: the day taken from the wrong segment (the layout is logs/<cluster>/<node>/<service>/
	// <day>/...), a path of another area accepted, an invalid date accepted, a path that is too
	// short, and Windows-style separators that are not understood.
	day := time.Date(2026, 11, 6, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		in   string
		want time.Time
		ok   bool
	}{
		{"file-in-the-day-folder", "logs/c1/n1/CiscoCallManager/2026-11-06/a.txt", day, true},
		{"file-in-a-subfolder", "logs/c1/n1/CiscoCallManager/2026-11-06/sub/dir/a.txt", day, true},
		{"the-day-folder-itself", "logs/c1/n1/CiscoCallManager/2026-11-06", day, true},
		{"leap-day", "logs/c1/n1/CiscoCallManager/2024-02-29/a.txt", time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC), true},
		{"too-short", "logs/c1/n1/CiscoCallManager", time.Time{}, false},
		{"other-area", "data/c1/n1/CiscoCallManager/2026-11-06/a.txt", time.Time{}, false},
		{"month-13", "logs/c1/n1/CiscoCallManager/2026-13-06/a.txt", time.Time{}, false},
		{"31-november", "logs/c1/n1/CiscoCallManager/2026-11-31/a.txt", time.Time{}, false},
		{"not-a-date", "logs/c1/n1/CiscoCallManager/latest/a.txt", time.Time{}, false},
		{"date-one-level-up", "logs/c1/n1/2026-11-06/CiscoCallManager/a.txt", time.Time{}, false},
		{"empty", "", time.Time{}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok := spool.StoredDay(c.in)
			if ok != c.ok || !got.Equal(c.want) {
				t.Fatalf("StoredDay(%q) = %v, %v; want %v, %v", c.in, got, ok, c.want, c.ok)
			}
		})
	}
}
