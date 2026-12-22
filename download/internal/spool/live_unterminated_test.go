package spool_test

import (
	"errors"
	"io/fs"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

const unterminatedRel = "live/lab/cucm1/CiscoCallManager/calllogs_1~g20261120T101500Z.txt"

func TestLiveUnterminated_LastByteOfTheFile_DecidesTheAnswer(t *testing.T) {
	// A live file ends with an incomplete line when it is not empty and its last byte is not a line
	// feed (byte 0x0A). A carriage return before the line feed belongs to the line, so "L1\r\n" is
	// complete and "L1\r" is not. Catches: a check of the first byte or of the line count, a check
	// for "\r\n" instead of "\n", a CR taken as a line end, an empty file reported as incomplete (the
	// sweep would count a file that never had a line), and an off-by-one that reads the byte before
	// the last.
	cases := []struct {
		name    string
		content string
		want    bool
	}{
		{"empty-file", "", false},
		{"only-a-line-feed", "\n", false},
		{"one-complete-line", "L1\n", false},
		{"two-complete-lines", "L1\nL2\n", false},
		{"complete-line-with-carriage-return", "L1\r\n", false},
		{"one-byte-without-line-feed", "x", true},
		{"one-complete-line-and-a-partial-one", "L1\nL2", true},
		{"carriage-return-at-the-end", "L1\r", true},
		{"line-feed-before-the-last-byte-only", "L1\nL", true},
		{"unicode-without-line-feed", "L1\nÄ", true},
		{"unicode-with-line-feed", "L1\nÄ\n", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, _ := newSpool(t)
			if _, err := s.AppendLive(unterminatedRel, strings.NewReader(c.content), true); err != nil {
				t.Fatal(err)
			}
			got, err := s.LiveUnterminated(unterminatedRel)
			if err != nil || got != c.want {
				t.Fatalf("LiveUnterminated(%q) = %v, %v; want %v, nil", c.content, got, err, c.want)
			}
		})
	}
}

func TestLiveUnterminated_FileOfSeveralBlocks_ReadsTheLastByteNotTheFirstBlock(t *testing.T) {
	// 100,000 bytes of "a" lines. The file ends in a line feed in one case and in "b" in the other.
	// Catches: a reader that looks only at a buffer of the first block (the first block ends in a
	// line feed in both cases, and in neither of them is the end seen).
	body := strings.Repeat("aaaaaaaaa\n", 10000)
	cases := map[string]bool{body: false, body + "b": true}
	for content, want := range cases {
		s, _ := newSpool(t)
		if _, err := s.AppendLive(unterminatedRel, strings.NewReader(content), true); err != nil {
			t.Fatal(err)
		}
		got, err := s.LiveUnterminated(unterminatedRel)
		if err != nil || got != want {
			t.Fatalf("LiveUnterminated of %d bytes = %v, %v; want %v", len(content), got, err, want)
		}
	}
}

func TestLiveUnterminated_MissingFile_ReturnsAnErrorThatWrapsNotExistAndFalse(t *testing.T) {
	// The sweep removes a file that is already gone without a count and without a warning, which it
	// decides on fs.ErrNotExist. Catches: false with a nil error for a missing file (hides that the
	// check did not run), an error that does not wrap fs.ErrNotExist.
	s, _ := newSpool(t)
	got, err := s.LiveUnterminated(unterminatedRel)
	if got || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("LiveUnterminated of a missing file = %v, %v; want false and not exist", got, err)
	}
}

func TestLiveUnterminated_PathOutsideLive_ReturnsErrOutsideRoot(t *testing.T) {
	// Catches: a check that reads a file of logs/ or .tmp/, and a path that leaves the root with "..".
	s, _ := newSpool(t)
	for _, rel := range []string{
		"logs/lab/cucm1/x.txt", ".tmp/x", "x.txt", "live", "live/../logs/x.txt", "../live/x.txt", "/live/x.txt",
	} {
		got, err := s.LiveUnterminated(rel)
		if got || !errors.Is(err, spool.ErrOutsideRoot) {
			t.Errorf("LiveUnterminated(%q) = %v, %v; want false and ErrOutsideRoot", rel, got, err)
		}
	}
}

func TestLiveUnterminated_DoesNotChangeTheFile(t *testing.T) {
	// Catches: a check that opens the file for writing or truncates it, or that adds a line feed.
	s, root := newSpool(t)
	if _, err := s.AppendLive(unterminatedRel, strings.NewReader("L1\nL2"), true); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if got, err := s.LiveUnterminated(unterminatedRel); err != nil || !got {
			t.Fatalf("LiveUnterminated = %v, %v; want true", got, err)
		}
	}
	if got := readFile(t, root, unterminatedRel); got != "L1\nL2" {
		t.Fatalf("file = %q after the checks, want it unchanged", got)
	}
}
