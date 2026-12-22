package live_test

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
)

// One running digest with snapshots at the prefix, at the last line feed and at the end.

// wantContent works out the Content of the first written bytes of data from first principles: the
// standard library hashes slices of the data, and the offsets come from a search for the last line
// feed.
func wantContent(data string, prefixLength int64) live.Content {
	prefixLength = max(prefixLength, 0)
	lineEnd := int64(strings.LastIndexByte(data, '\n') + 1)
	return live.Content{
		Size:          int64(len(data)),
		PrefixSHA256:  sum(data[:min(prefixLength, int64(len(data)))]),
		LastLineEnd:   lineEnd,
		LineEndSHA256: sum(data[:lineEnd]),
		SHA256:        sum(data),
		Gzip:          strings.HasPrefix(data, "\x1f\x8b"),
	}
}

func TestScanner_RandomContentChunksAndPrefixLengths_EqualTheHashesOfTheSlices(t *testing.T) {
	// Fixed seeds. The data is short and made of "a", line feeds and a gzip lead byte, so the prefix
	// end lands before, on and after the last line feed, inside a chunk and exactly on a chunk
	// boundary, with chunks that may be empty. After every write the result must equal the one worked
	// out for the bytes written so far, which also proves that Result does not disturb the running
	// digest. Catches: a prefix snapshot taken at the wrong byte when it falls inside a chunk that
	// also holds the last line feed, a line-end snapshot that is lost when a later chunk has no line
	// feed, a digest that is fed twice or skipped around a snapshot, and a Result that finalises the
	// state (the next write would then hash from the wrong state).
	rng := rand.New(rand.NewPCG(118, 1))
	alphabet := []string{"a", "a", "a", "\n", "\x1f", "\x8b"}
	for caseNumber := range 4000 {
		var data strings.Builder
		for range rng.IntN(41) {
			data.WriteString(alphabet[rng.IntN(len(alphabet))])
		}
		text := data.String()
		prefix := int64(rng.IntN(len(text)+6) - 2)
		scanner := live.NewScanner(prefix)
		for written := 0; written < len(text); {
			size := rng.IntN(9)
			size = min(size, len(text)-written)
			chunk := text[written : written+size]
			if n, err := scanner.Write([]byte(chunk)); n != len(chunk) || err != nil {
				t.Fatalf("case %d: Write(%q) = %d, %v", caseNumber, chunk, n, err)
			}
			written += size
			if got, want := scanner.Result(), wantContent(text[:written], prefix); got != want {
				t.Fatalf("case %d, data %q, prefix %d, after %d bytes:\n got %+v\nwant %+v", caseNumber, text, prefix, written, got, want)
			}
		}
		if got, want := scanner.Result(), wantContent(text, prefix); got != want {
			t.Fatalf("case %d, data %q, prefix %d at the end:\n got %+v\nwant %+v", caseNumber, text, prefix, got, want)
		}
	}
}

func TestScanner_PrefixAndLineEndOnTheSameByteInOneChunk_BothSnapshotsAreTaken(t *testing.T) {
	// "ab\ncd" in one write with a prefix of 3: the prefix ends on the line feed. Expected by hand:
	// prefix hash = sum("ab\n"), line end = 3, line hash = sum("ab\n"), all = sum("ab\ncd").
	// Catches: the two snapshots at one cut that are mixed up or one of them skipped.
	got := scan(t, 3, "ab\ncd")
	want := live.Content{Size: 5, PrefixSHA256: sum("ab\n"), LastLineEnd: 3, LineEndSHA256: sum("ab\n"), SHA256: sum("ab\ncd")}
	if got != want {
		t.Fatalf("Result = %+v, want %+v", got, want)
	}
}

func TestScanner_PrefixAfterTheLastLineFeedInOneChunk_AndBefore_BothAreRight(t *testing.T) {
	// "ab\ncdef" in one write. A prefix of 5 lies behind the last line feed, a prefix of 2 before it.
	// Expected by hand: line end 3 in both; prefix hashes sum("ab\ncd") and sum("ab"). Catches: the
	// order of the snapshots in one chunk (the digest would be cut at the wrong place for one of the
	// two cases).
	for _, c := range []struct {
		prefix int64
		want   string
	}{{5, "ab\ncd"}, {2, "ab"}} {
		t.Run(fmt.Sprintf("prefix-%d", c.prefix), func(t *testing.T) {
			got := scan(t, c.prefix, "ab\ncdef")
			want := live.Content{Size: 7, PrefixSHA256: sum(c.want), LastLineEnd: 3, LineEndSHA256: sum("ab\n"), SHA256: sum("ab\ncdef")}
			if got != want {
				t.Fatalf("Result = %+v, want %+v", got, want)
			}
		})
	}
}

func TestScanner_LineEndSnapshotSurvivesLaterChunksWithoutLineFeed(t *testing.T) {
	// "a\n" then "bcd" then "ef". Expected by hand: line end 2 with the hash of "a\n", size 7, all hash
	// of "a\nbcdef". Catches: a line-end hash that is recomputed from the running digest at Result time
	// (it would hash everything), or one that is reset by a chunk without a line feed.
	got := scan(t, 100, "a\n", "bcd", "ef")
	want := live.Content{Size: 7, PrefixSHA256: sum("a\nbcdef"), LastLineEnd: 2, LineEndSHA256: sum("a\n"), SHA256: sum("a\nbcdef")}
	if got != want {
		t.Fatalf("Result = %+v, want %+v", got, want)
	}
}
