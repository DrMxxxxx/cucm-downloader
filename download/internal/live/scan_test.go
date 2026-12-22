package live_test

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
)

// All data is synthetic.
const (
	shaOfNothing = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	shaOfAbc     = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
)

// sum is the SHA-256 of a text as hex. The standard library is the oracle, not the code under test.
func sum(text string) string {
	digest := sha256.Sum256([]byte(text))
	return hex.EncodeToString(digest[:])
}

// scan writes the chunks to a scanner of the given prefix length and returns its result.
func scan(t *testing.T, prefixLength int64, chunks ...string) live.Content {
	t.Helper()
	scanner := live.NewScanner(prefixLength)
	for _, chunk := range chunks {
		written, err := scanner.Write([]byte(chunk))
		if written != len(chunk) || err != nil {
			t.Fatalf("Write(%q) = %d, %v; want %d, nil", chunk, written, err, len(chunk))
		}
	}
	return scanner.Result()
}

func TestScanner_NothingWritten_IsEmptyAndHashesNothing(t *testing.T) {
	// Catches: a result for an empty file that is not the SHA-256 of no bytes (the state stores that
	// hash for offset 0), a last line end other than 0, a size other than 0, or gzip reported.
	got := scan(t, 10)
	want := live.Content{Size: 0, PrefixSHA256: shaOfNothing, LastLineEnd: 0, LineEndSHA256: shaOfNothing, SHA256: shaOfNothing, Gzip: false}
	if got != want {
		t.Fatalf("Result = %+v, want %+v", got, want)
	}
}

func TestScanner_LinesWithCarriageReturnAndIncompleteTail_EndsAtTheLastLineFeed(t *testing.T) {
	// Worked by hand: "a\n" is 2 bytes, "bb\r\n" is 4 bytes (offsets 2 to 5, line feed at 5), "ccc" is
	// 3 bytes. Size 9. The last line feed is at index 5, so the last line ends at 6 and "ccc" waits.
	// Catches: a line end at the last line feed index (5) instead of after it, a carriage return
	// taken as a line end (4 would be wrong), an incomplete tail counted as a line (9).
	got := scan(t, 6, "a\nbb\r\nccc")
	want := live.Content{Size: 9, PrefixSHA256: sum("a\nbb\r\n"), LastLineEnd: 6,
		LineEndSHA256: sum("a\nbb\r\n"), SHA256: sum("a\nbb\r\nccc")}
	if got != want {
		t.Fatalf("Result = %+v, want %+v", got, want)
	}
}

func TestScanner_OnlyAnIncompleteLine_HasNoLineEnd(t *testing.T) {
	// Catches: a file without any line feed that counts as complete (the tail would be appended
	// before its line is finished).
	got := scan(t, 0, "abc")
	want := live.Content{Size: 3, PrefixSHA256: shaOfNothing, LastLineEnd: 0, LineEndSHA256: shaOfNothing, SHA256: shaOfAbc}
	if got != want {
		t.Fatalf("Result = %+v, want %+v", got, want)
	}
}

func TestScanner_ContentEndingWithLineFeed_EndsAtItsSize(t *testing.T) {
	// Catches: an off-by-one at the last byte (size 2, line end 2).
	got := scan(t, 2, "a\n")
	want := live.Content{Size: 2, PrefixSHA256: sum("a\n"), LastLineEnd: 2, LineEndSHA256: sum("a\n"), SHA256: sum("a\n")}
	if got != want {
		t.Fatalf("Result = %+v, want %+v", got, want)
	}
}

func TestScanner_SingleLineFeed_EndsAtOne(t *testing.T) {
	// Catches: a line feed at index 0 that is lost (line end 0 would mean "no complete line").
	got := scan(t, 1, "\n")
	want := live.Content{Size: 1, PrefixSHA256: sum("\n"), LastLineEnd: 1, LineEndSHA256: sum("\n"), SHA256: sum("\n")}
	if got != want {
		t.Fatalf("Result = %+v, want %+v", got, want)
	}
}

func TestScanner_ChunkBoundaries_DoNotChangeTheResult(t *testing.T) {
	// The same 9 bytes written in one piece, byte by byte, and with a boundary right before and right
	// after the line feed and inside the prefix. Catches: a line end that is computed per chunk
	// without the bytes before it, a prefix hash that restarts or skips at a boundary, and a size
	// that is not cumulative.
	text := "a\nbb\r\nccc"
	want := live.Content{Size: 9, PrefixSHA256: sum("a\nbb"), LastLineEnd: 6, LineEndSHA256: sum("a\nbb\r\n"), SHA256: sum(text)}
	splits := map[string][]string{
		"one-piece":           {text},
		"byte-by-byte":        {"a", "\n", "b", "b", "\r", "\n", "c", "c", "c"},
		"before-line-feed":    {"a\nbb\r", "\nccc"},
		"after-line-feed":     {"a\nbb\r\n", "ccc"},
		"inside-the-prefix":   {"a\nb", "b\r\nccc"},
		"empty-chunks-inside": {"a\nbb", "", "\r\nccc", ""},
	}
	for name, chunks := range splits {
		t.Run(name, func(t *testing.T) {
			if got := scan(t, 4, chunks...); got != want {
				t.Fatalf("Result = %+v, want %+v", got, want)
			}
		})
	}
}

func TestScanner_PrefixLength_HashesExactlyThatManyBytes(t *testing.T) {
	// For n - 1, n and n + 1 around the content length 3 ("abc") and for 0 and a negative length.
	// A prefix longer than the content hashes all bytes. Catches: a hash that includes one byte too
	// many or too few, a negative length that panics or hashes something, and a prefix hash that
	// is empty when the prefix is longer than the content.
	cases := []struct {
		name   string
		prefix int64
		want   string
	}{
		{"negative-counts-as-zero", -5, shaOfNothing},
		{"zero", 0, shaOfNothing},
		{"one", 1, sum("a")},
		{"content-length-minus-one", 2, sum("ab")},
		{"content-length", 3, shaOfAbc},
		{"content-length-plus-one", 4, shaOfAbc},
		{"far-beyond", 1 << 40, shaOfAbc},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := scan(t, c.prefix, "abc")
			if got.PrefixSHA256 != c.want || got.Size != 3 {
				t.Fatalf("PrefixSHA256 = %s, Size = %d; want %s, 3", got.PrefixSHA256, got.Size, c.want)
			}
		})
	}
}

func TestScanner_GzipMagic_IsRecognisedAtTheStartOnly(t *testing.T) {
	// Catches: a check on the wrong bytes (only 0x1f), a check that needs more than two bytes, a
	// check that looks anywhere in the content, a magic split across two writes that is missed, and a
	// one-byte file that counts as gzip.
	cases := []struct {
		name   string
		chunks []string
		want   bool
	}{
		{"magic-and-more", []string{"\x1f\x8bpayload"}, true},
		{"exactly-the-two-bytes", []string{"\x1f\x8b"}, true},
		{"split-across-writes", []string{"\x1f", "\x8b", "x"}, true},
		{"first-byte-only", []string{"\x1f"}, false},
		{"second-byte-differs", []string{"\x1f\x8c"}, false},
		{"first-byte-differs", []string{"\x1e\x8b"}, false},
		{"bytes-swapped", []string{"\x8b\x1f"}, false},
		{"magic-not-at-the-start", []string{"x\x1f\x8b"}, false},
		{"plain-text", []string{"calllog\n"}, false},
		{"empty", nil, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := scan(t, 0, c.chunks...).Gzip; got != c.want {
				t.Fatalf("Gzip = %v, want %v", got, c.want)
			}
		})
	}
}
