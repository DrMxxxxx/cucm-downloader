// Package live mirrors growing files of CUCM, the active call logs and the Tomcat catalina.out, as
// append-only files below live/. A pure core decides what to append and when a new generation
// starts. The Mirror is the shell around it.
package live

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"hash"
)

const (
	lineFeed = '\n'

	// gzipFirstByte and gzipSecondByte are the magic bytes of a gzip stream.
	gzipFirstByte  = 0x1f
	gzipSecondByte = 0x8b
	gzipMagicBytes = 2
)

// Content sums up the bytes of one fetched file. Size is the number of bytes, PrefixSHA256 the
// SHA-256 of the first PrefixLength bytes, or of all bytes if there are fewer, LastLineEnd the offset
// just after the last line feed (0 if there is none), and Gzip is true if the bytes start with the
// gzip magic bytes. LineEndSHA256 is the SHA-256 of the first LastLineEnd bytes and SHA256 the one
// of all Size bytes. All hashes are lower-case hex.
type Content struct {
	Size          int64
	PrefixSHA256  string
	LastLineEnd   int64
	LineEndSHA256 string
	SHA256        string
	Gzip          bool
}

// Scanner watches the bytes of one file in a stream and sums them up. It is an io.Writer that never
// fails, and it holds constant memory. One running digest covers all bytes, and the hashes of the
// prefix and of the complete lines are snapshots of it: Sum does not change its state.
type Scanner struct {
	prefixLength int64
	digest       hash.Hash
	size         int64
	lastLineEnd  int64
	head         [gzipMagicBytes]byte

	// prefixDone is set once the digest passed prefixLength. A shorter stream has the digest of
	// all bytes as its prefix hash.
	prefixDone bool
	prefix     [sha256.Size]byte
	lineEnd    [sha256.Size]byte
}

// NewScanner returns a scanner that hashes the first prefixLength bytes. A negative length counts
// as 0.
func NewScanner(prefixLength int64) *Scanner {
	return &Scanner{
		prefixLength: max(prefixLength, 0), digest: sha256.New(),
		// Without a line feed, the complete lines are empty.
		lineEnd: sha256.Sum256(nil),
	}
}

// Write takes the next bytes of the stream. It always accepts all of them.
func (s *Scanner) Write(p []byte) (int, error) {
	if s.size < gzipMagicBytes {
		copy(s.head[s.size:], p)
	}
	hashed := 0
	snapshot := func(cut int, into *[sha256.Size]byte) {
		s.digest.Write(p[hashed:cut])
		hashed = cut
		s.digest.Sum(into[:0])
	}
	prefixCut, lineCut := -1, -1
	if room := s.prefixLength - s.size; !s.prefixDone && room <= int64(len(p)) {
		prefixCut = int(room)
	}
	if last := bytes.LastIndexByte(p, lineFeed); last >= 0 {
		lineCut = last + 1
		s.lastLineEnd = s.size + int64(lineCut)
	}
	if prefixCut >= 0 && (lineCut < 0 || prefixCut <= lineCut) {
		snapshot(prefixCut, &s.prefix)
		s.prefixDone = true
		prefixCut = -1
	}
	if lineCut >= 0 {
		snapshot(lineCut, &s.lineEnd)
	}
	if prefixCut >= 0 {
		snapshot(prefixCut, &s.prefix)
		s.prefixDone = true
	}
	s.digest.Write(p[hashed:])
	s.size += int64(len(p))
	return len(p), nil
}

// Result returns the sum of the bytes written so far.
func (s *Scanner) Result() Content {
	total := s.digest.Sum(nil)
	prefix := total
	if s.prefixDone {
		prefix = s.prefix[:]
	}
	return Content{
		Size:          s.size,
		PrefixSHA256:  hex.EncodeToString(prefix),
		LastLineEnd:   s.lastLineEnd,
		LineEndSHA256: hex.EncodeToString(s.lineEnd[:]),
		SHA256:        hex.EncodeToString(total),
		Gzip:          s.size >= gzipMagicBytes && s.head[0] == gzipFirstByte && s.head[1] == gzipSecondByte,
	}
}
