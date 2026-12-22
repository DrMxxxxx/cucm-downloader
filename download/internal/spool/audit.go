package spool

import (
	"bytes"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	// auditMarker starts the audit stamp. The format is defined in section 2.3 of
	// docs/design/buffer-contract.md.
	auditMarker = "~a"

	// auditShape is the form of the first 27 bytes of a header line, HH:MM:SS.mmm HDR|MM/DD/YYYY.
	// A 'd' stands for one digit, every other byte stands for itself. Range checks follow in
	// parseAuditHeader.
	auditShape = "dd:dd:dd.ddd HDR|dd/dd/dddd"

	auditShapeDigit = 'd'

	// auditPrefixBytes is the part of a header line that tells it from a record line. A line that
	// matches it is a header, so a bad date after it makes the whole file unstamped.
	auditPrefixBytes = len("dd:dd:dd.ddd HDR|")

	auditShapeBytes = len(auditShape)

	// auditStampLength is the size of ~a<YYYYMMDD>T<HHMMSSmmm> in bytes.
	auditStampLength = len(auditMarker) + len("YYYYMMDD") + len("T") + len("HHMMSSmmm")

	hexBase = 16

	secondsPerDay = 24 * 60 * 60
)

// auditScanner finds the audit stamp while the content passes by. It is an io.Writer sink that
// always accepts every byte. Its memory is constant: the first bytes of the current line and the map
// of day changes, which the name limit bounds. It stops looking (goes inert) at the first fact that
// rules the stamp out, so a file that is no audit file costs one byte of work.
type auditScanner struct {
	inert bool

	// budget is how many bytes the map may still grow before the name would exceed maxNameBytes.
	budget int

	// pos is the number of content bytes seen, lineStart the position of the current line's first byte.
	pos       int64
	lineStart int64

	// line holds the first bytes of the current line, of which the first filled are valid. skipping
	// means the rest of the line is ignored up to its line feed.
	line     [auditShapeBytes]byte
	filled   int
	skipping bool

	// hasBase is set by the first header, which also fixes stamp, baseDate and the day count.
	hasBase  bool
	stamp    string
	baseDate time.Time
	lastDays int
	entries  []byte
}

// newAuditScanner returns a scanner for the file with the base name name. It starts inert if no
// stamp can be added: the name already holds the marker, or the stamp alone would exceed the limit
// on the length of a name.
func newAuditScanner(name string) *auditScanner {
	budget := maxNameBytes - len(name) - auditStampLength
	return &auditScanner{inert: budget < 0 || strings.Contains(name, auditMarker), budget: budget}
}

// Write scans b. It never fails and never keeps b.
func (a *auditScanner) Write(b []byte) (int, error) {
	total := len(b)
	for len(b) > 0 && !a.inert {
		if a.skipping {
			b = a.skipLine(b)
			continue
		}
		a.collect(b[0])
		b = b[1:]
	}
	return total, nil
}

// skipLine drops b up to and including the next line feed and returns the rest.
func (a *auditScanner) skipLine(b []byte) []byte {
	end := bytes.IndexByte(b, '\n')
	if end < 0 {
		a.pos += int64(len(b))
		return nil
	}
	a.pos += int64(end) + 1
	a.startLine()
	return b[end+1:]
}

func (a *auditScanner) startLine() {
	a.skipping = false
	a.filled = 0
	a.lineStart = a.pos
}

// collect takes the next byte of the start of a line.
func (a *auditScanner) collect(c byte) {
	if !matchesAuditShape(a.filled, c) {
		a.mismatch(c)
		return
	}
	a.line[a.filled] = c
	a.filled++
	a.pos++
	if a.filled == auditShapeBytes {
		a.header()
	}
}

// mismatch handles a byte that breaks the header form. The first line must be a header, and a line
// that already matched the prefix is a broken header. Any other line is a record line.
func (a *auditScanner) mismatch(c byte) {
	if a.lineStart == 0 || a.filled >= auditPrefixBytes {
		a.inert = true
		return
	}
	a.pos++
	if c == '\n' {
		a.startLine()
		return
	}
	a.skipping = true
}

// matchesAuditShape tells whether byte c may stand at index of a header line.
func matchesAuditShape(index int, c byte) bool {
	if auditShape[index] == auditShapeDigit {
		return c >= '0' && c <= '9'
	}
	return c == auditShape[index]
}

// header takes a complete 27-byte header line start.
func (a *auditScanner) header() {
	a.skipping = true
	head, ok := parseAuditHeader(a.line[:])
	if !ok {
		a.inert = true
		return
	}
	date := time.Date(head.year, time.Month(head.month), head.day, 0, 0, 0, 0, time.UTC)
	if !a.hasBase {
		a.hasBase = true
		a.baseDate = date
		a.stamp = fmt.Sprintf("%s%04d%02d%02dT%02d%02d%02d%03d", auditMarker, head.year, head.month, head.day,
			head.hour, head.minute, head.second, head.milli)
	}
	days := int((date.Unix() - a.baseDate.Unix()) / secondsPerDay)
	switch {
	case days < a.lastDays:
		a.inert = true
	case days > a.lastDays:
		a.addEntry(days)
	}
}

// addEntry records a day change at the start of the current line.
func (a *auditScanner) addEntry(days int) {
	entry := "_" + strconv.FormatInt(a.lineStart, hexBase) + "-" + strconv.Itoa(days)
	if len(entry) > a.budget {
		a.inert = true
		return
	}
	a.budget -= len(entry)
	a.entries = append(a.entries, entry...)
	a.lastDays = days
}

// parseAuditHeader reads the values of a line that matches auditShape. ok is false if the clock or
// the date is not real.
func parseAuditHeader(line []byte) (head fileHead, ok bool) {
	number := func(from, to int) int {
		value, _ := strconv.Atoi(string(line[from:to])) // the shape allows digits only
		return value
	}
	head = fileHead{
		hour: number(0, 2), minute: number(3, 5), second: number(6, 8), milli: number(9, 12),
		month: number(17, 19), day: number(20, 22), year: number(23, 27),
		offsetSign: '+', // no offset in the header; the zero offset passes the range check
	}
	return head, head.valid()
}

// named returns name with the stamp and the map before its last extension, where the hash suffix
// of a name collision goes after them. It returns name unchanged if the content so far rules out a
// stamp. Call it after the whole content was written.
func (a *auditScanner) named(name string) string {
	cutOff := !a.skipping && a.filled >= auditPrefixBytes // the end of the file cut a header's date
	if a.inert || !a.hasBase || cutOff {
		return name
	}
	extension := filepath.Ext(name)
	return name[:len(name)-len(extension)] + a.stamp + string(a.entries) + extension
}
