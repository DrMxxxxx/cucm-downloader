package spool

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	// headBytes is how much of the decoded content Put keeps to find the file head. The head line
	// holds the date within its first 80 bytes or so, and anything longer is no head.
	headBytes = 256

	// stampLength is the size of a stamp in bytes. The format is defined in section 2.1 of
	// docs/design/buffer-contract.md.
	stampLength = 25

	stampMarker = "~h"

	// maxOffsetMinutes is the largest UTC offset that exists, 14:00 hours.
	maxOffsetMinutes = 14 * 60
)

// headPattern matches the first line of an SDL file: <seq> |HH:MM:SS.mmm |FileHead |UTC:+HH:MM,Date: YYYY/MM/DD,
// with optional padding before each bar and optional spaces around "Date:". Range checks follow in
// parseHead, because a regular expression cannot tell month 13 from month 12.
var headPattern = regexp.MustCompile(
	`^\d+(?:\.\d+)? *\|(\d{2}):(\d{2}):(\d{2})\.(\d{3}) *\|FileHead *\|UTC:([+-])(\d{2}):(\d{2}), *Date: *(\d{4})/(\d{2})/(\d{2}),`)

// stampPattern matches the stamp form of section 2.1 of the buffer contract, after the marker.
var stampPattern = regexp.MustCompile(`^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})(\d{3})([+-])(\d{2})(\d{2})`)

// fileHead holds the values of a file head that the stamp carries.
type fileHead struct {
	year, month, day         int
	hour, minute, second     int
	milli                    int
	offsetSign               byte
	offsetHour, offsetMinute int
}

// parseHead reads the head from the start of the content. ok is false if the content does not
// begin with a valid head. No error is returned, because a file without a head is stored as it is.
func parseHead(content []byte) (head fileHead, ok bool) {
	match := headPattern.FindSubmatch(content)
	if match == nil {
		return fileHead{}, false
	}
	number := func(index int) int {
		value, _ := strconv.Atoi(string(match[index])) // the pattern allows digits only
		return value
	}
	head = fileHead{
		hour: number(1), minute: number(2), second: number(3), milli: number(4),
		offsetSign: match[5][0], offsetHour: number(6), offsetMinute: number(7),
		year: number(8), month: number(9), day: number(10),
	}
	if !head.valid() {
		return fileHead{}, false
	}
	return head, true
}

// valid checks the ranges that a regular expression cannot.
func (h fileHead) valid() bool {
	if h.hour > 23 || h.minute > 59 || h.second > 59 {
		return false
	}
	date := time.Date(h.year, time.Month(h.month), h.day, 0, 0, 0, 0, time.UTC)
	if date.Year() != h.year || int(date.Month()) != h.month || date.Day() != h.day {
		return false
	}
	return h.offsetMinute <= 59 && h.offsetHour*60+h.offsetMinute <= maxOffsetMinutes
}

// instant is the UTC time of the head: the local time minus the offset.
func (h fileHead) instant() time.Time {
	local := time.Date(h.year, time.Month(h.month), h.day, h.hour, h.minute, h.second,
		h.milli*int(time.Millisecond), time.UTC)
	offset := time.Duration(h.offsetHour*60+h.offsetMinute) * time.Minute
	if h.offsetSign == '-' {
		offset = -offset
	}
	return local.Add(-offset)
}

// stamp formats the head as the stamp of the buffer contract, section 2.1, always stampLength bytes.
func (h fileHead) stamp() string {
	return fmt.Sprintf("%s%04d%02d%02dT%02d%02d%02d%03d%c%02d%02d", stampMarker, h.year, h.month, h.day,
		h.hour, h.minute, h.second, h.milli, h.offsetSign, h.offsetHour, h.offsetMinute)
}

// stampedName puts the stamp of the head before the last extension of name, where the hash suffix
// of a name collision goes too. It returns name unchanged and false if the content has no valid
// head, or if the stamped name would not fit.
func stampedName(name string, content []byte) (string, bool) {
	// Only the name is stamped, but the file may still need "~" and 64 hex digits for a collision
	// and must stay within the 255 bytes of a name, so maxNameBytes counts the stamp too.
	if len(name)+stampLength > maxNameBytes {
		return name, false
	}
	head, ok := parseHead(content)
	if !ok {
		return name, false
	}
	extension := filepath.Ext(name)
	return name[:len(name)-len(extension)] + head.stamp() + extension, true
}

// StampTime reads the stamp that Put puts into the name of a file whose content starts with a valid
// head (section 2.1 of the buffer contract).
//
// name is a stored file name. The first marker followed by a complete, valid stamp counts.
//
// It returns the UTC instant of the stamp, and false if the name carries no valid stamp.
func StampTime(name string) (time.Time, bool) {
	rest := name
	for {
		_, after, found := strings.Cut(rest, stampMarker)
		if !found {
			return time.Time{}, false
		}
		if head, ok := headOfStamp(after); ok {
			return head.instant(), true
		}
		rest = after
	}
}

// headOfStamp parses the text after a stamp marker.
func headOfStamp(text string) (fileHead, bool) {
	match := stampPattern.FindStringSubmatch(text)
	if match == nil {
		return fileHead{}, false
	}
	number := func(index int) int {
		value, _ := strconv.Atoi(match[index]) // the pattern allows digits only
		return value
	}
	head := fileHead{
		year: number(1), month: number(2), day: number(3),
		hour: number(4), minute: number(5), second: number(6), milli: number(7),
		offsetSign: match[8][0], offsetHour: number(9), offsetMinute: number(10),
	}
	return head, head.valid()
}
