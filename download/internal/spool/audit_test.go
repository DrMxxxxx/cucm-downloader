package spool_test

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

// This file checks section 2.3 of docs/design/buffer-contract.md (contract 5, the audit stamp ~a)
// through Put. The expected names are worked out by hand from the contract: the stamp is
// ~a<YYYYMMDD>T<HHMMSSmmm> of the first header, and every later header with a later date adds
// _<offset in lower-case hex>-<calendar days from the first date>. All content is synthetic ASCII.
// Every header and record line below is 32 bytes including its LF, so line n starts at byte 32*n.

// auditHdr returns a header line of 32 bytes with LF.
func auditHdr(clock, date string) string { return clock + " HDR|" + date + " hdr\n" }

// auditRec returns a record line of 32 bytes with LF.
func auditRec(clock string, n int) string { return fmt.Sprintf("%s REC|record %07d\n", clock, n) }

// auditA2 is the content of example A2: a header at byte 0 and a day change at byte 0x40.
var auditA2 = auditHdr("22:10:05.250", "11/20/2026") + auditRec("23:59:59.900", 1) +
	auditHdr("00:00:00.000", "11/21/2026") + auditRec("00:00:00.100", 2)

// putAudit stores content as the plain file name and returns the stored name without the folder.
func putAudit(t *testing.T, s *spool.Spool, name, content string) string {
	t.Helper()
	stored := mustPut(t, s, name, content)
	if !strings.HasPrefix(stored.RelPath, dayDir+"/") {
		t.Fatalf("RelPath = %s, want it below %s", stored.RelPath, dayDir)
	}
	return strings.TrimPrefix(stored.RelPath, dayDir+"/")
}

func TestPut_AuditExamplesA1ToA6_GetTheContractName(t *testing.T) {
	// Catches: a wrong stamp shape (date, time, T separator), the offset in decimal or upper case
	// or with leading zeros, days counted from the previous header instead of the first, a month
	// end miscounted, a same-day header adding an entry, a non-existent date accepted (A5), and the
	// 190-byte limit off by one in either direction (A4a, A4b).
	a3 := auditHdr("23:00:00.000", "11/20/2026") + auditRec("23:59:59.000", 1) +
		auditHdr("00:00:00.000", "11/21/2026") + auditRec("00:00:01.000", 2) + auditRec("23:59:59.000", 3) +
		auditHdr("00:00:00.000", "11/22/2026") + auditRec("00:00:01.000", 4) +
		auditHdr("09:15:00.000", "12/01/2026") + auditRec("09:15:01.000", 5)
	a5 := auditHdr("18:47:27.000", "11/20/2026") + auditRec("18:47:28.000", 1) + auditHdr("00:00:00.000", "11/31/2026")
	a6 := auditHdr("08:00:00.000", "11/20/2026") + auditRec("08:00:01.000", 1) +
		auditHdr("13:30:00.000", "11/20/2026") + auditRec("13:30:01.000", 2) +
		auditHdr("00:00:00.000", "11/21/2026") + auditRec("00:00:01.000", 3) +
		auditHdr("06:00:00.000", "11/21/2026") + auditRec("06:00:01.000", 4)
	cases := []struct {
		id, name, content, want string
	}{
		{"A1", "Audit00000033.log",
			auditHdr("18:47:27.000", "11/20/2026") + auditRec("18:47:28.000", 1) + auditRec("18:47:29.000", 2),
			"Audit00000033~a20261120T184727000.log"},
		{"A2", "Audit00000034.log", auditA2, "Audit00000034~a20261120T221005250_40-1.log"},
		{"A3", "Audit00000035.log", a3, "Audit00000035~a20261120T230000000_40-1_a0-2_e0-11.log"},
		{"A4a", "Audit" + strings.Repeat("a", 156) + ".log", auditA2,
			"Audit" + strings.Repeat("a", 156) + "~a20261120T221005250_40-1.log"},
		{"A4b", "Audit" + strings.Repeat("a", 157) + ".log", auditA2, "Audit" + strings.Repeat("a", 157) + ".log"},
		{"A5", "Audit00000037.log", a5, "Audit00000037.log"},
		{"A6", "Audit00000036.log", a6, "Audit00000036~a20261120T080000000_80-1.log"},
	}
	for _, c := range cases {
		t.Run(c.id, func(t *testing.T) {
			s, root := newSpool(t)
			got := putAudit(t, s, c.name, c.content)
			if got != c.want {
				t.Fatalf("stored name = %s (%d bytes), want %s (%d bytes)", got, len(got), c.want, len(c.want))
			}
			if body := readFile(t, root, dayDir+"/"+got); body != c.content {
				t.Fatal("the stamp changed the stored bytes")
			}
		})
	}
}

func TestPut_AuditA4a_NameIsExactly190Bytes(t *testing.T) {
	// Catches: the limit tested with <= 189 or < 190 (a name of exactly 190 bytes must be stamped).
	s, _ := newSpool(t)
	got := putAudit(t, s, "Audit"+strings.Repeat("a", 156)+".log", auditA2)
	if len(got) != 190 {
		t.Fatalf("stored name is %d bytes, want 190", len(got))
	}
}

func TestPut_AuditA7_CollisionSuffixFollowsTheMapWithTheTestedSha8(t *testing.T) {
	// A7: A2 with its last line changed, stored after A2 under the same name. The first 8 hex
	// digits of its SHA-256 are 623b9c6b (checked outside the code with sha256sum).
	// Catches: the suffix before the map, the suffix replacing the stamp, the first version
	// renamed or overwritten, and a hash over other bytes.
	s, root := newSpool(t)
	first := putAudit(t, s, "Audit00000034.log", auditA2)
	a7 := auditHdr("22:10:05.250", "11/20/2026") + auditRec("23:59:59.900", 1) +
		auditHdr("00:00:00.000", "11/21/2026") + auditRec("00:00:00.100", 9)
	second := putAudit(t, s, "Audit00000034.log", a7)
	if first != "Audit00000034~a20261120T221005250_40-1.log" {
		t.Fatalf("first = %s", first)
	}
	if want := "Audit00000034~a20261120T221005250_40-1~623b9c6b.log"; second != want {
		t.Fatalf("second = %s, want %s", second, want)
	}
	if got := readFile(t, root, dayDir+"/"+first); got != auditA2 {
		t.Fatal("the first version changed")
	}
	if got := readFile(t, root, dayDir+"/"+second); got != a7 {
		t.Fatal("the second version holds other bytes")
	}
}

func TestPut_AuditIdenticalContentTwice_IsReusedUnderTheSameName(t *testing.T) {
	// Catches: a stamp that depends on state of an earlier Put (the name would differ or a
	// collision suffix would appear), and a second file for the same content.
	s, root := newSpool(t)
	first := mustPut(t, s, "Audit00000034.log", auditA2)
	second := mustPut(t, s, "Audit00000034.log", auditA2)
	if second.RelPath != first.RelPath || !second.Reused || first.Reused {
		t.Fatalf("first = %+v, second = %+v, want the same path and only the second Reused", first, second)
	}
	want := []string{dayDir + "/Audit00000034~a20261120T221005250_40-1.log"}
	if got := entries(t, root, "logs/c1/n1/CiscoCallManager/2026-11-06"); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("files = %v, want %v", got, want)
	}
}

func TestPut_AuditGzip_OffsetsCountDecodedBytes(t *testing.T) {
	// A2 as .gz: the day change is at byte 0x40 of the decoded content, whatever the packed size.
	// Catches: offsets counted in gzip bytes, the .gz left in the name, and gzip bytes stored.
	s, root := newSpool(t)
	packed := pack(t, auditA2)
	stored, err := s.Put(ref("Audit00000034.log.gz"), bytes.NewReader(packed), gzipped(int64(len(packed))))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if want := dayDir + "/Audit00000034~a20261120T221005250_40-1.log"; stored.RelPath != want {
		t.Fatalf("RelPath = %s, want %s", stored.RelPath, want)
	}
	if got := readFile(t, root, stored.RelPath); got != auditA2 {
		t.Fatal("the stored bytes are not the decoded content")
	}
}

func TestPut_AuditOneByteReader_GivesTheSameNameAsOneBigWrite(t *testing.T) {
	// A header, its date and the map offsets cross every write boundary.
	// Catches: a scanner that needs a whole header in one Write, and a position that counts writes.
	content := auditHdr("23:00:00.000", "11/20/2026") + auditRec("23:59:59.000", 1) +
		auditHdr("00:00:00.000", "11/21/2026") + auditRec("00:00:01.000", 2) +
		auditHdr("00:00:00.000", "11/23/2026") + auditRec("00:00:01.000", 3)
	s, _ := newSpool(t)
	stored, err := s.Put(ref("Audit00000035.log"), iotest.OneByteReader(strings.NewReader(content)), plain(int64(len(content))))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if want := dayDir + "/Audit00000035~a20261120T230000000_40-1_80-3.log"; stored.RelPath != want {
		t.Fatalf("RelPath = %s, want %s", stored.RelPath, want)
	}
}

func TestPut_AuditNoStampCases_KeepThePlainName(t *testing.T) {
	// Every case is a reason of section 2.3 for no stamp at all. The stored bytes stay as they are.
	good := auditHdr("18:47:27.000", "11/20/2026") + auditRec("18:47:28.000", 1)
	var manyDays strings.Builder
	manyDays.WriteString(auditHdr("00:00:00.000", "01/01/2026"))
	for day := 1; day <= 1000; day++ {
		date := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, day)
		manyDays.WriteString(auditHdr("00:00:00.000", date.Format("01/02/2006")))
	}
	cases := []struct {
		name, base, content string
	}{
		// Catches: a stamp for a file with a byte order mark before the first header.
		{"bom_before_the_first_header", "Audit.log", "\xEF\xBB\xBF" + good},
		// Catches: a first line that is a record, accepted because a header follows.
		{"record_as_first_line", "Audit.log", auditRec("18:47:28.000", 1) + auditHdr("18:47:27.000", "11/20/2026")},
		// Catches: hour 24 accepted.
		{"first_clock_24_00_00", "Audit.log", auditHdr("24:00:00.000", "11/20/2026") + auditRec("18:47:28.000", 1)},
		// Catches: minute 60 or second 60 accepted.
		{"first_clock_minute_60", "Audit.log", auditHdr("10:60:00.000", "11/20/2026")},
		{"first_clock_second_60", "Audit.log", auditHdr("10:00:60.000", "11/20/2026")},
		// Catches: a date check that ignores leap years (2026 is not one), and 2100 which is not one.
		{"february_29_in_2026", "Audit.log", auditHdr("18:47:27.000", "02/29/2026")},
		{"february_29_in_2100", "Audit.log", auditHdr("18:47:27.000", "02/29/2100")},
		{"month_13", "Audit.log", auditHdr("18:47:27.000", "13/01/2026")},
		{"day_zero", "Audit.log", auditHdr("18:47:27.000", "11/00/2026")},
		// Catches: a later header cut off by LF treated as a record line.
		{"later_header_date_cut_by_LF", "Audit.log", good + "00:00:00.000 HDR|11/2\n" + auditRec("00:00:01.000", 2)},
		// Catches: a later header cut off by the end of the file ignored.
		{"later_header_date_cut_by_EOF", "Audit.log", good + "00:00:00.000 HDR|11/2"},
		{"later_header_cut_right_after_the_bar", "Audit.log", good + "00:00:00.000 HDR|"},
		// Catches: a later header with a non-digit in the date skipped as a record.
		{"later_header_with_letters_in_the_date", "Audit.log", good + "00:00:00.000 HDR|ab/cd/efgh hdr\n"},
		// Catches: P2, a later header whose clock is not real accepted because its date is.
		{"later_header_clock_25", "Audit.log", good + auditHdr("25:00:00.000", "11/21/2026")},
		// Catches: a later non-existent date accepted.
		{"later_header_november_31", "Audit.log", good + auditHdr("00:00:00.000", "11/31/2026")},
		// Catches: a date that goes back accepted, ignored or sorted.
		{"date_goes_back_by_one_day", "Audit.log",
			auditHdr("18:47:27.000", "11/21/2026") + auditHdr("00:00:00.000", "11/20/2026")},
		{"date_goes_back_after_a_day_change", "Audit.log",
			auditHdr("18:47:27.000", "11/20/2026") + auditHdr("00:00:00.000", "11/22/2026") +
				auditHdr("00:00:00.000", "11/21/2026")},
		// Catches: the guard against a base name that already holds the marker.
		{"base_name_contains_the_marker", "Audit~a1.log", good},
		{"base_name_ends_in_the_marker", "Audit~a", good},
		// Catches: the budget for the map ignored, so the name would exceed 190 bytes.
		{"thousand_day_changes_exceed_the_name_limit", "Audit.log", manyDays.String()},
		// Catches: the stamp alone one byte over the limit (base of 171 bytes, 171 + 20 = 191).
		{"stamp_alone_191_bytes", "Audit" + strings.Repeat("a", 162) + ".log", good},
		// Catches: an empty file or a first line cut before its date accepted.
		{"empty_file", "Audit.log", ""},
		{"first_line_cut_inside_the_date", "Audit.log", "18:47:27.000 HDR|11/2"},
		{"first_line_only_the_prefix", "Audit.log", "18:47:27.000 HDR|"},
		// Catches: a space missing or doubled before HDR accepted (P4).
		{"two_spaces_before_HDR", "Audit.log", "18:47:27.000  HDR|11/20/2026 hdr\n"},
		{"no_space_before_HDR", "Audit.log", "18:47:27.000HDR|11/20/2026 hdr\n"},
		{"lower_case_hdr", "Audit.log", "18:47:27.000 hdr|11/20/2026 hdr\n"},
	}
	for _, c := range cases {
		if len(c.base) > 190 {
			t.Fatalf("test bug: %s", c.name)
		}
		t.Run(c.name, func(t *testing.T) {
			s, root := newSpool(t)
			got := putAudit(t, s, c.base, c.content)
			if got != c.base {
				t.Fatalf("stored name = %s, want the plain name %s", got, c.base)
			}
			if body := readFile(t, root, dayDir+"/"+got); body != c.content {
				t.Fatal("the stored bytes changed")
			}
		})
	}
}

func TestPut_AuditValidEdgeCases_AreStamped(t *testing.T) {
	cases := []struct {
		name, base, content, want string
	}{
		// Catches: a leap day (2028 is one) refused.
		{"february_29_in_2028", "Audit.log", auditHdr("18:47:27.000", "02/29/2028"), "Audit~a20280229T184727000.log"},
		// Catches: year 2000 (divisible by 400) treated as no leap year.
		{"february_29_in_2000", "Audit.log", auditHdr("01:02:03.004", "02/29/2000"), "Audit~a20000229T010203004.log"},
		// 2026-12-31 to 2027-01-01 is one day. Catches: days computed from month and day only (-364).
		{"year_end_gives_one_day", "Audit.log",
			auditHdr("23:00:00.000", "12/31/2026") + auditHdr("00:00:00.000", "01/01/2027"), "Audit~a20261231T230000000_20-1.log"},
		// 2028-02-28 to 2028-03-01 is 2 days in a leap year (3 days would be a non-leap miscount of Feb).
		{"leap_february_gives_two_days", "Audit.log",
			auditHdr("23:00:00.000", "02/28/2028") + auditHdr("00:00:00.000", "03/01/2028"), "Audit~a20280228T230000000_20-2.log"},
		// Catches: a file that only holds the header line and no LF refused, or the whole line required.
		{"only_the_header_line_without_LF", "Audit.log", "18:47:27.000 HDR|11/20/2026 hdr", "Audit~a20261120T184727000.log"},
		{"header_ends_right_after_the_date", "Audit.log", "18:47:27.000 HDR|11/20/2026", "Audit~a20261120T184727000.log"},
		{"header_line_with_LF_only", "Audit.log", "18:47:27.000 HDR|11/20/2026\n", "Audit~a20261120T184727000.log"},
		// The producer checks nothing after the date. Catches: a check of the rest of the line.
		{"rest_of_the_line_is_not_checked", "Audit.log", "18:47:27.000 HDR|11/20/2026\x00\xff garbage\n", "Audit~a20261120T184727000.log"},
		// CRLF lines are 33 bytes, the offsets count the CR: the second header starts at 66 = 0x42.
		{"crlf_lines_offsets_count_the_CR", "Audit.log",
			"18:47:27.000 HDR|11/20/2026 hdr\r\n18:47:28.000 REC|record 0000001\r\n00:00:00.000 HDR|11/21/2026 hdr\r\n",
			"Audit~a20261120T184727000_42-1.log"},
		// A "header" in the middle of a line does not start a line and is ignored, even if its
		// date would go back or would be later. Catches: a search for the header anywhere in a line.
		{"header_inside_a_line_is_ignored", "Audit.log",
			auditHdr("18:47:27.000", "11/20/2026") + "18:47:28.000 REC|x 00:00:00.000 HDR|01/01/2000 y\n" +
				"18:47:29.000 REC|x 00:00:00.000 HDR|01/01/2030 y\n",
			"Audit~a20261120T184727000.log"},
		// The extension is the last one only.
		{"name_without_extension", "Audit00000033", auditHdr("18:47:27.000", "11/20/2026"), "Audit00000033~a20261120T184727000"},
		// Catches: the stamp put before the first dot instead of the last.
		{"name_with_two_extensions", "Audit.tar.log", auditHdr("18:47:27.000", "11/20/2026"), "Audit.tar~a20261120T184727000.log"},
		// The stamp alone may reach exactly 190 bytes. Catches: budget < 1 instead of < 0.
		{"stamp_alone_exactly_190_bytes", "Audit" + strings.Repeat("a", 161) + ".log", auditHdr("18:47:27.000", "11/20/2026"),
			"Audit" + strings.Repeat("a", 161) + "~a20261120T184727000.log"},
		// Same-day header after a day change adds nothing and a later day adds against the first date.
		{"same_day_after_a_change_adds_nothing", "Audit.log",
			auditHdr("23:00:00.000", "11/20/2026") + auditHdr("00:00:00.000", "11/21/2026") +
				auditHdr("12:00:00.000", "11/21/2026") + auditHdr("00:00:00.000", "11/22/2026"),
			"Audit~a20261120T230000000_20-1_60-2.log"},
	}
	for _, c := range cases {
		if c.name == "stamp_alone_exactly_190_bytes" && len(c.want) != 190 {
			t.Fatalf("test bug: want is %d bytes", len(c.want))
		}
		t.Run(c.name, func(t *testing.T) {
			s, root := newSpool(t)
			got := putAudit(t, s, c.base, c.content)
			if got != c.want {
				t.Fatalf("stored name = %s, want %s", got, c.want)
			}
			if body := readFile(t, root, dayDir+"/"+got); body != c.content {
				t.Fatal("the stored bytes changed")
			}
		})
	}
}

func TestPut_AuditOffsetNear0x1f3a2c_IsLowerCaseHexWithoutLeadingZeros(t *testing.T) {
	// The second header starts at byte 0x1f3a2c = 2046508: 32 bytes of header, a record line of
	// 17 + n + 1 bytes with n = 2046458, then the header.
	// Catches: upper-case hex, zero padding, decimal offsets, an offset counted at the end of the
	// header line instead of its start, and an offset that wraps at 16 or 20 bits.
	const n = 2046508 - 32 - 17 - 1
	content := auditHdr("23:00:00.000", "11/20/2026") + "00:00:01.000 REC|" + strings.Repeat("x", n) + "\n" +
		auditHdr("00:00:00.000", "11/21/2026")
	if idx := strings.LastIndex(content, "00:00:00.000 HDR"); idx != 0x1f3a2c {
		t.Fatalf("test bug: the second header is at %d", idx)
	}
	s, _ := newSpool(t)
	options := plain(int64(len(content)))
	options.MaxContentBytes = 4 << 20 // the content is 2 MB, above the default limit of the tests
	stored, err := s.Put(ref("Audit.log"), strings.NewReader(content), options)
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if want := dayDir + "/Audit~a20261120T230000000_1f3a2c-1.log"; stored.RelPath != want {
		t.Fatalf("RelPath = %s, want %s", stored.RelPath, want)
	}
}

func TestPut_AuditSpanOver292Years_CountsExactDays(t *testing.T) {
	// 2000-01-01 to 2400-01-01 is one 400-year Gregorian cycle: 146097 days. The span is longer than
	// the 292 years that a time.Duration holds. Catches: days taken from a Duration (overflow or
	// saturation), a year length of 365.25, and a missing century rule.
	content := auditHdr("00:00:00.000", "01/01/2000") + auditHdr("00:00:00.000", "01/01/2400")
	s, _ := newSpool(t)
	got := putAudit(t, s, "Audit.log", content)
	if want := "Audit~a20000101T000000000_20-146097.log"; got != want {
		t.Fatalf("stored name = %s, want %s", got, want)
	}
}

func TestPut_AuditForgedHeaderInAuditText_LaterDateAddsAnEntryEarlierDateGivesNoStamp(t *testing.T) {
	// A record that holds a line break followed by text in header form is taken as a header.
	// The result is deterministic.
	// Catches: a scanner that tells a forged header from a real one by other means than the form,
	// and an earlier forged date accepted.
	body := auditHdr("18:47:27.000", "11/20/2026") + auditRec("18:47:28.000", 1)
	later := body + "00:00:00.000 HDR|11/25/2026 forged\n" + auditRec("00:00:01.000", 2)
	earlier := body + "00:00:00.000 HDR|11/19/2026 forged\n" + auditRec("00:00:01.000", 2)
	s, _ := newSpool(t)
	if got, want := putAudit(t, s, "AuditLater.log", later), "AuditLater~a20261120T184727000_40-5.log"; got != want {
		t.Fatalf("later forged date: stored name = %s, want %s", got, want)
	}
	if got, want := putAudit(t, s, "AuditEarlier.log", earlier), "AuditEarlier.log"; got != want {
		t.Fatalf("earlier forged date: stored name = %s, want %s", got, want)
	}
}

func TestPut_FileWithFileHead_NeverGetsTheAuditStamp(t *testing.T) {
	// A file with a ~h stamp has no ~a, even if a later line has the form of an audit header.
	// Catches: both stamps in one name.
	content := head("08:50:30.400", "+00:00", "2019/03/14") + auditHdr("00:00:00.000", "11/21/2026") +
		auditHdr("00:00:00.000", "11/22/2026")
	s, _ := newSpool(t)
	got := putAudit(t, s, "SDL001_100_000359.txt", content)
	if want := "SDL001_100_000359~h20190314T085030400+0000.txt"; got != want {
		t.Fatalf("stored name = %s, want %s", got, want)
	}
}
