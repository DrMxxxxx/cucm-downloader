package spool_test

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

// headTail is what follows the date in a real file head. The parser must ignore it.
const headTail = " AppName: CCM, AppId: 100, AppNodeId: 3, AppVersion: 15.0.1.10000(1)\n"

// head returns the first line of an SDL file in the shape of the task:
// <seq> |HH:MM:SS.mmm |FileHead |UTC:<offset>,Date: <date>, ...
func head(clock, offset, date string) string {
	return "10000001.000 |" + clock + " |FileHead |UTC:" + offset + ",Date: " + date + "," + headTail
}

// fileBody is a record after the head, so that the content is longer than the head line.
const fileBody = "60647654.000 |08:50:35.000 |AppInfo  |first record\n"

func sumOf(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// putBoth stores content once as plain text and once as gzip in two fresh spools and returns both
// results with the stored bytes. The plain name is plainName, the listed gzip name is plainName + ".gz",
// and contract 3 stores both under plainName, with the same decoded bytes.
func putBoth(t *testing.T, plainName, content string) (plainStored spool.Stored, gzipStored spool.Stored) {
	t.Helper()
	s, root := newSpool(t)
	var err error
	plainStored, err = s.Put(ref(plainName), strings.NewReader(content), plain(int64(len(content))))
	if err != nil {
		t.Fatalf("Put plain: %v", err)
	}
	if got := readFile(t, root, plainStored.RelPath); got != content {
		t.Fatalf("plain: stored bytes differ from the source")
	}
	if plainStored.SHA256 != sumOf([]byte(content)) || plainStored.Size != int64(len(content)) {
		t.Fatalf("plain: SHA256 %s size %d are not those of the source", plainStored.SHA256, plainStored.Size)
	}
	s2, root2 := newSpool(t)
	packed := pack(t, content)
	gzipStored, err = s2.Put(ref(plainName+".gz"), bytes.NewReader(packed), gzipped(int64(len(packed))))
	if err != nil {
		t.Fatalf("Put gzip: %v", err)
	}
	// Contract 3: the stored bytes are the decoded content, the source size is the packed size.
	if got := readFile(t, root2, gzipStored.RelPath); got != content {
		t.Fatalf("gzip: stored bytes differ from the decoded content")
	}
	if gzipStored.SHA256 != sumOf([]byte(content)) || gzipStored.Size != int64(len(content)) || gzipStored.SourceSize != int64(len(packed)) {
		t.Fatalf("gzip: SHA256 %s size %d source size %d, want those of the decoded content and %d",
			gzipStored.SHA256, gzipStored.Size, gzipStored.SourceSize, len(packed))
	}
	return plainStored, gzipStored
}

func TestPut_ValidHead_StampsTheNameBeforeTheLastExtension(t *testing.T) {
	// Catches: a stamp that is missing, in the wrong place (after the extension, or before the stem),
	// a wrong digit order, a lost sign, "Stamped" false, and stored bytes or checksum that change.
	// Expected names are worked out from the stamp format ~h<YYYYMMDD>T<HHMMSSmmm><sign><HHMM>.
	cases := []struct {
		name, clock, offset, date, stamp string
	}{
		{"task_example", "08:50:30.400", "+00:00", "2019/03/14", "~h20190314T085030400+0000"},
		{"positive_offset", "00:30:05.007", "+05:30", "2026/01/02", "~h20260102T003005007+0530"},
		{"negative_offset", "23:59:59.999", "-09:45", "2026/12/31", "~h20261231T235959999-0945"},
		{"max_positive_offset", "12:00:00.000", "+14:00", "2026/07/01", "~h20260701T120000000+1400"},
		{"max_negative_offset", "12:00:00.000", "-14:00", "2026/07/01", "~h20260701T120000000-1400"},
		{"leap_day_2024", "10:11:12.013", "+01:00", "2024/02/29", "~h20240229T101112013+0100"},
		{"leap_day_2000", "10:11:12.013", "+01:00", "2000/02/29", "~h20000229T101112013+0100"},
		{"summer_offset", "08:00:00.000", "+02:00", "2026/06/11", "~h20260611T080000000+0200"},
		{"winter_offset", "08:00:00.000", "+01:00", "2026/12/11", "~h20261211T080000000+0100"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			content := head(c.clock, c.offset, c.date) + fileBody
			plainStored, gzipStored := putBoth(t, "SDL001_100_000359.txt", content)
			if want := dayDir + "/SDL001_100_000359" + c.stamp + ".txt"; plainStored.RelPath != want || !plainStored.Stamped {
				t.Fatalf("plain = %+v, want path %s and Stamped true", plainStored, want)
			}
			if want := dayDir + "/SDL001_100_000359" + c.stamp + ".txt"; gzipStored.RelPath != want || !gzipStored.Stamped {
				t.Fatalf("gzip = %+v, want path %s and Stamped true", gzipStored, want)
			}
		})
	}
}

func TestPut_HeadPaddingVariants_AreStamped(t *testing.T) {
	// Catches: a parser that demands one space before each bar or after "Date:", although CUCM pads
	// its columns. The stamp is the same for every variant.
	const stamp = "~h20190314T085030400+0000"
	variants := map[string]string{
		"one_space":         "10000001.000 |08:50:30.400 |FileHead |UTC:+00:00,Date: 2019/03/14," + headTail,
		"no_space":          "10000001.000|08:50:30.400|FileHead|UTC:+00:00,Date:2019/03/14," + headTail,
		"wide_padding":      "10000001.000    |08:50:30.400   |FileHead    |UTC:+00:00,Date: 2019/03/14," + headTail,
		"padded_date_gap":   "10000001.000 |08:50:30.400 |FileHead |UTC:+00:00,Date:   2019/03/14," + headTail,
		"space_after_comma": "10000001.000 |08:50:30.400 |FileHead |UTC:+00:00,  Date: 2019/03/14," + headTail,
	}
	for name, line := range variants {
		t.Run(name, func(t *testing.T) {
			plainStored, gzipStored := putBoth(t, "SDL001_100_000359.txt", line+fileBody)
			if want := dayDir + "/SDL001_100_000359" + stamp + ".txt"; plainStored.RelPath != want || !plainStored.Stamped {
				t.Fatalf("plain = %+v, want path %s", plainStored, want)
			}
			if want := dayDir + "/SDL001_100_000359" + stamp + ".txt"; gzipStored.RelPath != want || !gzipStored.Stamped {
				t.Fatalf("gzip = %+v, want path %s", gzipStored, want)
			}
		})
	}
}

func TestPut_InvalidOrMissingHead_KeepsThePlainNameAndIsNotAnError(t *testing.T) {
	// Catches: an error or a wrong stamp for a file without a usable head, a date check that
	// accepts month 13, 02/29 in a non-leap year, hour 25, minute or second 60, offsets beyond 14:00,
	// a head that is not at the start of the content, and a FileHead record on the second line.
	valid := head("08:50:30.400", "+00:00", "2019/03/14")
	cases := []struct{ name, content string }{
		{"month_13", head("08:50:30.400", "+00:00", "2019/13/14") + fileBody},
		{"month_00", head("08:50:30.400", "+00:00", "2019/00/14") + fileBody},
		{"day_00", head("08:50:30.400", "+00:00", "2019/03/00") + fileBody},
		{"day_31_in_april", head("08:50:30.400", "+00:00", "2019/04/31") + fileBody},
		{"feb_29_non_leap_year", head("08:50:30.400", "+00:00", "2019/02/29") + fileBody},
		{"feb_29_century_non_leap", head("08:50:30.400", "+00:00", "2100/02/29") + fileBody},
		{"hour_25", head("25:50:30.400", "+00:00", "2019/03/14") + fileBody},
		{"hour_24", head("24:00:00.000", "+00:00", "2019/03/14") + fileBody},
		{"minute_60", head("08:60:30.400", "+00:00", "2019/03/14") + fileBody},
		{"second_60", head("08:50:60.400", "+00:00", "2019/03/14") + fileBody},
		{"offset_plus_14_01", head("08:50:30.400", "+14:01", "2019/03/14") + fileBody},
		{"offset_minus_14_01", head("08:50:30.400", "-14:01", "2019/03/14") + fileBody},
		{"offset_plus_15_00", head("08:50:30.400", "+15:00", "2019/03/14") + fileBody},
		{"offset_minutes_60", head("08:50:30.400", "+01:60", "2019/03/14") + fileBody},
		{"offset_minutes_60_negative", head("08:50:30.400", "-00:60", "2019/03/14") + fileBody},
		{"no_date", "10000001.000 |08:50:30.400 |FileHead |UTC:+00:00, AppName: CCM, AppId: 100\n" + fileBody},
		{"no_offset", "10000001.000 |08:50:30.400 |FileHead |Date: 2019/03/14, AppName: CCM\n" + fileBody},
		{"date_with_dashes", head("08:50:30.400", "+00:00", "2019-03-14") + fileBody},
		{"offset_without_sign", head("08:50:30.400", "00:00", "2019/03/14") + fileBody},
		{"other_record_type", strings.Replace(valid, "FileHead", "AppInfo ", 1) + fileBody},
		{"head_after_blank_line", "\n" + valid + fileBody},
		{"head_after_space", " " + valid + fileBody},
		{"head_after_other_record", fileBody + valid},
		{"filehead_on_line_2", "60647652.000 |08:50:29.000 |AppInfo  |something\n" + valid + fileBody},
		{"cut_inside_time", "10000001.000 |08:50:3"},
		{"cut_before_the_comma_after_date", "10000001.000 |08:50:30.400 |FileHead |UTC:+00:00,Date: 2019/03/14"},
		{"shorter_than_a_head", "x\n"},
		{"empty", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			plainStored, gzipStored := putBoth(t, "SDL001_100_000359.txt", c.content)
			if want := dayDir + "/SDL001_100_000359.txt"; plainStored.RelPath != want || plainStored.Stamped {
				t.Fatalf("plain = %+v, want plain path %s and Stamped false", plainStored, want)
			}
			if want := dayDir + "/SDL001_100_000359.txt"; gzipStored.RelPath != want || gzipStored.Stamped {
				t.Fatalf("gzip = %+v, want plain path %s and Stamped false", gzipStored, want)
			}
		})
	}
}

// paddedHead returns a valid head whose "Date: YYYY/MM/DD," ends exactly at byte total of the content.
func paddedHead(t *testing.T, total int) string {
	t.Helper()
	const prefix = "10000001.000"
	const rest = "|08:50:30.400 |FileHead |UTC:+00:00,Date: 2019/03/14,"
	pad := total - len(prefix) - len(rest)
	if pad < 0 {
		t.Fatalf("total %d is too small", total)
	}
	line := prefix + strings.Repeat(" ", pad) + rest
	if len(line) != total {
		t.Fatalf("test bug: line is %d bytes, want %d", len(line), total)
	}
	return line + headTail
}

func TestPut_HeadEndingAtByte256Or257_OnlyTheFirstIsStamped(t *testing.T) {
	// Catches: a capture limit that is off by one or missing (the first 256 decoded
	// bytes are captured): the head whose date ends at byte 256 is read, one byte later it is not.
	for _, c := range []struct {
		name    string
		total   int
		stamped bool
	}{{"ends_at_255", 255, true}, {"ends_at_256", 256, true}, {"ends_at_257", 257, false}} {
		t.Run(c.name, func(t *testing.T) {
			plainStored, gzipStored := putBoth(t, "SDL001_100_000359.txt", paddedHead(t, c.total)+fileBody)
			stamp := ""
			if c.stamped {
				stamp = "~h20190314T085030400+0000"
			}
			if want := dayDir + "/SDL001_100_000359" + stamp + ".txt"; plainStored.RelPath != want || plainStored.Stamped != c.stamped {
				t.Fatalf("plain = %+v, want path %s Stamped %v", plainStored, want, c.stamped)
			}
			if want := dayDir + "/SDL001_100_000359" + stamp + ".txt"; gzipStored.RelPath != want || gzipStored.Stamped != c.stamped {
				t.Fatalf("gzip = %+v, want path %s Stamped %v", gzipStored, want, c.stamped)
			}
		})
	}
}

func TestPut_PlainNameWithoutExtension_GetsTheStampAtTheEnd(t *testing.T) {
	// Catches: a panic or a lost stamp when the name has no extension.
	content := head("08:50:30.400", "+00:00", "2019/03/14") + fileBody
	s, _ := newSpool(t)
	stored := mustPut(t, s, "SDLfile", content)
	if want := dayDir + "/SDLfile~h20190314T085030400+0000"; stored.RelPath != want || !stored.Stamped {
		t.Fatalf("stored = %+v, want path %s", stored, want)
	}
}

func TestPut_HeadSplitAcrossWriteBoundaries_IsStillStamped(t *testing.T) {
	// Catches: a head capture that reads only the first write and so misses a head that arrives in
	// small pieces. The plain source returns one byte per read, and the gzip stream is flushed every
	// 7 bytes, so the decoder hands the head over in many writes.
	const stamp = "~h20190314T085030400+0000"
	content := head("08:50:30.400", "+00:00", "2019/03/14") + fileBody

	s, root := newSpool(t)
	stored, err := s.Put(ref("SDL001_100_000359.txt"), iotest.OneByteReader(strings.NewReader(content)), plain(int64(len(content))))
	if err != nil {
		t.Fatal(err)
	}
	if want := dayDir + "/SDL001_100_000359" + stamp + ".txt"; stored.RelPath != want || !stored.Stamped {
		t.Fatalf("plain = %+v, want path %s", stored, want)
	}
	if got := readFile(t, root, stored.RelPath); got != content {
		t.Fatal("plain stored bytes differ from the source")
	}

	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	for rest := []byte(content); len(rest) > 0; {
		n := min(7, len(rest))
		if _, err := writer.Write(rest[:n]); err != nil {
			t.Fatal(err)
		}
		if err := writer.Flush(); err != nil {
			t.Fatal(err)
		}
		rest = rest[n:]
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	packed := buffer.Bytes()
	s2, root2 := newSpool(t)
	stored, err = s2.Put(ref("SDL001_100_000359.txt.gz"), iotest.OneByteReader(bytes.NewReader(packed)), gzipped(int64(len(packed))))
	if err != nil {
		t.Fatal(err)
	}
	if want := dayDir + "/SDL001_100_000359" + stamp + ".txt"; stored.RelPath != want || !stored.Stamped {
		t.Fatalf("gzip = %+v, want path %s", stored, want)
	}
	if got := readFile(t, root2, stored.RelPath); got != content {
		t.Fatal("gzip stored bytes differ from the decoded content")
	}
	if stored.SHA256 != sumOf([]byte(content)) {
		t.Fatalf("SHA256 = %s", stored.SHA256)
	}
}

func TestPut_HeadInSecondGzipMember_IsNotStamped(t *testing.T) {
	// Catches: a capture that restarts with each gzip member instead of keeping the first bytes of
	// the content. The first member holds an ordinary record, the head line is in the second one,
	// so the head is not at the start of the content.
	packed := append(pack(t, fileBody), pack(t, head("08:50:30.400", "+00:00", "2019/03/14"))...)
	s, root := newSpool(t)
	stored, err := s.Put(ref("SDL001_100_000359.txt.gz"), bytes.NewReader(packed), gzipped(int64(len(packed))))
	if err != nil {
		t.Fatal(err)
	}
	if want := dayDir + "/SDL001_100_000359.txt"; stored.RelPath != want || stored.Stamped {
		t.Fatalf("stored = %+v, want plain path %s", stored, want)
	}
	wantContent := fileBody + head("08:50:30.400", "+00:00", "2019/03/14")
	if got := readFile(t, root, stored.RelPath); got != wantContent {
		t.Fatalf("stored content = %q, want both members in order", got)
	}
}

// longName returns a name of total bytes: SDL, a filler of a and the given suffix.
func longName(total int, suffix string) string {
	return "SDL" + strings.Repeat("a", total-len("SDL")-len(suffix)) + suffix
}

func TestPut_NameLength165Or166_OnlyTheFirstFitsTheStamp(t *testing.T) {
	// Catches: the name limit off by one, now counted on the base name. maxNameBytes is 190 and the
	// stamp is 25 bytes, so a base name of 165 bytes is stamped (190 bytes) and one of 166 keeps its
	// plain name, for a plain file and for a gzip file whose listed name is 3 bytes longer. A
	// length counted on the listed name would refuse the stamp for the gzip base name of 165.
	content := head("08:50:30.400", "+00:00", "2019/03/14") + fileBody
	packed := pack(t, content)
	const stamp = "~h20190314T085030400+0000"
	cases := []struct {
		name    string
		base    int
		stamped bool
	}{{"164_bytes", 164, true}, {"165_bytes", 165, true}, {"166_bytes", 166, false}}
	for _, c := range cases {
		base := longName(c.base, ".txt")
		if len(base) != c.base {
			t.Fatalf("test bug: base name is %d bytes", len(base))
		}
		want := dayDir + "/" + base
		if c.stamped {
			want = dayDir + "/" + strings.TrimSuffix(base, ".txt") + stamp + ".txt"
		}
		t.Run("gzip_"+c.name, func(t *testing.T) {
			s, root := newSpool(t)
			stored, err := s.Put(ref(base+".gz"), bytes.NewReader(packed), gzipped(int64(len(packed))))
			if err != nil {
				t.Fatalf("Put: %v", err)
			}
			if stored.RelPath != want || stored.Stamped != c.stamped {
				t.Fatalf("stored = %+v, want path %s Stamped %v", stored, want, c.stamped)
			}
			if got := readFile(t, root, stored.RelPath); got != content {
				t.Fatal("stored bytes differ from the decoded content")
			}
			if c.base == 165 && len(stored.RelPath)-len(dayDir)-1 != 190 {
				t.Fatalf("stored name is %d bytes, want 190", len(stored.RelPath)-len(dayDir)-1)
			}
		})
		t.Run("plain_"+c.name, func(t *testing.T) {
			s, _ := newSpool(t)
			stored, err := s.Put(ref(base), strings.NewReader(content), plain(int64(len(content))))
			if err != nil {
				t.Fatalf("Put: %v", err)
			}
			if stored.RelPath != want || stored.Stamped != c.stamped {
				t.Fatalf("stored = %+v, want path %s Stamped %v", stored, want, c.stamped)
			}
		})
	}
}

func TestPut_StampedNameTakenByOtherContent_AppendsTheHashAfterTheStamp(t *testing.T) {
	// Catches: a collision suffix before the stamp or before the stem, a stamp lost on a second
	// version, and Stamped false for a suffixed name. Two contents share one head, so they share
	// the stamped name. The suffix is the first 8 hex digits of the SHA-256 of the stored, decoded bytes.
	const stamp = "~h20190314T085030400+0000"
	line := head("08:50:30.400", "+00:00", "2019/03/14")
	firstContent := line + "60647654.000 |08:50:35.000 |AppInfo  |one\n"
	secondContent := line + "60647654.000 |08:50:35.000 |AppInfo  |two\n"
	first, second := pack(t, firstContent), pack(t, secondContent)
	s, root := newSpool(t)
	a, err := s.Put(ref("SDL001_100_000359.txt.gz"), bytes.NewReader(first), gzipped(int64(len(first))))
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Put(ref("SDL001_100_000359.txt.gz"), bytes.NewReader(second), gzipped(int64(len(second))))
	if err != nil {
		t.Fatal(err)
	}
	if want := dayDir + "/SDL001_100_000359" + stamp + ".txt"; a.RelPath != want || !a.Stamped || a.Reused {
		t.Fatalf("first = %+v, want path %s", a, want)
	}
	if want := dayDir + "/SDL001_100_000359" + stamp + "~" + sumOf([]byte(secondContent))[:8] + ".txt"; b.RelPath != want || !b.Stamped || b.Reused {
		t.Fatalf("second = %+v, want path %s", b, want)
	}
	if got := readFile(t, root, a.RelPath); got != firstContent {
		t.Fatal("the first version was changed")
	}
	if got := readFile(t, root, b.RelPath); got != secondContent {
		t.Fatal("the second version differs from its decoded content")
	}
}

func TestPut_SameStampedContentTwice_ReusesTheFileAndStaysStamped(t *testing.T) {
	// Catches: a second file for identical content (the stamp must not make the name differ), and
	// Stamped false or Reused false on the second Put, because a reused file still carries its stamp.
	content := head("08:50:30.400", "+00:00", "2019/03/14") + fileBody
	for _, encoding := range []string{"plain", "gzip"} {
		t.Run(encoding, func(t *testing.T) {
			s, root := newSpool(t)
			put := func() spool.Stored {
				if encoding == "plain" {
					return mustPut(t, s, "SDL001_100_000359.txt", content)
				}
				packed := pack(t, content)
				stored, err := s.Put(ref("SDL001_100_000359.txt.gz"), bytes.NewReader(packed), gzipped(int64(len(packed))))
				if err != nil {
					t.Fatal(err)
				}
				return stored
			}
			one, two := put(), put()
			want := dayDir + "/SDL001_100_000359~h20190314T085030400+0000.txt"
			if encoding == "gzip" {
				want = dayDir + "/SDL001_100_000359~h20190314T085030400+0000.txt"
			}
			if one.RelPath != want || one.Reused || !one.Stamped {
				t.Fatalf("first = %+v, want path %s, Reused false, Stamped true", one, want)
			}
			if two.RelPath != want || !two.Reused || !two.Stamped {
				t.Fatalf("second = %+v, want path %s, Reused true, Stamped true", two, want)
			}
			if got := entries(t, root, dayDir); len(got) != 1 || got[0] != want {
				t.Fatalf("files = %v, want only %s", got, want)
			}
		})
	}
}

func TestPut_StampedContentAboveTheLimit_IsRefusedAndLeavesNothing(t *testing.T) {
	// Catches: the stamping path making a file of too large content visible.
	content := head("08:50:30.400", "+00:00", "2019/03/14") + fileBody
	s, root := newSpool(t)
	opts := plain(int64(len(content)))
	opts.MaxContentBytes = int64(len(content)) - 1
	_, err := s.Put(ref("SDL001_100_000359.txt"), strings.NewReader(content), opts)
	if !errors.Is(err, spool.ErrTooLarge) {
		t.Fatalf("Put error = %v, want ErrTooLarge", err)
	}
	assertNothingVisible(t, root)
}
