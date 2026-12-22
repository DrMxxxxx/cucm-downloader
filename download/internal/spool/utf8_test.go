package spool_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

func TestPut_NameThatIsNotValidUTF8_IsRejectedWithErrInvalidName(t *testing.T) {
	// Catches: a name with a byte that is not UTF-8 (a Latin-1 u-umlaut, a cut multi-byte character, an
	// encoded surrogate, an overlong slash) being accepted. The Agent would turn the byte into U+FFFD, and
	// log.file.path would no longer name the file.
	cases := map[string]string{
		"latin1-u-umlaut":        "M\xfcller.txt",
		"lone-continuation-byte": "a\x80b.txt",
		"cut-two-byte-character": "a\xc3.txt",
		"cut-four-byte-emoji":    "a\xf0\x9f\x98.txt",
		"encoded-surrogate-half": "a\xed\xa0\x80b.txt",
		"overlong-slash":         "a\xc0\xafb.txt",
		"only-0xff":              "\xff",
	}
	for name, fileName := range cases {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			_, err := s.Put(ref(fileName), strings.NewReader("x"), plain(1))
			if !errors.Is(err, spool.ErrInvalidName) {
				t.Fatalf("plain: err = %v, want ErrInvalidName", err)
			}
			assertNothingVisible(t, root)
			packed := pack(t, "x")
			_, err = s.Put(ref(fileName+".gz"), strings.NewReader(string(packed)), gzipped(int64(len(packed))))
			if !errors.Is(err, spool.ErrInvalidName) {
				t.Fatalf("gzip: err = %v, want ErrInvalidName", err)
			}
			assertNothingVisible(t, root)
		})
	}
}

func TestPut_ValidNonASCIIName_IsStoredUnderTheSameName(t *testing.T) {
	// Catches: a name check that works on bytes or on ASCII only, so that a valid name in another script is
	// refused, and a stored name that differs from the one given.
	for _, name := range []string{"Müller.txt", "Żółć.txt", "محمد.txt", "山田.txt", "Иван.txt", "राम.txt", "😀.txt", "𠮷野家.txt", "a b.txt"} {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			stored := mustPut(t, s, name, "content")
			if want := dayDir + "/" + name; stored.RelPath != want || stored.Stamped {
				t.Fatalf("stored = %+v, want path %s and Stamped false", stored, want)
			}
			if got := readFile(t, root, stored.RelPath); got != "content" {
				t.Fatalf("stored bytes = %q, want %q", got, "content")
			}
		})
	}
}

func TestPut_NameLimitCountsBytesNotCharacters(t *testing.T) {
	// Catches: a limit counted in characters, which would let 190 two-byte characters (380 bytes) through
	// and break the 255-byte limit of the file system. 95 times U+00FC is 190 bytes, the largest name.
	s, _ := newSpool(t)
	atLimit := strings.Repeat("ü", 95)
	if _, err := s.Put(ref(atLimit), strings.NewReader("x"), plain(1)); err != nil {
		t.Fatalf("190 bytes: err = %v, want none", err)
	}
	s2, root2 := newSpool(t)
	_, err := s2.Put(ref(atLimit+"ü"), strings.NewReader("x"), plain(1))
	if !errors.Is(err, spool.ErrInvalidName) {
		t.Fatalf("192 bytes: err = %v, want ErrInvalidName", err)
	}
	assertNothingVisible(t, root2)
	// 189 bytes of "ü" plus one "a" is 190 bytes with an odd split, and 191 bytes is one too many.
	s3, _ := newSpool(t)
	if _, err := s3.Put(ref(strings.Repeat("ü", 94)+"aa"), strings.NewReader("x"), plain(1)); err != nil {
		t.Fatalf("190 bytes, mixed: err = %v, want none", err)
	}
	s4, root4 := newSpool(t)
	if _, err := s4.Put(ref(strings.Repeat("ü", 94)+"aaa"), strings.NewReader("x"), plain(1)); !errors.Is(err, spool.ErrInvalidName) {
		t.Fatalf("191 bytes, mixed: err = %v, want ErrInvalidName", err)
	}
	assertNothingVisible(t, root4)
}

func TestPut_ClusterNodeOrServiceWithNonASCIILetter_IsRejectedWithErrInvalidName(t *testing.T) {
	// Catches: the documented ASCII rule for cluster, node and service being dropped, which would
	// create directories that the dissect pattern of the pipeline and the Agent paths do not promise.
	cases := map[string]spool.FileRef{
		"cluster": {Cluster: "Köln", Node: "n1", Service: "S", Name: "a", Day: day},
		"node":    {Cluster: "c1", Node: "Zürich", Service: "S", Name: "a", Day: day},
		"service": {Cluster: "c1", Node: "n1", Service: "Cisco CallManagér", Name: "a", Day: day},
		"arabic":  {Cluster: "محمد", Node: "n1", Service: "S", Name: "a", Day: day},
	}
	for name, reference := range cases {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			if _, err := s.Put(reference, strings.NewReader("x"), plain(1)); !errors.Is(err, spool.ErrInvalidName) {
				t.Fatalf("err = %v, want ErrInvalidName", err)
			}
			assertNothingVisible(t, root)
		})
	}
}

// headCutInside returns content whose valid head line is followed by a character that starts at byte
// start of the content, so the cut after 256 bytes falls inside that character if it is longer than
// 256-start bytes.
func headCutInside(t *testing.T, character string, start int) string {
	t.Helper()
	const base = "10000001.000 |08:50:30.400 |FileHead |UTC:+00:00,Date: 2019/03/14,"
	filler := start - len(base)
	if filler < 1 {
		t.Fatalf("start %d is too small", start)
	}
	line := base + strings.Repeat("x", filler) + character
	if got := strings.Index(line, character); got != start {
		t.Fatalf("test bug: character starts at %d, want %d", got, start)
	}
	return line + " tail\n" + fileBody
}

func TestPut_HeadCutInsideAMultiByteCharacter_IsStillStamped(t *testing.T) {
	// Catches: a head parser that reads the 256-byte capture as text and fails on a cut character (a panic, an
	// error, or a lost stamp), for a character cut after one, two and three bytes. parseHead is unchanged.
	cases := []struct {
		name, character string
		start           int
	}{
		{"two_byte_cut_after_1", "ü", 255},
		{"three_byte_cut_after_1", "山", 255},
		{"three_byte_cut_after_2", "山", 254},
		{"four_byte_cut_after_1", "😀", 255},
		{"four_byte_cut_after_2", "😀", 254},
		{"four_byte_cut_after_3", "😀", 253},
		{"arabic_cut_after_1", "م", 255},
		{"character_ends_exactly_at_256", "ü", 254},
		{"character_starts_at_256", "ü", 256},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			plainStored, gzipStored := putBoth(t, "SDL001_100_000359.txt", headCutInside(t, c.character, c.start))
			if want := dayDir + "/SDL001_100_000359~h20190314T085030400+0000.txt"; plainStored.RelPath != want || !plainStored.Stamped {
				t.Fatalf("plain = %+v, want path %s and Stamped true", plainStored, want)
			}
			if want := dayDir + "/SDL001_100_000359~h20190314T085030400+0000.txt"; gzipStored.RelPath != want || !gzipStored.Stamped {
				t.Fatalf("gzip = %+v, want path %s and Stamped true", gzipStored, want)
			}
		})
	}
}

func TestPut_HeadWithNonASCIIAndInvalidBytesAfterTheDate_IsStamped(t *testing.T) {
	// Catches: a head parser that refuses a line with a host name in another script, with a Latin-1 byte or
	// with the 0x80 and control bytes of a dumped record after the date. Only the date counts. Stored bytes
	// stay as they were (putBoth checks the checksum).
	for name, tail := range map[string]string{
		"umlaut":  " HostName: Zürich\n",
		"arabic":  " HostName: محمد\n",
		"latin1":  " HostName: Z\xfcrich\n",
		"binary":  " key=\x80\x18\x16\x03\x17\n",
		"control": " \x18\x16\x03\x17\n",
	} {
		t.Run(name, func(t *testing.T) {
			content := "10000001.000 |08:50:30.400 |FileHead |UTC:+00:00,Date: 2019/03/14," + tail + fileBody
			plainStored, gzipStored := putBoth(t, "SDL001_100_000359.txt", content)
			if want := dayDir + "/SDL001_100_000359~h20190314T085030400+0000.txt"; plainStored.RelPath != want || !plainStored.Stamped {
				t.Fatalf("plain = %+v, want path %s and Stamped true", plainStored, want)
			}
			if want := dayDir + "/SDL001_100_000359~h20190314T085030400+0000.txt"; gzipStored.RelPath != want || !gzipStored.Stamped {
				t.Fatalf("gzip = %+v, want path %s and Stamped true", gzipStored, want)
			}
		})
	}
}
