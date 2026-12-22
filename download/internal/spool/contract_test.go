package spool_test

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

// This file checks the producer side of docs/design/buffer-contract.md, the current buffer contract
// (contract 6; files are stored decompressed since contract 3), examples B1 to B19. In the gzip examples the
// listed name is the base name plus .gz, and the stored name is the base name. B7, B8 and B10 to B14, B16 and
// B17 are unchanged from contract 2. The values are copied by value from the contract on purpose: the reader
// side (the Elastic integration package `cucm`) holds its own copy, and the downloader and that package share no file. If
// the contract changes, both copies must change with it.

const (
	// The stored paths of the contract below logs/. The day folder is the UTC storage date.
	contractSDLDir    = "logs/lab/cucm1/CiscoSDLTrace/2026-11-10/"
	contractTomcatDir = "logs/lab/cucm1/CiscoTomcat/2026-11-10/"
	contractAuditDir  = "logs/lab/cucm1/CiscoAuditLogs/2026-11-10/"

	// The log root of Cisco Tomcat on the node (section 1.1).
	tomcatRoot = "/var/log/active/tomcat/logs/"
)

// contractRef returns the file reference of the contract examples. The service is given with its
// spaces, as CUCM lists it, so the tests also check that the folder name has them removed.
func contractRef(service, name string) spool.FileRef {
	return spool.FileRef{
		Cluster: "lab", Node: "cucm1", Service: service, Name: name,
		Day: time.Date(2026, 11, 10, 3, 0, 0, 0, time.UTC),
	}
}

func putContractGzip(t *testing.T, s *spool.Spool, name string, content string) spool.Stored {
	t.Helper()
	packed := pack(t, content)
	stored, err := s.Put(contractRef("Cisco SDL Trace", name), bytes.NewReader(packed), gzipped(int64(len(packed))))
	if err != nil {
		t.Fatalf("Put %s: %v", name, err)
	}
	return stored
}

func putContractPlain(t *testing.T, s *spool.Spool, service, name, content string) spool.Stored {
	t.Helper()
	stored, err := s.Put(contractRef(service, name), strings.NewReader(content), plain(int64(len(content))))
	if err != nil {
		t.Fatalf("Put %s: %v", name, err)
	}
	return stored
}

// assertDecoded checks the stored file of a gzip example: the path, the Stamped flag and that the file
// holds the plain content that the test packed, not the gzip bytes.
func assertDecoded(t *testing.T, root string, stored spool.Stored, wantPath string, wantStamped bool, content string) {
	t.Helper()
	if stored.RelPath != wantPath || stored.Stamped != wantStamped {
		t.Fatalf("stored = %+v, want path %s and Stamped %v", stored, wantPath, wantStamped)
	}
	if got := readFile(t, root, stored.RelPath); got != content {
		t.Fatalf("stored bytes are not the decoded content: %d bytes, want %d", len(got), len(content))
	}
	if stored.SHA256 != sumOf([]byte(content)) || stored.Size != int64(len(content)) {
		t.Fatalf("stored = %+v, want the SHA-256 and the size of the decoded content (%d bytes)", stored, len(content))
	}
}

func TestContract3_B1_PositiveOffset(t *testing.T) {
	// B1: head 2026-11-10 08:50:30.400 +05:30 gives ~h20261110T085030400+0530 before ".txt", and the
	// ".gz" of the listed name SDL001_100_000359.txt.gz is gone.
	// Catches: the sign or the minutes of a positive offset lost (+0530 written as +0000 or +0500),
	// the stamp put after the last extension, a ".gz" kept in the stored name, and gzip bytes stored.
	s, root := newSpool(t)
	content := head("08:50:30.400", "+05:30", "2026/11/10") + fileBody
	stored := putContractGzip(t, s, "SDL001_100_000359.txt.gz", content)
	assertDecoded(t, root, stored, contractSDLDir+"SDL001_100_000359~h20261110T085030400+0530.txt", true, content)
}

func TestContract3_B2_NegativeOffsetHeadDateDiffersFromFolderDate(t *testing.T) {
	// B2: head 2026-11-09 19:50:30.400 -05:00 gives ~h20261109T195030400-0500, while the folder is
	// the UTC storage date 2026-11-10 (19:50 at -05:00 is 00:50 UTC on the 10th).
	// Catches: a minus sign turned into a plus, the day folder taken from the head date, and the
	// head converted to UTC before it goes into the stamp.
	s, root := newSpool(t)
	content := head("19:50:30.400", "-05:00", "2026/11/09") + fileBody
	stored := putContractGzip(t, s, "SDL001_100_000360.txt.gz", content)
	assertDecoded(t, root, stored, contractSDLDir+"SDL001_100_000360~h20261109T195030400-0500.txt", true, content)
}

func TestContract3_B3_ReplayedFileKeepsItsOwnDate(t *testing.T) {
	// B3: a file with the head 2019-03-14 08:50:30.400 +00:00, stored on 2026-11-10, keeps the
	// head date in the stamp.
	// Catches: a stamp built from the storage date or the clock instead of the head.
	s, root := newSpool(t)
	content := head("08:50:30.400", "+00:00", "2019/03/14") + fileBody
	stored := putContractGzip(t, s, "SDL001_100_000359.txt.gz", content)
	assertDecoded(t, root, stored, contractSDLDir+"SDL001_100_000359~h20190314T085030400+0000.txt", true, content)
}

func TestContract3_B4_CollisionSuffixComesAfterTheStamp(t *testing.T) {
	// B4: B3 is the first version. A later file with the same name, the same head and other content
	// gets the suffix after the stamp and before the last extension:
	// SDL001_100_000359~h20190314T085030400+0000~<sha8>.txt, where sha8 is the first 8 hex digits of
	// the SHA-256 of the stored, decoded bytes. The contract example shows the stamp without its
	// offset (~h20190314T085030400~3fa91c0d); the contract's own rule is that a stamp is always 25
	// bytes, so the offset stays. This test follows the rule.
	// Catches: the suffix before the stamp or the stem, the suffix replacing the stamp, the first
	// version renamed, a second version overwriting the first, and a sha8 over the gzip bytes.
	s, root := newSpool(t)
	line := head("08:50:30.400", "+00:00", "2019/03/14")
	firstContent := line + "60647654.000 |08:50:35.000 |AppInfo  |one\n"
	secondContent := line + "60647654.000 |08:50:35.000 |AppInfo  |two\n"
	a := putContractGzip(t, s, "SDL001_100_000359.txt.gz", firstContent)
	b := putContractGzip(t, s, "SDL001_100_000359.txt.gz", secondContent)
	wantFirst := contractSDLDir + "SDL001_100_000359~h20190314T085030400+0000.txt"
	wantSecond := contractSDLDir + "SDL001_100_000359~h20190314T085030400+0000~" + sumOf([]byte(secondContent))[:8] + ".txt"
	assertDecoded(t, root, a, wantFirst, true, firstContent)
	assertDecoded(t, root, b, wantSecond, true, secondContent)
}

func TestContract3_B5_BaseNameOf165BytesGetsTheStampAndHas190Bytes(t *testing.T) {
	// B5: a base name of 165 bytes (SDL + 158 times a + .txt), listed with 168 bytes as
	// ...txt.gz, gets the stamp and the stamped name has exactly 190 bytes.
	// Catches: a length limit that refuses the stamp one byte too early, and a length counted on
	// the listed name (168 bytes would not get the stamp).
	base := longName(165, ".txt")
	if len(base) != 165 || len(base+".gz") != 168 {
		t.Fatalf("test bug: base name %d bytes, listed name %d bytes", len(base), len(base+".gz"))
	}
	s, root := newSpool(t)
	content := head("08:50:30.400", "+00:00", "2019/03/14") + fileBody
	stored := putContractGzip(t, s, base+".gz", content)
	want := contractSDLDir + "SDL" + strings.Repeat("a", 158) + "~h20190314T085030400+0000.txt"
	assertDecoded(t, root, stored, want, true, content)
	if got := len(stored.RelPath) - len(contractSDLDir); got != 190 {
		t.Fatalf("stored name has %d bytes, want 190", got)
	}
}

func TestContract3_B6_BaseNameOf166BytesKeepsThePlainName(t *testing.T) {
	// B6: a base name of 166 bytes would be 191 bytes with the stamp, so the plain name is kept
	// even though the file has a valid head.
	// Catches: a limit one byte too generous, which stores a name that a collision suffix of up to
	// 65 bytes could no longer fit into 255 bytes.
	base := longName(166, ".txt")
	if len(base) != 166 {
		t.Fatalf("test bug: base name has %d bytes", len(base))
	}
	s, root := newSpool(t)
	content := head("08:50:30.400", "+00:00", "2019/03/14") + fileBody
	stored := putContractGzip(t, s, base+".gz", content)
	assertDecoded(t, root, stored, contractSDLDir+base, false, content)
}

func TestContract3_B7_FileWithoutHeadKeepsThePlainName(t *testing.T) {
	// B7: Tomcat catalina.out has no SDL head and is stored under its plain name, in a folder named
	// after the service without spaces. A file is judged by its content, not by its service.
	// Catches: a stamp made up for a file without a head, and an error for a file without a head.
	s, _ := newSpool(t)
	stored := putContractPlain(t, s, "Cisco Tomcat", "catalina.out", "Nov 10, 2026 8:50:30 AM org.apache.catalina.startup.Catalina start\n")
	if want := contractTomcatDir + "catalina.out"; stored.RelPath != want || stored.Stamped {
		t.Fatalf("stored = %+v, want plain path %s and Stamped false", stored, want)
	}
}

func TestContract3_B8_SuffixOfAFileWithoutStampGoesBeforeTheLastExtension(t *testing.T) {
	// B8: a later version of catalina.out with other content becomes catalina~<sha8>.out.
	// Catches: the suffix after the extension (catalina.out~<sha8>), the first version renamed, and
	// a stamp on a file without a head.
	s, root := newSpool(t)
	one := putContractPlain(t, s, "Cisco Tomcat", "catalina.out", "first content\n")
	secondContent := "second content\n"
	two := putContractPlain(t, s, "Cisco Tomcat", "catalina.out", secondContent)
	wantTwo := contractTomcatDir + "catalina~" + sumOf([]byte(secondContent))[:8] + ".out"
	if one.RelPath != contractTomcatDir+"catalina.out" || two.RelPath != wantTwo || two.Stamped {
		t.Fatalf("paths = %s and %+v, want %scatalina.out and %s with Stamped false", one.RelPath, two, contractTomcatDir, wantTwo)
	}
	if got := readFile(t, root, one.RelPath); got != "first content\n" {
		t.Fatal("the first version was changed")
	}
}

func TestContract6_B19_LaterVersionAfterAReaderDeletedB7_GetsTheSuffixBecauseTheProducerStillRecordsB7(t *testing.T) {
	// B19: catalina.out (B7) was stored and a reader deleted it. The producer still records the path
	// (the callback stands for the state), so the later version with other content is not stored under
	// catalina.out but under catalina~<sha8>.out. The sha8 is the first 8 hex digits of the SHA-256 of
	// the new content, computed here with crypto/sha256. Catches: the plain name used again for other
	// content (a reader with path identity would read it from the offset of the old file).
	s, root := newSpool(t)
	oldContent := "Nov 10, 2026 8:50:30 AM org.apache.catalina.startup.Catalina start\n"
	newContent := "Nov 10, 2026 9:15:00 AM org.apache.catalina.startup.Catalina stop\n"
	one := putContractPlain(t, s, "Cisco Tomcat", "catalina.out", oldContent)
	if err := os.Remove(filepath.Join(root, one.RelPath)); err != nil {
		t.Fatal(err)
	}
	record := map[string]string{one.RelPath: one.SHA256}
	two, err := s.Put(contractRef("Cisco Tomcat", "catalina.out"), strings.NewReader(newContent), spool.PutOptions{
		Encoding: spool.EncodingPlain, ExpectedSourceSize: int64(len(newContent)), MaxContentBytes: limit,
		PathTaken: func(rel, sha string) (bool, error) { other, known := record[rel]; return known && other != sha, nil },
	})
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	want := contractTomcatDir + "catalina~" + sumOf([]byte(newContent))[:8] + ".out"
	if one.RelPath != contractTomcatDir+"catalina.out" || two.RelPath != want || two.Stamped {
		t.Fatalf("paths = %s and %+v, want %scatalina.out and %s with Stamped false", one.RelPath, two, contractTomcatDir, want)
	}
	if exists(root, one.RelPath) {
		t.Fatal("catalina.out was created again for other content")
	}
	if got := readFile(t, root, want); got != newContent {
		t.Fatalf("stored bytes = %q, want the new content", got)
	}
}

func TestContract3_B9_SdlFileWithoutValidHeadKeepsThePlainName(t *testing.T) {
	// B9: an SDL file whose first line is no valid head (month 13), or whose head date ends after
	// byte 256, is stored with its plain name and without an error.
	// Catches: a month that is not range checked, a capture limit that is too large, and an error
	// for a file without a head.
	cases := map[string]string{
		"month_13":        head("08:50:30.400", "+00:00", "2019/13/14") + fileBody,
		"date_after_256B": paddedHead(t, 257) + fileBody,
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			stored := putContractGzip(t, s, "SDL001_100_000361.txt.gz", content)
			assertDecoded(t, root, stored, contractSDLDir+"SDL001_100_000361.txt", false, content)
		})
	}
}

func TestContract3_B10_NameWithoutExtensionGetsTheStampAtTheEnd(t *testing.T) {
	// B10: SDLfile has no dot, so the stamp goes at the end of the name.
	// Catches: a stamp lost or put before the stem for a name without extension.
	s, _ := newSpool(t)
	content := head("08:50:30.400", "+00:00", "2019/03/14") + fileBody
	stored := putContractPlain(t, s, "Cisco SDL Trace", "SDLfile", content)
	if want := contractSDLDir + "SDLfile~h20190314T085030400+0000"; stored.RelPath != want || !stored.Stamped {
		t.Fatalf("stored = %+v, want path %s and Stamped true", stored, want)
	}
}

func contractRefAt(service, name, remotePath string) spool.FileRef {
	ref := contractRef(service, name)
	ref.RemotePath = remotePath
	return ref
}

func putAt(t *testing.T, s *spool.Spool, service, name, remotePath, content string) spool.Stored {
	t.Helper()
	stored, err := s.Put(contractRefAt(service, name, remotePath), strings.NewReader(content), plain(int64(len(content))))
	if err != nil {
		t.Fatalf("Put %s: %v", remotePath, err)
	}
	return stored
}

func TestContract3_B11_FileInAFolderBelowTheRootKeepsTheFolder(t *testing.T) {
	// B11: /var/log/active/tomcat/logs/axl-tomcat/catalina.out is stored below axl-tomcat and does
	// not collide with B7, the catalina.out directly in the root, even with the same content.
	// Catches: the folder dropped (the G5 fault), the full remote path copied into the buffer, and a
	// collision decided across folders (B11 would become catalina~<sha8>.out or reuse B7).
	s, root := newSpool(t)
	const content = "Nov 10, 2026 8:50:30 AM org.apache.catalina.startup.Catalina start\n"
	b7 := putAt(t, s, "Cisco Tomcat", "catalina.out", tomcatRoot+"catalina.out", content)
	b11 := putAt(t, s, "Cisco Tomcat", "catalina.out", tomcatRoot+"axl-tomcat/catalina.out", content)
	if b7.RelPath != contractTomcatDir+"catalina.out" || b7.FolderDropped {
		t.Fatalf("B7 = %+v, want %scatalina.out", b7, contractTomcatDir)
	}
	if want := contractTomcatDir + "axl-tomcat/catalina.out"; b11.RelPath != want || b11.Reused || b11.FolderDropped || b11.Stamped {
		t.Fatalf("B11 = %+v, want %s, not reused, not dropped, not stamped", b11, want)
	}
	if got := readFile(t, root, b11.RelPath); got != content {
		t.Fatalf("B11 content = %q", got)
	}
}

func TestContract3_B12_CollisionSuffixIsDecidedWithinTheFolder(t *testing.T) {
	// B12: a later version of B11 with other content gets the suffix inside axl-tomcat, while the
	// catalina.out in the root keeps its plain name.
	// Catches: the suffix decided against the day folder instead of <dir>, the first version renamed
	// or overwritten, and the suffix after the extension.
	s, root := newSpool(t)
	putAt(t, s, "Cisco Tomcat", "catalina.out", tomcatRoot+"catalina.out", "root content\n")
	first := putAt(t, s, "Cisco Tomcat", "catalina.out", tomcatRoot+"axl-tomcat/catalina.out", "first content\n")
	const secondContent = "second content\n"
	second := putAt(t, s, "Cisco Tomcat", "catalina.out", tomcatRoot+"axl-tomcat/catalina.out", secondContent)
	wantSecond := contractTomcatDir + "axl-tomcat/catalina~" + sumOf([]byte(secondContent))[:8] + ".out"
	if first.RelPath != contractTomcatDir+"axl-tomcat/catalina.out" || second.RelPath != wantSecond {
		t.Fatalf("paths = %s and %s, want %saxl-tomcat/catalina.out and %s", first.RelPath, second.RelPath, contractTomcatDir, wantSecond)
	}
	if got := readFile(t, root, first.RelPath); got != "first content\n" {
		t.Fatal("the first version was changed")
	}
	if got := readFile(t, root, contractTomcatDir+"catalina.out"); got != "root content\n" {
		t.Fatal("the file in the root was changed")
	}
}

func TestContract3_B13_B14_AuditFoldersAreKept(t *testing.T) {
	// B13 and B14: the audit root is /var/log/active/audit/, so vos and AuditApp become <dir>, with
	// their case kept.
	// Catches: a wrong root for the audit logs (no folder, or audit/vos), and a folder lower-cased.
	s, _ := newSpool(t)
	vos := putAt(t, s, "Cisco Audit Logs", "vos-audit.log.1", "/var/log/active/audit/vos/vos-audit.log.1", "type=USER_START\n")
	app := putAt(t, s, "Cisco Audit Logs", "Audit00000002.log", "/var/log/active/audit/AuditApp/Audit00000002.log", "EventType : UserAccess\n")
	if want := contractAuditDir + "vos/vos-audit.log.1"; vos.RelPath != want {
		t.Fatalf("B13 = %s, want %s", vos.RelPath, want)
	}
	if want := contractAuditDir + "AuditApp/Audit00000002.log"; app.RelPath != want {
		t.Fatalf("B14 = %s, want %s", app.RelPath, want)
	}
}

func TestContract3_B15_StampAndSuffixInAFolder(t *testing.T) {
	// B15: a file with a valid head in a <dir> gets the stamp, and a later version with the same head
	// and other content gets stamp and suffix, both inside the folder. The content decides the stamp,
	// not the service or the folder. The files are listed as .gz and stored decompressed.
	// Catches: the stamp skipped below a folder or for a service other than SDL, the suffix placed
	// before the stamp, a sha8 over the gzip bytes, and a ".gz" kept in the stored name.
	s, root := newSpool(t)
	line := head("08:50:30.400", "+00:00", "2026/11/10")
	firstContent := line + "60647654.000 |08:50:35.000 |AppInfo  |one\n"
	secondContent := line + "60647654.000 |08:50:35.000 |AppInfo  |two\n"
	firstBytes, secondBytes := pack(t, firstContent), pack(t, secondContent)
	ref := contractRefAt("Cisco Tomcat", "SDL001_100_000362.txt.gz", tomcatRoot+"sdltest/SDL001_100_000362.txt.gz")
	first, err := s.Put(ref, bytes.NewReader(firstBytes), gzipped(int64(len(firstBytes))))
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Put(ref, bytes.NewReader(secondBytes), gzipped(int64(len(secondBytes))))
	if err != nil {
		t.Fatal(err)
	}
	stamped := contractTomcatDir + "sdltest/SDL001_100_000362~h20261110T085030400+0000"
	assertDecoded(t, root, first, stamped+".txt", true, firstContent)
	assertDecoded(t, root, second, stamped+"~"+sumOf([]byte(secondContent))[:8]+".txt", true, secondContent)
}

func TestContract3_B16_FolderThatBreaksARuleIsDroppedAndReported(t *testing.T) {
	// B16: the segment "a b" holds a space, so the file is stored without <dir>, in the day folder,
	// and FolderDropped tells the caller to warn. B7 is already stored with other content, so the
	// name gets a collision suffix.
	// Catches: a folder with a space written to disk, the file refused instead of stored, a missing
	// FolderDropped (no warning), and an overwritten B7.
	s, root := newSpool(t)
	putAt(t, s, "Cisco Tomcat", "catalina.out", tomcatRoot+"catalina.out", "b7 content\n")
	const content = "b16 content\n"
	got := putAt(t, s, "Cisco Tomcat", "catalina.out", tomcatRoot+"a b/catalina.out", content)
	want := contractTomcatDir + "catalina~" + sumOf([]byte(content))[:8] + ".out"
	if got.RelPath != want || !got.FolderDropped {
		t.Fatalf("B16 = %+v, want %s and FolderDropped true", got, want)
	}
	if b7 := readFile(t, root, contractTomcatDir+"catalina.out"); b7 != "b7 content\n" {
		t.Fatal("B7 was changed")
	}
}

func TestContract3_B17_ServiceWithoutRootKeepsTheContract1Path(t *testing.T) {
	// B17: a service without a log root is stored in the day folder, whatever its folder on the node,
	// and no warning is asked for.
	// Catches: a root guessed for an unknown service, and a warning for every file of such a service.
	s, _ := newSpool(t)
	got := putAt(t, s, "Cisco Syslog", "messages", "/var/log/active/syslog/deep/messages", "Nov 10 08:50:30 cucm1 kernel\n")
	if want := "logs/lab/cucm1/CiscoSyslog/2026-11-10/messages"; got.RelPath != want || got.FolderDropped {
		t.Fatalf("B17 = %+v, want %s and FolderDropped false", got, want)
	}
}

func TestContract3_B18_BaseNameOf190BytesIsStoredWithoutStampAlthoughTheListedNameHas193(t *testing.T) {
	// B18: the listed name SDLbbb...b.txt.gz has 193 bytes, the base name 190. The file has a valid
	// head, but the stamp does not fit, so the plain base name is kept. Under contract 2 this file
	// was not stored at all (the listed name was over the limit).
	// Catches: the 190 byte limit applied to the listed name (ErrInvalidName for a storable file),
	// and a stamp that pushes the name over the limit.
	base := "SDL" + strings.Repeat("b", 183) + ".txt"
	if len(base) != 190 || len(base+".gz") != 193 {
		t.Fatalf("test bug: base name %d bytes, listed name %d bytes", len(base), len(base+".gz"))
	}
	s, root := newSpool(t)
	content := head("08:50:30.400", "+00:00", "2019/03/14") + fileBody
	stored := putContractGzip(t, s, base+".gz", content)
	assertDecoded(t, root, stored, contractSDLDir+base, false, content)
}

func TestContract3_SDLFilesInTheirRootKeepTheContract1Path(t *testing.T) {
	// The SDL files of CallManager and CTIManager lie directly in their roots, so their stored paths
	// are the same as in contract 1. This is what keeps the SDL reader of the integration package `cucm` unchanged.
	// Catches: a root one level too high (an "sdl" folder in every SDL path), and the roots of the two
	// services swapped.
	cases := []struct{ service, folder, remote string }{
		{"Cisco CallManager", "CiscoCallManager", "/var/log/active/cm/trace/ccm/sdl/SDL001_100_000359.txt.gz"},
		{"Cisco CTIManager", "CiscoCTIManager", "/var/log/active/cm/trace/cti/sdl/SDL001_200_000001.txt.gz"},
	}
	for _, c := range cases {
		t.Run(c.folder, func(t *testing.T) {
			s, _ := newSpool(t)
			name := filepath.Base(c.remote)
			packed := pack(t, head("08:50:30.400", "+01:00", "2026/11/10")+fileBody)
			got, err := s.Put(contractRefAt(c.service, name, c.remote), bytes.NewReader(packed), gzipped(int64(len(packed))))
			if err != nil {
				t.Fatal(err)
			}
			// The base name is SDL001_..._n.txt, so the stamp goes before ".txt".
			base := strings.TrimSuffix(name, ".txt.gz")
			if want := "logs/lab/cucm1/" + c.folder + "/2026-11-10/" + base + "~h20261110T085030400+0100.txt"; got.RelPath != want {
				t.Fatalf("stored at %s, want %s", got.RelPath, want)
			}
		})
	}
	t.Run("ctimanager_file_under_the_callmanager_root_is_not_below_its_own_root", func(t *testing.T) {
		s, _ := newSpool(t)
		got := putAt(t, s, "Cisco CTIManager", "x.log", "/var/log/active/cm/trace/ccm/sdl/sub/x.log", "x\n")
		if want := "logs/lab/cucm1/CiscoCTIManager/2026-11-10/x.log"; got.RelPath != want || got.FolderDropped {
			t.Fatalf("stored = %+v, want %s without <dir>", got, want)
		}
	})
}

// pruneNow is the moment of the prune tests: yesterday is 2026-11-09, so prunedDay (11-07) is old.
var (
	pruneNow  = time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	prunedDay = time.Date(2026, 11, 7, 3, 0, 0, 0, time.UTC)
)

const oldTomcatDay = "logs/lab/cucm1/CiscoTomcat/2026-11-07"

// putTomcatOn stores a file of Cisco Tomcat on a given storage day.
func putTomcatOn(t *testing.T, s *spool.Spool, storageDay time.Time, remote, content string) spool.Stored {
	t.Helper()
	ref := spool.FileRef{
		Cluster: "lab", Node: "cucm1", Service: "Cisco Tomcat", Name: filepath.Base(remote), Day: storageDay,
		RemotePath: remote,
	}
	stored, err := s.Put(ref, strings.NewReader(content), plain(int64(len(content))))
	if err != nil {
		t.Fatal(err)
	}
	return stored
}

func exists(root, rel string) bool {
	_, err := os.Lstat(filepath.Join(root, rel))
	return err == nil
}

func TestPruneEmptyDays_OldDayWithOnlyEmptyDirFolders_RemovesAllAndCountsThem(t *testing.T) {
	// The file in axl-tomcat/deep was ingested and removed. Folders: deep, axl-tomcat, the day = 3.
	// Catches: the old behaviour (only the day folder is tried, so it is never empty and stays
	// forever), and a count that leaves out the <dir> folders.
	s, root := newSpool(t)
	stored := putTomcatOn(t, s, prunedDay, tomcatRoot+"axl-tomcat/deep/a.log", "a\n")
	if err := s.Remove(stored.RelPath); err != nil {
		t.Fatal(err)
	}
	pruned, err := s.PruneEmptyDays(pruneNow)
	if err != nil {
		t.Fatal(err)
	}
	if pruned != 3 {
		t.Fatalf("pruned %d folders, want 3 (deep, axl-tomcat, the day)", pruned)
	}
	if exists(root, oldTomcatDay) {
		t.Fatal("the old day folder is still there")
	}
}

func TestPruneEmptyDays_NestedDirHoldingAFile_KeepsTheFileAndItsParents(t *testing.T) {
	// a/b holds a file, a/c is empty. Only a/c goes.
	// Catches: a folder removed together with its file, a parent of a non-empty folder removed, and
	// the empty sibling left behind.
	s, root := newSpool(t)
	kept := putTomcatOn(t, s, prunedDay, tomcatRoot+"a/b/keep.log", "keep\n")
	gone := putTomcatOn(t, s, prunedDay, tomcatRoot+"a/c/gone.log", "gone\n")
	if err := s.Remove(gone.RelPath); err != nil {
		t.Fatal(err)
	}
	pruned, err := s.PruneEmptyDays(pruneNow)
	if err != nil {
		t.Fatal(err)
	}
	if pruned != 1 {
		t.Fatalf("pruned %d folders, want 1 (a/c)", pruned)
	}
	if got := readFile(t, root, kept.RelPath); got != "keep\n" {
		t.Fatalf("kept file = %q", got)
	}
	if exists(root, oldTomcatDay+"/a/c") {
		t.Fatal("the empty sibling a/c is still there")
	}
}

func TestPruneEmptyDays_SymlinkInADirOfAnOldDay_IsNotFollowed(t *testing.T) {
	// A link inside an old day points to a folder outside the buffer that holds an empty folder and
	// a file. The link is no folder to the pruner: it stays, the target is untouched, the day stays.
	// Catches: following a link out of the buffer and deleting there, and removing the link.
	s, root := newSpool(t)
	stored := putTomcatOn(t, s, prunedDay, tomcatRoot+"a/keep.log", "keep\n")
	outside := t.TempDir()
	if err := os.Mkdir(filepath.Join(outside, "victim"), 0o770); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "file.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, oldTomcatDay, "a", "link")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	pruned, err := s.PruneEmptyDays(pruneNow)
	if err != nil {
		t.Fatal(err)
	}
	if pruned != 0 {
		t.Fatalf("pruned %d folders, want 0", pruned)
	}
	if info, err := os.Lstat(link); err != nil || info.Mode()&fs.ModeSymlink == 0 {
		t.Fatalf("the link was removed or replaced: %v", err)
	}
	if _, err := os.Stat(filepath.Join(outside, "victim")); err != nil {
		t.Fatalf("the empty folder behind the link was removed: %v", err)
	}
	if !exists(root, stored.RelPath) {
		t.Fatal("the file beside the link was removed")
	}
}

func TestPruneEmptyDays_TodayAndYesterdayWithEmptyDirFolders_StayUntouched(t *testing.T) {
	// Yesterday (11-09) and today (11-10) are not older than yesterday. Their empty <dir> folders may
	// get a file at any moment.
	// Catches: an empty <dir> folder or a day removed that Put is about to use again (a race).
	s, root := newSpool(t)
	for _, storageDay := range []time.Time{
		time.Date(2026, 11, 9, 23, 59, 0, 0, time.UTC), time.Date(2026, 11, 10, 0, 1, 0, 0, time.UTC),
	} {
		stored := putTomcatOn(t, s, storageDay, tomcatRoot+"axl-tomcat/x.log", "x\n")
		if err := s.Remove(stored.RelPath); err != nil {
			t.Fatal(err)
		}
	}
	pruned, err := s.PruneEmptyDays(pruneNow)
	if err != nil {
		t.Fatal(err)
	}
	if pruned != 0 {
		t.Fatalf("pruned %d folders, want 0", pruned)
	}
	for _, folder := range []string{
		"logs/lab/cucm1/CiscoTomcat/2026-11-09/axl-tomcat", "logs/lab/cucm1/CiscoTomcat/2026-11-10/axl-tomcat",
	} {
		if !exists(root, folder) {
			t.Fatalf("%s was removed", folder)
		}
	}
}

func TestPruneEmptyDays_DateNamedFoldersAtOtherDepths_StayUntouched(t *testing.T) {
	// Day folders are found at depth 4 below logs/ only. Empty folders named like old days at depth
	// 2 and at depth 5 (below a folder that is no day) are not day folders.
	// Catches: a search for date names at any depth, which would remove folders that are not days.
	s, root := newSpool(t)
	others := []string{"logs/lab/2026-11-01", "logs/lab/cucm1/CiscoTomcat/notaday/2026-11-01"}
	for _, folder := range others {
		if err := os.MkdirAll(filepath.Join(root, folder), 0o770); err != nil {
			t.Fatal(err)
		}
	}
	pruned, err := s.PruneEmptyDays(pruneNow)
	if err != nil {
		t.Fatal(err)
	}
	if pruned != 0 {
		t.Fatalf("pruned %d folders, want 0", pruned)
	}
	for _, folder := range others {
		if !exists(root, folder) {
			t.Fatalf("%s was removed", folder)
		}
	}
}

func TestAreaNames_Values_AreLogsLiveAndTmp(t *testing.T) {
	// The three top-level folders are part of the buffer contract; the Agent reads logs/.
	// Catches: a renamed area, which would move files where the Agent does not look.
	if spool.LogsArea != "logs" || spool.LiveArea != "live" || spool.TempArea != ".tmp" {
		t.Fatalf("areas = %q, %q, %q, want logs, live, .tmp", spool.LogsArea, spool.LiveArea, spool.TempArea)
	}
}
