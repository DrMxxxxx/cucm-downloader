package spool_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

// The examples L1 to L7 of buffer contract 5, section 7.8, with the cluster lab and the node
// cucm1. All values are synthetic.
const (
	callLogRoot    = "/var/log/active/cm/trace/ccm/calllogs/"
	liveTomcatRoot = "/var/log/active/tomcat/logs/"
)

func liveRef(service, name, remotePath string) spool.FileRef {
	return spool.FileRef{Cluster: "lab", Node: "cucm1", Service: service, Name: name, RemotePath: remotePath}
}

func at(text string) time.Time {
	parsed, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		panic(err)
	}
	return parsed
}

func relOf(t *testing.T, ref spool.FileRef, created time.Time) (string, bool) {
	t.Helper()
	got, dropped, err := spool.LiveRelPath(ref, created)
	if err != nil {
		t.Fatalf("LiveRelPath(%+v, %v): %v", ref, created, err)
	}
	return filepath.ToSlash(got), dropped
}

func TestLiveRelPath_ContractExamples_AreTheDocumentedPaths(t *testing.T) {
	// Expected values are copied from the examples of section 7.8 of the contract, not from the code.
	// Catches: a tag in a wrong place (before the first dot instead of the last), a tag format that
	// is not YYYYMMDDTHHMMSSZ, a base name that keeps .gzo, a <dir> that is missing for a Tomcat
	// folder or invented for a file in the root, and a tag at the wrong end for a name without a dot.
	cases := []struct {
		name string
		ref  spool.FileRef
		when string
		want string
	}{
		{"L1-call-log", liveRef("Cisco CallManager", "calllogs_00000001.txt.gzo", callLogRoot+"calllogs_00000001.txt.gzo"),
			"2026-11-20T10:15:00Z", "live/lab/cucm1/CiscoCallManager/calllogs_00000001~g20261120T101500Z.txt"},
		{"L3-catalina-in-the-log-root", liveRef("Cisco Tomcat", "catalina.out", liveTomcatRoot+"catalina.out"),
			"2026-11-20T02:05:12Z", "live/lab/cucm1/CiscoTomcat/catalina~g20261120T020512Z.out"},
		{"L4-catalina-in-axl-tomcat", liveRef("Cisco Tomcat", "catalina.out", liveTomcatRoot+"axl-tomcat/catalina.out"),
			"2026-11-20T02:05:12Z", "live/lab/cucm1/CiscoTomcat/axl-tomcat/catalina~g20261120T020512Z.out"},
		{"L4-ssosp-tomcat", liveRef("Cisco Tomcat", "catalina.out", liveTomcatRoot+"ssosp-tomcat/catalina.out"),
			"2026-11-20T02:05:12Z", "live/lab/cucm1/CiscoTomcat/ssosp-tomcat/catalina~g20261120T020512Z.out"},
		{"L4-uds-tomcat", liveRef("Cisco Tomcat", "catalina.out", liveTomcatRoot+"uds-tomcat/catalina.out"),
			"2026-11-20T02:05:12Z", "live/lab/cucm1/CiscoTomcat/uds-tomcat/catalina~g20261120T020512Z.out"},
		{"L5-later-generation", liveRef("Cisco Tomcat", "catalina.out", liveTomcatRoot+"catalina.out"),
			"2026-11-21T02:04:33Z", "live/lab/cucm1/CiscoTomcat/catalina~g20261121T020433Z.out"},
		{"L7-name-without-a-dot", liveRef("Cisco Tomcat", "console", liveTomcatRoot+"console"),
			"2026-11-20T02:05:12Z", "live/lab/cucm1/CiscoTomcat/console~g20261120T020512Z"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, dropped := relOf(t, c.ref, at(c.when))
			if got != c.want || dropped {
				t.Fatalf("path = %q (dropped %v), want %q", got, dropped, c.want)
			}
		})
	}
}

func TestLiveRelPath_TheFourTomcatFolders_GiveFourDifferentPaths(t *testing.T) {
	// Contract 5 rule: L3 and L4 do not collide. Catches: a <dir> that is dropped, so that two
	// instances of Tomcat write the same live file.
	created := at("2026-11-20T02:05:12Z")
	seen := map[string]string{}
	for _, folder := range []string{"", "axl-tomcat/", "ssosp-tomcat/", "uds-tomcat/"} {
		got, _ := relOf(t, liveRef("Cisco Tomcat", "catalina.out", liveTomcatRoot+folder+"catalina.out"), created)
		if other, clash := seen[got]; clash {
			t.Fatalf("%q and %q both give %q", folder, other, got)
		}
		seen[got] = folder
	}
	if len(seen) != 4 {
		t.Fatalf("%d paths, want 4", len(seen))
	}
}

func TestLiveRelPath_NameSplitting_UsesTheLastDotAndOnlyDropsOneLowerCaseGzo(t *testing.T) {
	// Catches: a split at the first dot (calllogs_1~g...txt.x), .GZO or a second .gzo removed, a
	// name with several dots that loses a part, and a name without .gzo that is changed.
	cases := []struct {
		name string
		want string
	}{
		{"calllogs_1.txt.gzo", "calllogs_1~g20261120T101500Z.txt"},
		{"a.b.c", "a.b~g20261120T101500Z.c"},
		{"catalina.out.1", "catalina.out~g20261120T101500Z.1"},
		{"x.GZO", "x~g20261120T101500Z.GZO"},
		{"x.gzo.gzo", "x~g20261120T101500Z.gzo"},
		{"plain", "plain~g20261120T101500Z"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, _ := relOf(t, liveRef("Cisco CallManager", c.name, ""), at("2026-11-20T10:15:00Z"))
			if want := "live/lab/cucm1/CiscoCallManager/" + c.want; got != want {
				t.Fatalf("path = %q, want %q", got, want)
			}
		})
	}
}

func TestLiveRelPath_Time_IsUTCAndTruncatedToTheSecond(t *testing.T) {
	// 12:15:00 at +02:00 is 10:15:00 UTC. 23:59:59.999999999 stays in the second and in the year
	// (a rounding or a local zone would give 2027 or another hour). Catches: local time in the tag,
	// rounding up, and a missing Z.
	ref := liveRef("Cisco Tomcat", "catalina.out", liveTomcatRoot+"catalina.out")
	cases := map[string]string{
		"2026-11-20T12:15:00+02:00":           "catalina~g20261120T101500Z.out",
		"2026-12-31T23:59:59.999999999Z":      "catalina~g20261231T235959Z.out",
		"2026-01-02T03:04:05.000000001Z":      "catalina~g20260102T030405Z.out",
		"2026-11-20T00:00:00-05:00":           "catalina~g20261120T050000Z.out",
		"2026-02-28T23:30:00-01:00":           "catalina~g20260301T003000Z.out",
		"2026-11-20T10:15:00.5+00:00":         "catalina~g20261120T101500Z.out",
		"2026-11-20T10:15:59.999999999+00:00": "catalina~g20261120T101559Z.out",
	}
	for input, want := range cases {
		t.Run(input, func(t *testing.T) {
			got, _ := relOf(t, ref, at(input))
			if got != "live/lab/cucm1/CiscoTomcat/"+want {
				t.Fatalf("path = %q, want %q", got, "live/lab/cucm1/CiscoTomcat/"+want)
			}
		})
	}
}

func TestLiveRelPath_DayOfTheReference_IsNotUsed(t *testing.T) {
	// "Its Day is not used": there is no day folder in live/. Catches: a day folder from a stale
	// field.
	ref := liveRef("Cisco CallManager", "calllogs_00000001.txt.gzo", callLogRoot+"calllogs_00000001.txt.gzo")
	ref.Day = at("2020-01-01T00:00:00Z")
	got, _ := relOf(t, ref, at("2026-11-20T10:15:00Z"))
	if want := "live/lab/cucm1/CiscoCallManager/calllogs_00000001~g20261120T101500Z.txt"; got != want {
		t.Fatalf("path = %q, want %q", got, want)
	}
}

func TestLiveRelPath_FolderThatBreaksTheContract_IsDroppedAndReported(t *testing.T) {
	// Five folders are one more than the contract allows (four). The file is stored without <dir>
	// and the caller can warn. Catches: a dropped folder that is not reported, and a long path that
	// is kept.
	ref := liveRef("Cisco Tomcat", "catalina.out", liveTomcatRoot+"a/b/c/d/e/catalina.out")
	got, dropped := relOf(t, ref, at("2026-11-20T02:05:12Z"))
	if want := "live/lab/cucm1/CiscoTomcat/catalina~g20261120T020512Z.out"; got != want || !dropped {
		t.Fatalf("path = %q dropped %v, want %q and dropped", got, dropped, want)
	}
	four := liveRef("Cisco Tomcat", "catalina.out", liveTomcatRoot+"a/b/c/d/catalina.out")
	got, dropped = relOf(t, four, at("2026-11-20T02:05:12Z"))
	if want := "live/lab/cucm1/CiscoTomcat/a/b/c/d/catalina~g20261120T020512Z.out"; got != want || dropped {
		t.Fatalf("four folders: path = %q dropped %v, want %q and kept", got, dropped, want)
	}
}

func TestLiveRelPath_ServiceWithoutALogRoot_HasNoDirAndNoReport(t *testing.T) {
	// Catches: a <dir> invented for a service without a log root, and a dropped-folder report for it.
	got, dropped := relOf(t, liveRef("Cisco Other", "x.log", "/var/log/x/y/x.log"), at("2026-11-20T02:05:12Z"))
	if want := "live/lab/cucm1/CiscoOther/x~g20261120T020512Z.log"; got != want || dropped {
		t.Fatalf("path = %q dropped %v, want %q", got, dropped, want)
	}
}

func TestLiveRelPath_InvalidReference_ReturnsErrInvalidName(t *testing.T) {
	// Catches: a path that is built from a cluster, node, service or name that could leave its folder,
	// a name above 190 bytes, and a missing creation time that would give the tag
	// 00010101T000000Z. 190 bytes is the limit of the contract, so 190 passes and 191 fails.
	created := at("2026-11-20T10:15:00Z")
	long := strings.Repeat("a", 186)
	cases := []struct {
		name    string
		mutate  func(*spool.FileRef)
		created time.Time
		valid   bool
	}{
		{"cluster-with-dots", func(r *spool.FileRef) { r.Cluster = "../x" }, created, false},
		{"empty-cluster", func(r *spool.FileRef) { r.Cluster = "" }, created, false},
		{"node-with-slash", func(r *spool.FileRef) { r.Node = "a/b" }, created, false},
		{"empty-node", func(r *spool.FileRef) { r.Node = "" }, created, false},
		{"service-with-slash", func(r *spool.FileRef) { r.Service = "Cisco/Other" }, created, false},
		{"empty-service", func(r *spool.FileRef) { r.Service = "" }, created, false},
		{"empty-name", func(r *spool.FileRef) { r.Name = "" }, created, false},
		{"name-dot", func(r *spool.FileRef) { r.Name = "." }, created, false},
		{"name-dot-dot", func(r *spool.FileRef) { r.Name = ".." }, created, false},
		{"name-only-gzo", func(r *spool.FileRef) { r.Name = ".gzo" }, created, false},
		{"name-with-slash", func(r *spool.FileRef) { r.Name = "a/b.log" }, created, false},
		{"name-with-backslash", func(r *spool.FileRef) { r.Name = `a\b.log` }, created, false},
		{"name-with-control-character", func(r *spool.FileRef) { r.Name = "a\nb.log" }, created, false},
		{"name-with-invalid-utf8", func(r *spool.FileRef) { r.Name = "a\xffb.log" }, created, false},
		{"base-name-191-bytes", func(r *spool.FileRef) { r.Name = long + ".txt" + "x" }, created, false},
		{"base-name-190-bytes", func(r *spool.FileRef) { r.Name = long + ".txt" }, created, true},
		{"base-name-190-bytes-with-gzo", func(r *spool.FileRef) { r.Name = long + ".txt.gzo" }, created, true},
		{"zero-creation-time", func(*spool.FileRef) {}, time.Time{}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ref := liveRef("Cisco CallManager", "calllogs_1.txt.gzo", "")
			c.mutate(&ref)
			got, _, err := spool.LiveRelPath(ref, c.created)
			if c.valid {
				if err != nil || got == "" {
					t.Fatalf("LiveRelPath = %q, %v; want a path", got, err)
				}
				return
			}
			if !errors.Is(err, spool.ErrInvalidName) || got != "" {
				t.Fatalf("LiveRelPath = %q, %v; want ErrInvalidName and no path", got, err)
			}
		})
	}
}

func TestAppendLive_Create_WritesTheBytesWithMode0640AndCreatesTheFolders(t *testing.T) {
	// Catches: a file that is not created with its folders, wrong bytes, a wrong count, and a mode
	// other than 0640 (contract 5, section 7.5).
	s, root := newSpool(t)
	rel := "live/lab/cucm1/CiscoTomcat/axl-tomcat/catalina~g20261120T020512Z.out"
	written, err := s.AppendLive(rel, strings.NewReader("one\ntwo\n"), true)
	if err != nil || written != 8 {
		t.Fatalf("AppendLive = %d, %v; want 8, nil", written, err)
	}
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil || string(data) != "one\ntwo\n" {
		t.Fatalf("file = %q, %v", data, err)
	}
	info, err := os.Stat(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil || info.Mode().Perm() != 0o640 {
		t.Fatalf("mode = %v, %v; want 0640", info.Mode().Perm(), err)
	}
}

func TestAppendLive_CreateOfAnExistingFile_ReturnsErrExistsAndLeavesItAlone(t *testing.T) {
	// A generation name is never reused: the producer must not append to a file that its
	// state does not own. Catches: a missing O_EXCL (the file would be extended or truncated), a
	// wrong error, and bytes that are counted although nothing was written.
	s, root := newSpool(t)
	rel := "live/lab/cucm1/CiscoCallManager/calllogs_1~g20261120T101500Z.txt"
	if _, err := s.AppendLive(rel, strings.NewReader("first\n"), true); err != nil {
		t.Fatal(err)
	}
	written, err := s.AppendLive(rel, strings.NewReader("second\n"), true)
	if !errors.Is(err, spool.ErrExists) || written != 0 {
		t.Fatalf("AppendLive = %d, %v; want 0, ErrExists", written, err)
	}
	data, _ := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if string(data) != "first\n" {
		t.Fatalf("file = %q, want it unchanged", data)
	}
}

func TestAppendLive_WithoutCreate_AppendsToTheEnd(t *testing.T) {
	// Catches: an append that overwrites from the start, and a count that includes old bytes.
	s, root := newSpool(t)
	rel := "live/lab/cucm1/CiscoCallManager/calllogs_1~g20261120T101500Z.txt"
	if _, err := s.AppendLive(rel, strings.NewReader("one\n"), true); err != nil {
		t.Fatal(err)
	}
	written, err := s.AppendLive(rel, strings.NewReader("two\nthree\n"), false)
	if err != nil || written != 10 {
		t.Fatalf("AppendLive = %d, %v; want 10, nil", written, err)
	}
	data, _ := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if string(data) != "one\ntwo\nthree\n" {
		t.Fatalf("file = %q", data)
	}
}

func TestAppendLive_WithoutCreateToAMissingFile_FailsWithNotExistAndCreatesNothing(t *testing.T) {
	// Catches: O_CREATE on an append, which would make a file that the state does not know.
	s, root := newSpool(t)
	rel := "live/lab/cucm1/CiscoCallManager/calllogs_1~g20261120T101500Z.txt"
	written, err := s.AppendLive(rel, strings.NewReader("x\n"), false)
	if !errors.Is(err, fs.ErrNotExist) || written != 0 {
		t.Fatalf("AppendLive = %d, %v; want 0 and a not-exist error", written, err)
	}
	if got := entries(t, root, "live"); len(got) != 0 {
		t.Fatalf("live/ holds %v, want nothing", got)
	}
}

func TestAppendLive_EmptySourceWithCreate_CreatesAnEmptyFile(t *testing.T) {
	// A first generation of a file without a complete line exists as an empty file. Catches: no
	// file, so that the next refresh finds a missing file and starts another generation.
	s, root := newSpool(t)
	rel := "live/lab/cucm1/CiscoCallManager/calllogs_1~g20261120T101500Z.txt"
	written, err := s.AppendLive(rel, strings.NewReader(""), true)
	if err != nil || written != 0 {
		t.Fatalf("AppendLive = %d, %v; want 0, nil", written, err)
	}
	info, err := os.Stat(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil || info.Size() != 0 {
		t.Fatalf("file: %v, %v; want an empty file", info, err)
	}
}

// brokenSource delivers its text and then fails with err.
type brokenSource struct {
	data string
	err  error
}

func (f *brokenSource) Read(p []byte) (int, error) {
	if f.data == "" {
		return 0, f.err
	}
	n := copy(p, f.data)
	f.data = f.data[n:]
	return n, nil
}

func TestAppendLive_SourceFailsHalfWay_ReturnsTheBytesWrittenAndTheError(t *testing.T) {
	// "It returns the number of bytes written, also on error." Catches: a count of 0 on error (the
	// caller could not tell that the file holds 4 bytes), and a swallowed error.
	s, root := newSpool(t)
	rel := "live/lab/cucm1/CiscoCallManager/calllogs_1~g20261120T101500Z.txt"
	cause := errors.New("connection reset")
	written, err := s.AppendLive(rel, &brokenSource{data: "abcd", err: cause}, true)
	if !errors.Is(err, cause) || written != 4 {
		t.Fatalf("AppendLive = %d, %v; want 4 and the cause", written, err)
	}
	data, _ := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if string(data) != "abcd" {
		t.Fatalf("file = %q, want the 4 bytes that were written", data)
	}
}

func TestLiveOperations_PathOutsideTheLiveArea_AreRefused(t *testing.T) {
	// Catches: a live operation that reaches logs/ or the temporary area (RemoveLive on the wrong
	// area would delete a file that the Agent has not read), an escape with "..", an absolute path,
	// the bare area name, and a path that cleans to another area.
	s, root := newSpool(t)
	if err := os.MkdirAll(filepath.Join(root, "logs", "c1"), 0o770); err != nil {
		t.Fatal(err)
	}
	victim := filepath.Join(root, "logs", "c1", "victim.txt")
	if err := os.WriteFile(victim, []byte("unread\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	paths := map[string]string{
		"logs-area":          "logs/c1/victim.txt",
		"temp-area":          ".tmp/x",
		"parent":             "../live/x",
		"cleans-to-logs":     "live/../logs/c1/victim.txt",
		"absolute":           victim,
		"bare-live-folder":   "live",
		"empty":              "",
		"similar-area-name":  "live2/x",
		"upper-case-area":    "LIVE/x",
		"dot-prefix":         "./logs/c1/victim.txt",
		"live-escape-by-dot": "live/../../etc/passwd",
	}
	for name, rel := range paths {
		t.Run(name, func(t *testing.T) {
			if _, err := s.AppendLive(rel, strings.NewReader("x"), true); !errors.Is(err, spool.ErrOutsideRoot) {
				t.Errorf("AppendLive(create) err = %v, want ErrOutsideRoot", err)
			}
			if _, err := s.AppendLive(rel, strings.NewReader("x"), false); !errors.Is(err, spool.ErrOutsideRoot) {
				t.Errorf("AppendLive err = %v, want ErrOutsideRoot", err)
			}
			if _, err := s.LiveSize(rel); !errors.Is(err, spool.ErrOutsideRoot) {
				t.Errorf("LiveSize err = %v, want ErrOutsideRoot", err)
			}
			if err := s.RemoveLive(rel); !errors.Is(err, spool.ErrOutsideRoot) {
				t.Errorf("RemoveLive err = %v, want ErrOutsideRoot", err)
			}
		})
	}
	data, err := os.ReadFile(victim)
	if err != nil || string(data) != "unread\n" {
		t.Fatalf("the file in logs/ is %q, %v; it must be untouched", data, err)
	}
}

func TestAppendLive_FolderThatIsALinkOutOfTheRoot_IsRefusedAndWritesNothingOutside(t *testing.T) {
	// Catches: a producer that follows a link below live/ out of the data directory.
	s, root := newSpool(t)
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(root, "live", "lab")); err != nil {
		t.Fatal(err)
	}
	_, err := s.AppendLive("live/lab/cucm1/f~g20261120T101500Z.txt", strings.NewReader("x\n"), true)
	if err == nil || errors.Is(err, spool.ErrExists) {
		t.Fatalf("err = %v, want a refusal", err)
	}
	if found := entries(t, outside, "."); len(found) != 0 {
		t.Fatalf("something was written outside the root: %v", found)
	}
}

func TestLiveSize_ReturnsTheSizeAndNotExistForAMissingFile(t *testing.T) {
	// Catches: a size of a different file, 0 for a missing file (the refresh would take it for an
	// empty one instead of starting a new generation), and a missing wrap of fs.ErrNotExist.
	s, _ := newSpool(t)
	rel := "live/lab/cucm1/CiscoCallManager/calllogs_1~g20261120T101500Z.txt"
	if _, err := s.LiveSize(rel); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("LiveSize of a missing file: err = %v, want not exist", err)
	}
	if _, err := s.AppendLive(rel, strings.NewReader("12345\n"), true); err != nil {
		t.Fatal(err)
	}
	if size, err := s.LiveSize(rel); err != nil || size != 6 {
		t.Fatalf("LiveSize = %d, %v; want 6", size, err)
	}
}

func TestRemoveLive_RemovesTheFileAndCountsAMissingOneAsRemoved(t *testing.T) {
	// Catches: a file that stays, an error for a file that is gone (the sweep would retry for
	// ever), and a removal of its neighbour.
	s, root := newSpool(t)
	keep := "live/lab/cucm1/CiscoCallManager/calllogs_2~g20261120T101500Z.txt"
	rel := "live/lab/cucm1/CiscoCallManager/calllogs_1~g20261120T101500Z.txt"
	for _, name := range []string{keep, rel} {
		if _, err := s.AppendLive(name, strings.NewReader("x\n"), true); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.RemoveLive(rel); err != nil {
		t.Fatalf("RemoveLive: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(rel))); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the file is still there: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(keep))); err != nil {
		t.Fatalf("the neighbour was removed: %v", err)
	}
	if err := s.RemoveLive(rel); err != nil {
		t.Fatalf("RemoveLive of a missing file = %v, want nil", err)
	}
}

func TestListLive_ReturnsRegularFilesInPathOrderWithTheirModificationTimes(t *testing.T) {
	// Catches: folders or links in the list, an order that is not by path, a missing time, and files
	// of logs/ in the list.
	s, root := newSpool(t)
	older, newer := at("2026-11-19T10:00:00Z"), at("2026-11-20T11:30:00Z")
	files := map[string]time.Time{
		"live/lab/cucm1/CiscoTomcat/catalina~g20261120T020512Z.out":            older,
		"live/lab/cucm1/CiscoCallManager/calllogs_1~g20261120T101500Z.txt":     newer,
		"live/lab/cucm1/CiscoTomcat/axl-tomcat/catalina~g20261120T020512Z.out": older,
	}
	for rel, modified := range files {
		if _, err := s.AppendLive(rel, strings.NewReader("x\n"), true); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(filepath.Join(root, filepath.FromSlash(rel)), modified, modified); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("calllogs_1~g20261120T101500Z.txt",
		filepath.Join(root, "live", "lab", "cucm1", "CiscoCallManager", "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "logs", "other.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	got, err := s.ListLive()
	if err != nil {
		t.Fatal(err)
	}
	want := []spool.LiveFile{
		{RelPath: "live/lab/cucm1/CiscoCallManager/calllogs_1~g20261120T101500Z.txt", Modified: newer},
		{RelPath: "live/lab/cucm1/CiscoTomcat/axl-tomcat/catalina~g20261120T020512Z.out", Modified: older},
		{RelPath: "live/lab/cucm1/CiscoTomcat/catalina~g20261120T020512Z.out", Modified: older},
	}
	if len(got) != len(want) {
		t.Fatalf("ListLive = %+v, want %d files", got, len(want))
	}
	for index := range want {
		if filepath.ToSlash(got[index].RelPath) != want[index].RelPath || !got[index].Modified.Equal(want[index].Modified) {
			t.Fatalf("entry %d = %+v, want %+v", index, got[index], want[index])
		}
	}
}

func TestListLive_NoFiles_ReturnsNothing(t *testing.T) {
	// Catches: an error or a phantom entry for an empty live/ folder.
	s, _ := newSpool(t)
	got, err := s.ListLive()
	if err != nil || len(got) != 0 {
		t.Fatalf("ListLive = %v, %v; want nothing", got, err)
	}
}

func TestNew_LiveArea_HasMode0770AlsoWhenItExistsWithAnotherMode(t *testing.T) {
	// spool.New creates live/ with mode 0770. A folder that exists with 0755 is corrected,
	// because a reader in group 65532 needs it. Catches: a live/ that is missing, created with the
	// umask mode, or left at 0755.
	fresh := t.TempDir()
	if _, err := spool.New(fresh); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(filepath.Join(fresh, "live")); err != nil || !info.IsDir() || info.Mode().Perm() != 0o770 {
		t.Fatalf("live/: %v, %v; want a folder with mode 0770", info, err)
	}
	existing := t.TempDir()
	if err := os.Mkdir(filepath.Join(existing, "live"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(existing, "live"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := spool.New(existing); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(filepath.Join(existing, "live")); err != nil || info.Mode().Perm() != 0o770 {
		t.Fatalf("existing live/: %v, %v; want mode 0770", info, err)
	}
}
