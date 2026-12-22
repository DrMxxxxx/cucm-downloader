package spool_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

// Buffer contract 6, section 2.2: a name that the producer still records with other content is not
// used again, even if a reader deleted the file there. Put asks the callback PathTaken for each
// candidate name, in the order plain name, ~sha8, ~sha16, ~sha64, before it touches the disk. The
// SHA-256 values are the constants of spool_test.go (computed by hand with a standard tool), never
// computed by the spool.

// asked is one call of the PathTaken callback.
type asked struct{ rel, sha string }

// taken builds a callback that reports the listed paths as taken and records every call.
func taken(calls *[]asked, paths ...string) func(string, string) (bool, error) {
	return func(rel, sha string) (bool, error) {
		*calls = append(*calls, asked{rel, sha})
		for _, path := range paths {
			if rel == path {
				return true, nil
			}
		}
		return false, nil
	}
}

func withPathTaken(o spool.PutOptions, f func(string, string) (bool, error)) spool.PutOptions {
	o.PathTaken = f
	return o
}

func putSecond(t *testing.T, s *spool.Spool, o spool.PutOptions) (spool.Stored, error) {
	t.Helper()
	return s.Put(ref("f.txt"), strings.NewReader(second), o)
}

func TestPut_PathTakenReportsThePlainName_StoresUnderTheSha8Name(t *testing.T) {
	// secondSha begins with ebfa0159. The plain name is free on the disk, but the state records
	// other content there, so the file goes to f~ebfa0159.txt and the plain name stays unused.
	// Catches: a callback that is ignored (the name of a deleted file used again for other content,
	// which breaks the path identity of the reader), and a plain name that is created anyway.
	s, root := newSpool(t)
	var calls []asked
	plainPath := dayDir + "/f.txt"
	stored, err := putSecond(t, s, withPathTaken(plain(int64(len(second))), taken(&calls, plainPath)))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	want := dayDir + "/f~ebfa0159.txt"
	if stored.RelPath != want || stored.Reused || stored.SHA256 != secondSha {
		t.Fatalf("Stored = %+v, want path %s", stored, want)
	}
	if got := readFile(t, root, want); got != second {
		t.Fatalf("file = %q, want %q", got, second)
	}
	if exists(root, plainPath) {
		t.Fatal("the plain name was created although it was reported as taken")
	}
	wantCalls := []asked{{plainPath, secondSha}, {want, secondSha}}
	if len(calls) != 2 || calls[0] != wantCalls[0] || calls[1] != wantCalls[1] {
		t.Fatalf("callback calls = %v, want %v", calls, wantCalls)
	}
}

func TestPut_PathTakenReportsPlainAndSha8_StoresUnderTheSha16Name(t *testing.T) {
	// Catches: a loop that stops after the first suffix, and a sha16 name of the wrong length.
	s, _ := newSpool(t)
	var calls []asked
	stored, err := putSecond(t, s, withPathTaken(plain(int64(len(second))),
		taken(&calls, dayDir+"/f.txt", dayDir+"/f~ebfa0159.txt")))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if want := dayDir + "/f~" + secondSha[:16] + ".txt"; stored.RelPath != want {
		t.Fatalf("RelPath = %s, want %s", stored.RelPath, want)
	}
	if len(calls) != 3 {
		t.Fatalf("callback calls = %v, want three", calls)
	}
}

func TestPut_PathTakenReportsThreeNames_StoresUnderTheFullHashName(t *testing.T) {
	// The 64-digit name has 1 + 1 + 64 + 4 = 70 bytes here, far below the 255-byte limit.
	s, _ := newSpool(t)
	var calls []asked
	stored, err := putSecond(t, s, withPathTaken(plain(int64(len(second))),
		taken(&calls, dayDir+"/f.txt", dayDir+"/f~ebfa0159.txt", dayDir+"/f~"+secondSha[:16]+".txt")))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if want := dayDir + "/f~" + secondSha + ".txt"; stored.RelPath != want {
		t.Fatalf("RelPath = %s, want %s", stored.RelPath, want)
	}
}

func TestPut_PathTakenReportsEveryName_FailsWithNoFreeNameAndLeavesNothing(t *testing.T) {
	// Catches: a fifth name that is invented, an overwrite of a taken name, and a temporary file that
	// stays when no name is free.
	s, root := newSpool(t)
	var calls []asked
	_, err := putSecond(t, s, withPathTaken(plain(int64(len(second))), taken(&calls,
		dayDir+"/f.txt", dayDir+"/f~ebfa0159.txt", dayDir+"/f~"+secondSha[:16]+".txt", dayDir+"/f~"+secondSha+".txt")))
	if err == nil || !strings.Contains(err.Error(), "no free name") {
		t.Fatalf("err = %v, want an error that says no free name", err)
	}
	if len(calls) != 4 {
		t.Fatalf("callback calls = %d, want 4 (one per candidate)", len(calls))
	}
	assertNothingVisible(t, root)
	if got := entries(t, root, "logs"); len(got) != 0 {
		t.Fatalf("logs/ holds %v, want nothing", got)
	}
}

func TestPut_PathTakenFalseAndIdenticalBytesOnTheDisk_ReusesTheFile(t *testing.T) {
	// The state does not record other content, and the disk holds the same bytes: reuse as before.
	// Catches: a Reused that is lost, and a second copy under a suffix name.
	s, root := newSpool(t)
	one := mustPut(t, s, "f.txt", first)
	var calls []asked
	again, err := s.Put(ref("f.txt"), strings.NewReader(first), withPathTaken(plain(int64(len(first))), taken(&calls)))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if again.RelPath != one.RelPath || !again.Reused {
		t.Fatalf("Stored = %+v, want a reuse of %s", again, one.RelPath)
	}
	if len(calls) != 1 || calls[0] != (asked{dayDir + "/f.txt", firstSha}) {
		t.Fatalf("callback calls = %v, want one call for the plain name", calls)
	}
	if got := entries(t, root, dayDir); len(got) != 1 {
		t.Fatalf("day folder holds %v, want only one file", got)
	}
}

func TestPut_PathTakenFalseAndTheFileIsGone_LinksTheSameBytesToThePathAgain(t *testing.T) {
	// A reader deleted the file, and the state records the same bytes for this path. The same bytes
	// may use the path again (section 2.2 of the buffer contract). Catches: a callback that is
	// asked with the wrong hash, so that the state says taken for the same bytes, and a missing
	// relink.
	s, root := newSpool(t)
	one := mustPut(t, s, "f.txt", first)
	if err := os.Remove(filepath.Join(root, one.RelPath)); err != nil {
		t.Fatal(err)
	}
	record := map[string]string{one.RelPath: firstSha}
	again, err := s.Put(ref("f.txt"), strings.NewReader(first), withPathTaken(plain(int64(len(first))),
		func(rel, sha string) (bool, error) { other, known := record[rel]; return known && other != sha, nil }))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if again.RelPath != one.RelPath || again.Reused {
		t.Fatalf("Stored = %+v, want the plain path again, not reused (the file was gone)", again)
	}
	if got := readFile(t, root, again.RelPath); got != first {
		t.Fatalf("file = %q, want %q", got, first)
	}
}

func TestPut_PathTakenFalseButTheDiskHoldsOtherContent_TheDiskStillDecides(t *testing.T) {
	// The callback knows nothing about the plain name, but a file with other bytes lies there. The
	// disk check stays: the new file goes to the sha8 name and the old one is not changed. Catches: a
	// change that replaces the disk check by the callback (an overwrite or a failed Put).
	s, root := newSpool(t)
	one := mustPut(t, s, "f.txt", first)
	var calls []asked
	stored, err := putSecond(t, s, withPathTaken(plain(int64(len(second))), taken(&calls)))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if want := dayDir + "/f~ebfa0159.txt"; stored.RelPath != want || stored.Reused {
		t.Fatalf("Stored = %+v, want %s", stored, want)
	}
	if got := readFile(t, root, one.RelPath); got != first {
		t.Fatalf("the first file was changed to %q", got)
	}
	if len(calls) != 2 {
		t.Fatalf("callback calls = %v, want one per candidate that was tried", calls)
	}
}

func TestPut_PathTakenFails_ReturnsTheErrorAndLeavesNothingVisible(t *testing.T) {
	// The state cannot be read. The file is not stored under a name that might hold other content,
	// and nothing stays in logs/ or .tmp/. The error comes back wrapped, so the caller can classify
	// it. The failure comes at the first and at the second candidate. Catches: an error that is
	// swallowed (the file stored under a name that was not checked), an error that loses its cause,
	// a temporary file left behind, and a name that is placed before the error.
	errState := errors.New("state down")
	cases := map[string]func(calls *int) func(string, string) (bool, error){
		"first-candidate": func(calls *int) func(string, string) (bool, error) {
			return func(string, string) (bool, error) { *calls++; return false, errState }
		},
		"second-candidate": func(calls *int) func(string, string) (bool, error) {
			return func(rel, _ string) (bool, error) {
				*calls++
				if rel == dayDir+"/f.txt" {
					return true, nil
				}
				return false, errState
			}
		},
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			s, root := newSpool(t)
			calls := 0
			stored, err := putSecond(t, s, withPathTaken(plain(int64(len(second))), build(&calls)))
			if !errors.Is(err, errState) {
				t.Fatalf("err = %v, want it to wrap the callback error", err)
			}
			if stored != (spool.Stored{}) {
				t.Fatalf("Stored = %+v, want the zero value with an error", stored)
			}
			assertNothingVisible(t, root)
			if got := entries(t, root, "logs"); len(got) != 0 {
				t.Fatalf("logs/ holds %v, want nothing, not even a folder", got)
			}
		})
	}
}

func TestPut_PathTakenFailsOnAGzipFile_LeavesNothingVisible(t *testing.T) {
	// The same rule for a decoded file. Catches: a decode path that places before it asks.
	errState := errors.New("state down")
	s, root := newSpool(t)
	packed := pack(t, second)
	_, err := s.Put(ref("f.txt.gz"), strings.NewReader(string(packed)),
		withPathTaken(gzipped(int64(len(packed))), func(string, string) (bool, error) { return false, errState }))
	if !errors.Is(err, errState) {
		t.Fatalf("err = %v, want the callback error", err)
	}
	assertNothingVisible(t, root)
}

func TestPut_NilPathTaken_BehavesAsBefore(t *testing.T) {
	// Capture and Stage pass no callback. Catches: a nil callback that is called (a panic) or that
	// changes the names: the second version still gets f~ebfa0159.txt because the disk holds the first.
	s, root := newSpool(t)
	one := mustPut(t, s, "f.txt", first)
	two, err := putSecond(t, s, plain(int64(len(second))))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if one.RelPath != dayDir+"/f.txt" || two.RelPath != dayDir+"/f~ebfa0159.txt" {
		t.Fatalf("paths = %s and %s", one.RelPath, two.RelPath)
	}
	if got := readFile(t, root, two.RelPath); got != second {
		t.Fatalf("file = %q", got)
	}
}

func TestPut_PathTakenOnAGzipFile_GetsTheHashOfTheDecodedBytes(t *testing.T) {
	// The state records the hash of the stored (decoded) bytes, so the callback must get that one, not
	// the hash of the gzip source. Catches: a hash over the source (the same bytes would look like
	// other content, so a relink would never happen).
	s, _ := newSpool(t)
	packed := pack(t, second)
	var calls []asked
	stored, err := s.Put(ref("f.txt.gz"), strings.NewReader(string(packed)),
		withPathTaken(gzipped(int64(len(packed))), taken(&calls, dayDir+"/f.txt")))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if want := dayDir + "/f~ebfa0159.txt"; stored.RelPath != want {
		t.Fatalf("RelPath = %s, want %s", stored.RelPath, want)
	}
	if len(calls) != 2 || calls[0] != (asked{dayDir + "/f.txt", secondSha}) || calls[1].sha != secondSha {
		t.Fatalf("callback calls = %v, want the hash of the decoded bytes (%s)", calls, secondSha)
	}
}

func TestPut_PathTakenOnAStampedFile_GetsTheStampedPath(t *testing.T) {
	// The callback sees the path in the format of Stored.RelPath, with the stamp that the head gives
	// (B1: head at 08:50:30.400 +00:00 on 2019/03/14). Catches: a callback that gets the name before
	// the stamp (the state would look up another path than the one that is stored).
	s, _ := newSpool(t)
	content := head("08:50:30.400", "+00:00", "2019/03/14") + fileBody
	var calls []asked
	_, err := s.Put(contractRef("Cisco SDL Trace", "SDL001_100_000359.txt"), strings.NewReader(content),
		withPathTaken(plain(int64(len(content))), taken(&calls)))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	want := asked{contractSDLDir + "SDL001_100_000359~h20190314T085030400+0000.txt", sumOf([]byte(content))}
	if len(calls) != 1 || calls[0] != want {
		t.Fatalf("callback calls = %v, want [%v]", calls, want)
	}
}

func TestPut_PathTakenAfterThePlacement_IsNotAskedAgain(t *testing.T) {
	// One call for the candidate that was placed, none after it. Catches: a second lookup that
	// doubles the database work of every download.
	s, _ := newSpool(t)
	var calls []asked
	if _, err := putSecond(t, s, withPathTaken(plain(int64(len(second))), taken(&calls))); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if len(calls) != 1 {
		t.Fatalf("callback calls = %v, want exactly one", calls)
	}
}
