package cucmfake_test

import (
	"bytes"
	"compress/gzip"
	"io"
	"testing"
)

const (
	growingPath = auditDir + "growing.log"
	closedPath  = auditDir + "growing.log.gz"
)

// unpack returns the decoded text of gzip bytes.
func unpack(t *testing.T, packed string) string {
	t.Helper()
	reader, err := gzip.NewReader(bytes.NewReader([]byte(packed)))
	if err != nil {
		t.Fatalf("the served bytes are not gzip: %v", err)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestAppend_AddsToTheEndKeepsTheDateAndChangesTheListedSize(t *testing.T) {
	// Decision 7: Append keeps modifiedDate, so a client sees the change through the size only.
	// versions() fails if the listed size differs from the delivered bytes. Catches: a date that
	// changes, content that is replaced instead of extended, a listed size that stays, appends that do
	// not accumulate, and a change to another file.
	other := rotationFile(auditDir+"other.log", "dO", "other\n")
	fake := newRotationFake(t, rotationFile(growingPath, "d1", "one\n"), other)
	fake.Append(growingPath, []byte("two\n"))
	want := map[string]version{
		growingPath:            versionOf(growingPath, "d1", "one\ntwo\n"),
		auditDir + "other.log": versionOf(auditDir+"other.log", "dO", "other\n"),
	}
	if got := versions(t, fake, auditService); len(got) != 2 || got[growingPath] != want[growingPath] || got[auditDir+"other.log"] != want[auditDir+"other.log"] {
		t.Fatalf("after one Append: %+v\nwant %+v", got, want)
	}
	fake.Append(growingPath, []byte("three\n"))
	if got := versions(t, fake, auditService)[growingPath]; got != versionOf(growingPath, "d1", "one\ntwo\nthree\n") {
		t.Fatalf("after two Appends: %+v", got)
	}
}

func TestAppend_DataOfTheCaller_IsCopied(t *testing.T) {
	// Catches: a fake that keeps the caller's slice, so that a later change of the buffer changes
	// what the node serves.
	fake := newRotationFake(t, rotationFile(growingPath, "d1", "one\n"))
	data := []byte("two\n")
	fake.Append(growingPath, data)
	copy(data, "XXXX")
	if got := versions(t, fake, auditService)[growingPath]; got.Content != "one\ntwo\n" {
		t.Fatalf("Content = %q, want the bytes as they were appended", got.Content)
	}
}

func TestAppend_NothingAppended_ChangesNothing(t *testing.T) {
	// Catches: an empty append that changes the date, the size or the content.
	fake := newRotationFake(t, rotationFile(growingPath, "d1", "one\n"))
	fake.Append(growingPath, nil)
	if got := versions(t, fake, auditService)[growingPath]; got != versionOf(growingPath, "d1", "one\n") {
		t.Fatalf("version = %+v", got)
	}
}

func TestCloseActive_DropsTheActiveFileAndServesItsContentGzippedUnderTheClosedPath(t *testing.T) {
	// CUCM closes a call log: the active file goes away and a closed file appears, with the same date
	// and the same content, packed. The listed size is that of the packed bytes (versions() checks
	// the delivered size). Catches: an active file that stays (a duplicate), content that is not
	// gzip, a name that is not the last element of the path, a lost date, and another service.
	fake := newRotationFake(t, rotationFile(growingPath, "d1", "one\ntwo\n"))
	fake.CloseActive(growingPath, closedPath)
	got := versions(t, fake, auditService)
	if len(got) != 1 {
		t.Fatalf("%d files listed after the close, want only the closed one: %+v", len(got), got)
	}
	closed, found := got[closedPath]
	if !found {
		t.Fatalf("the closed file is not listed: %+v", got)
	}
	if closed.Name != "growing.log.gz" || closed.Modified != "d1" {
		t.Fatalf("closed file = name %q modified %q, want growing.log.gz and d1", closed.Name, closed.Modified)
	}
	if text := unpack(t, closed.Content); text != "one\ntwo\n" {
		t.Fatalf("decoded content = %q", text)
	}
}
