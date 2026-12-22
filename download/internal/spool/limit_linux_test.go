//go:build linux

package spool_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

// childMarker tells the test binary that it is the child process in which RLIMIT_FSIZE may be lowered.
const childMarker = "SPOOL_TEST_FSIZE_CHILD"

// The limit RLIMIT_FSIZE is lowered for a whole process, and the test binary writes files of its own
// while a test runs: with -test.testlogfile (which go test sets when the result may be cached) the
// testing package buffers the names of all files the tests open and writes them to a file that is
// already larger than the lowered limit. A flush inside the window failed with "can't write
// testlog.txt: file too large" after the tests had passed. So the lowered limit applies to a child
// process of the test binary only. The child is started without -test.testlogfile and runs just this
// test; the parent checks that the child passed.
func TestPut_GzipChunkAboveTheLimit_IsRefusedBeforeAnyByteIsWrittenToTheTemporaryFile(t *testing.T) {
	// The limit is the first writer of the chain, so a chunk above MaxContentBytes reaches
	// neither the head capture nor the temporary file. The temporary file is deleted on every
	// failure, so the order is visible only through the disk: the process may write 512 bytes to a
	// file (RLIMIT_FSIZE, the signal ignored so that a write fails with EFBIG instead of killing the
	// test). The content is 4000 bytes in one decoded chunk and the limit is 100.
	// Catches: the limit moved behind the output (the 4000 byte write would fail first with a
	// write error, and the caller would see a disk error instead of ErrTooLarge, which logsync maps
	// to "lost, too_large"), and a limit that only counts after the bytes are written.
	if os.Getenv(childMarker) != "1" {
		name := "^" + t.Name() + "$"
		command := exec.Command(os.Args[0], "-test.run="+name, "-test.count=1", "-test.v")
		command.Env = append(os.Environ(), childMarker+"=1")
		output, err := command.CombinedOutput()
		if err != nil || !bytes.Contains(output, []byte("--- PASS: "+t.Name())) {
			t.Fatalf("child test process: err=%v\n%s", err, output)
		}
		return
	}
	var old syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &old); err != nil {
		t.Fatal(err)
	}
	signal.Ignore(syscall.SIGXFSZ)
	t.Cleanup(func() {
		if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &old); err != nil {
			t.Errorf("restore RLIMIT_FSIZE: %v", err)
		}
		signal.Reset(syscall.SIGXFSZ)
	})
	s, root := newSpool(t)
	probe := filepath.Join(t.TempDir(), "probe")
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: 512, Max: old.Max}); err != nil {
		t.Fatalf("environment: cannot lower RLIMIT_FSIZE: %v", err)
	}
	if err := os.WriteFile(probe, bytes.Repeat([]byte("x"), 4000), 0o600); err == nil {
		t.Fatal("environment: RLIMIT_FSIZE does not stop a write of 4000 bytes, the test cannot see the write order")
	}
	packed := pack(t, strings.Repeat("a", 4000))
	options := spool.PutOptions{Encoding: spool.EncodingGzip, ExpectedSourceSize: int64(len(packed)), MaxContentBytes: 100}
	_, err := s.Put(ref("big.txt.gz"), bytes.NewReader(packed), options)
	if !errors.Is(err, spool.ErrTooLarge) {
		t.Fatalf("err = %v, want ErrTooLarge: the limit must refuse the chunk before the file is written", err)
	}
	assertNothingVisible(t, root)
}
