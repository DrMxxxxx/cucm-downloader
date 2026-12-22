package cucm_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
)

// The stall watchdog is tested under synctest in watchdog_internal_test.go. The tests here that
// still wait use real timers of tens of milliseconds, and every wait is bounded by the timeout
// under test.

const (
	stall    = 150 * time.Millisecond
	generous = 20 * time.Second
)

func stallLimits() cucm.Limits {
	limits := testLimits()
	limits.StallTimeout = stall
	limits.DownloadTimeout = time.Hour
	return limits
}

// fileAnswerHandler sends the headers and as much of the multipart body as the script says, then
// calls after.
func fileAnswerHandler(prefix string, after func(w http.ResponseWriter, r *http.Request)) func(http.ResponseWriter, *http.Request, int, []byte) {
	return func(w http.ResponseWriter, r *http.Request, _ int, _ []byte) {
		w.Header().Set("Content-Type", multipartType)
		w.WriteHeader(http.StatusOK)
		if prefix != "" {
			_, _ = io.WriteString(w, prefix)
		}
		flush(w)
		after(w, r)
	}
}

func waitForHangUp(server *probeServer, r *http.Request) {
	select {
	case <-r.Context().Done():
	case <-server.release:
	}
}

func TestGetOneFile_ConnectionDropsMidBody_IsAnErrorNotAnEOF(t *testing.T) {
	// Catches: a transfer that breaks halfway and reads as a short file with a clean EOF. The size
	// check would catch it later, but the error kind matters: a broken transfer is not a file
	// error and must not count an attempt.
	server := newProbeServer(t, fileAnswerHandler(envelopePart+filePartHead+"partial", func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}))
	stream, err := server.client(t, stallLimits()).GetOneFile(ctx, publisherNode, "/a.gz")
	if err != nil {
		t.Fatal(err)
	}
	data, err := readAll(t, stream)
	if string(data) != "partial" {
		t.Fatalf("read %q, want the bytes before the drop", data)
	}
	onlyKind(t, err, cucm.ErrUnavailable)
}

func TestGetOneFile_AnswerWithoutFilePart_IsErrProtocol(t *testing.T) {
	// Catches: a well-formed multipart answer that holds only the envelope, which says the answer
	// has the wrong shape. Mapped to ErrUnavailable it would never count an attempt, so a node that
	// always answers like this would be retried for ever and the file never become lost.
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		w.Header().Set("Content-Type", multipartType)
		_, _ = io.WriteString(w, envelopePart+"--"+boundary+"--\r\n")
	})
	stream, err := server.client(t, testLimits()).GetOneFile(ctx, publisherNode, "/a.gz")
	if err == nil {
		_ = stream.Close()
		t.Fatal("GetOneFile returned a stream without a file part")
	}
	onlyKind(t, err, cucm.ErrProtocol)
}

func TestGetOneFile_AnswerThatIsNotMultipart_IsErrProtocol(t *testing.T) {
	// Catches: a plain XML answer, a multipart type without boundary, and an unparsable content
	// type that are all taken for a file.
	for name, contentType := range map[string]string{
		"xml":                   "text/xml",
		"multipart-no-boundary": "multipart/related",
		"garbage-type":          "%%%",
		"no-type":               "",
	} {
		t.Run(name, func(t *testing.T) {
			server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
				if contentType != "" {
					w.Header().Set("Content-Type", contentType)
				} else {
					w.Header()["Content-Type"] = nil
				}
				_, _ = io.WriteString(w, "<x/>")
			})
			stream, err := server.client(t, testLimits()).GetOneFile(ctx, publisherNode, "/a.gz")
			if err == nil {
				_ = stream.Close()
				t.Fatal("GetOneFile returned a stream")
			}
			onlyKind(t, err, cucm.ErrProtocol)
		})
	}
}

func TestGetOneFile_DownloadTimeout_EndsASteadyStreamAsErrUnavailable(t *testing.T) {
	// Catches: no total limit for a stream that never stalls but never ends, and a timeout that is
	// reported as a cancellation. The stall timeout is long, the total one 200 ms.
	server := newProbeServer(t, fileAnswerHandler(envelopePart+filePartHead, func(w http.ResponseWriter, r *http.Request) {
		for r.Context().Err() == nil {
			if _, err := io.WriteString(w, "x"); err != nil {
				return
			}
			flush(w)
			time.Sleep(10 * time.Millisecond)
		}
	}))
	limits := testLimits()
	limits.DownloadTimeout = 200 * time.Millisecond
	stream, err := server.client(t, limits).GetOneFile(ctx, publisherNode, "/a.gz")
	if err != nil {
		t.Fatal(err)
	}
	_, err = readAll(t, stream)
	onlyKind(t, err, cucm.ErrUnavailable)
	if errors.Is(err, context.Canceled) {
		t.Fatalf("a timeout must not look like a cancellation: %v", err)
	}
}

func TestGetOneFile_CancelMidStream_ReadReturnsTheContextError(t *testing.T) {
	// Catches: a shutdown during a transfer that is reported as a node failure, which would defer
	// the file and hold the node although nothing is wrong.
	var server *probeServer
	server = newProbeServer(t, fileAnswerHandler(envelopePart+filePartHead+"ABC",
		func(_ http.ResponseWriter, r *http.Request) { waitForHangUp(server, r) }))
	parent, cancel := context.WithCancel(ctx)
	limits := testLimits()
	stream, err := server.client(t, limits).GetOneFile(parent, publisherNode, "/a.gz")
	if err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 3)
	if _, err := io.ReadFull(stream, buffer); err != nil {
		t.Fatal(err)
	}
	cancel()
	_, err = readAll(t, stream)
	if !errors.Is(err, context.Canceled) || errors.Is(err, cucm.ErrUnavailable) {
		t.Fatalf("err = %v, want context.Canceled only", err)
	}
}

func TestGetOneFile_Close_AbortsATransferThatIsStillRunning(t *testing.T) {
	// Catches: Close that leaves the connection busy, so that a rejected file (for example one that
	// is too large) keeps downloading to the end in the background.
	hungUp := make(chan struct{})
	server := newProbeServer(t, fileAnswerHandler(envelopePart+filePartHead+"ABC", func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		close(hungUp)
	}))
	stream, err := server.client(t, testLimits()).GetOneFile(ctx, publisherNode, "/a.gz")
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-hungUp:
	case <-time.After(generous):
		t.Fatal("the server never saw the client hang up")
	}
}
