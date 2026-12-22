package cucm

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// The stall watchdog and the request timeout run on timers, so these tests use a client whose
// transport is a function instead of a network, inside a synctest bubble. The clock is fake: a
// stall of 150 ms costs no real time, and the elapsed times are exact.

const (
	watchBoundary = "TESTBOUNDARY"
	watchType     = "multipart/related; boundary=" + watchBoundary
	watchEnvelope = "--" + watchBoundary + "\r\nContent-Type: application/xop+xml\r\n\r\n<envelope/>\r\n"
	watchFileHead = "--" + watchBoundary + "\r\nContent-Type: application/octet-stream\r\nContent-Transfer-Encoding: binary\r\n\r\n"
	watchFileEnd  = "\r\n--" + watchBoundary + "--\r\n"
	watchStall    = 150 * time.Millisecond
	watchNode     = "h1"
)

// funcTransport answers every request with fn.
type funcTransport func(*http.Request) (*http.Response, error)

func (f funcTransport) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

func watchClient(rt http.RoundTripper) *Client {
	limits := Limits{
		RequestTimeout: time.Hour, StallTimeout: watchStall, DownloadTimeout: time.Hour,
		MaxResponseBytes: 1 << 20, ASTInterval: time.Millisecond,
	}
	return &Client{
		publisher: watchNode, port: 443, limits: limits, http: &http.Client{Transport: rt}, pacer: newPacer(limits.ASTInterval),
	}
}

// pipeAnswer is a 200 multipart answer whose body is an in-memory pipe. Like a network body, the
// pipe ends with the error of the request context when that is cancelled. The writer side is returned.
func pipeAnswer(request *http.Request) (*http.Response, *io.PipeWriter) {
	reader, writer := io.Pipe()
	context.AfterFunc(request.Context(), func() { _ = reader.CloseWithError(request.Context().Err()) })
	return &http.Response{
		StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {watchType}}, Body: reader, Request: request,
	}, writer
}

func TestWatchdog_SilenceAfterTheHeaders_FailsAtTheStallTimeoutAsErrUnavailable(t *testing.T) {
	// Catches: a watchdog that starts only with the first body byte of the file part, so that a node
	// that sends headers and then nothing holds the download until DownloadTimeout (here one hour),
	// and a stall reported as a protocol error or as a cancellation.
	synctest.Test(t, func(t *testing.T) {
		client := watchClient(funcTransport(func(request *http.Request) (*http.Response, error) {
			response, _ := pipeAnswer(request)
			return response, nil
		}))
		started := time.Now()
		stream, err := client.GetOneFile(context.Background(), watchNode, "/a.gz")
		if err == nil {
			_ = stream.Close()
			t.Fatal("GetOneFile returned a stream although the node sent nothing")
		}
		want := ErrUnavailable.Error() + ": GetOneFile: no data within the stall timeout"
		if err.Error() != want || !errors.Is(err, ErrUnavailable) || errors.Is(err, ErrProtocol) || errors.Is(err, context.Canceled) {
			t.Fatalf("err = %q, want %q wrapping ErrUnavailable only", err, want)
		}
		if elapsed := time.Since(started); elapsed != watchStall {
			t.Fatalf("failed after %s, want %s", elapsed, watchStall)
		}
	})
}

func TestWatchdog_SilenceInTheEnvelopePart_FailsAtTheStallTimeout(t *testing.T) {
	// Catches: a watchdog that is not armed while the envelope part is skipped.
	synctest.Test(t, func(t *testing.T) {
		client := watchClient(funcTransport(func(request *http.Request) (*http.Response, error) {
			response, writer := pipeAnswer(request)
			go func() {
				_, _ = io.WriteString(writer, "--"+watchBoundary+"\r\nContent-Type: application/xop+xml\r\n\r\n<envel")
			}()
			return response, nil
		}))
		_, err := client.GetOneFile(context.Background(), watchNode, "/a.gz")
		if !errors.Is(err, ErrUnavailable) || errors.Is(err, ErrProtocol) {
			t.Fatalf("err = %v, want ErrUnavailable only", err)
		}
	})
}

func TestWatchdog_SilenceMidBody_ReadFailsAfterTheBytesThatArrived(t *testing.T) {
	// Catches: a stream that blocks for good once the node stops sending, a stall that ends as a
	// clean EOF (a truncated file would be stored as complete), and bytes already delivered being lost.
	synctest.Test(t, func(t *testing.T) {
		client := watchClient(funcTransport(func(request *http.Request) (*http.Response, error) {
			response, writer := pipeAnswer(request)
			go func() { _, _ = io.WriteString(writer, watchEnvelope+watchFileHead+"ABCDE") }()
			return response, nil
		}))
		stream, err := client.GetOneFile(context.Background(), watchNode, "/a.gz")
		if err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		data, err := io.ReadAll(stream)
		_ = stream.Close()
		if string(data) != "ABCDE" {
			t.Fatalf("read %q, want the 5 bytes that arrived", data)
		}
		if !errors.Is(err, ErrUnavailable) || errors.Is(err, io.EOF) || errors.Is(err, ErrProtocol) {
			t.Fatalf("err = %v, want ErrUnavailable and no EOF", err)
		}
		if elapsed := time.Since(started); elapsed != watchStall {
			t.Fatalf("the read failed after %s, want %s", elapsed, watchStall)
		}
	})
}

func TestWatchdog_SlowButSteadyStream_IsNotAStall(t *testing.T) {
	// Catches: a watchdog that measures the total time or fails to reset on every read. The stream
	// takes 8 * 40 ms, twice the stall timeout, with no gap longer than 40 ms.
	synctest.Test(t, func(t *testing.T) {
		client := watchClient(funcTransport(func(request *http.Request) (*http.Response, error) {
			response, writer := pipeAnswer(request)
			go func() {
				_, _ = io.WriteString(writer, watchEnvelope+watchFileHead)
				for range 8 {
					_, _ = io.WriteString(writer, "chunk-")
					time.Sleep(40 * time.Millisecond)
				}
				_, _ = io.WriteString(writer, watchFileEnd)
				_ = writer.Close()
			}()
			return response, nil
		}))
		stream, err := client.GetOneFile(context.Background(), watchNode, "/a.gz")
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(stream)
		_ = stream.Close()
		if err != nil || string(data) != strings.Repeat("chunk-", 8) {
			t.Fatalf("read %q, %v; want eight chunks and no error", data, err)
		}
	})
}

func TestWatchdog_SlowConsumer_IsNotAStall(t *testing.T) {
	// Catches: a watchdog that keeps running while the caller is busy (writing to disk, waiting for
	// a lock), which would cut a healthy transfer. The consumer waits twice the stall timeout
	// before it reads data that is already there.
	synctest.Test(t, func(t *testing.T) {
		client := watchClient(funcTransport(func(request *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {watchType}}, Request: request,
				Body: io.NopCloser(strings.NewReader(watchEnvelope + watchFileHead + "payload" + watchFileEnd)),
			}, nil
		}))
		stream, err := client.GetOneFile(context.Background(), watchNode, "/a.gz")
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * watchStall)
		data, err := io.ReadAll(stream)
		_ = stream.Close()
		if err != nil || string(data) != "payload" {
			t.Fatalf("read %q, %v; want payload and no error", data, err)
		}
	})
}

func TestWatchdog_CallerCancelsDuringSilence_IsTheContextErrorNotAStall(t *testing.T) {
	// Catches: a translate that reports every cancellation as a stall, which would hide a shutdown
	// of the caller behind ErrUnavailable. The caller cancels at half the stall timeout.
	synctest.Test(t, func(t *testing.T) {
		client := watchClient(funcTransport(func(request *http.Request) (*http.Response, error) {
			response, _ := pipeAnswer(request)
			return response, nil
		}))
		parent, cancel := context.WithCancel(context.Background())
		time.AfterFunc(watchStall/2, cancel)
		_, err := client.GetOneFile(parent, watchNode, "/a.gz")
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrUnavailable) {
			t.Fatalf("err = %v, want context.Canceled only", err)
		}
	})
}

func TestErrors_NoAnswerWithinRequestTimeout_IsErrUnavailableAndNotDeadlineExceeded(t *testing.T) {
	// Catches: a call without a time limit (a silent node blocks its worker for good), and a
	// request timeout that wraps the context's own DeadlineExceeded, which the callers read as the
	// end of their own deadline.
	synctest.Test(t, func(t *testing.T) {
		client := watchClient(funcTransport(func(request *http.Request) (*http.Response, error) {
			<-request.Context().Done()
			return nil, request.Context().Err()
		}))
		client.limits.RequestTimeout = 100 * time.Millisecond
		started := time.Now()
		_, err := client.ListNodes(context.Background(), "")
		if !errors.Is(err, ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want ErrUnavailable only", err)
		}
		if elapsed := time.Since(started); elapsed != 100*time.Millisecond {
			t.Fatalf("failed after %s, want 100ms", elapsed)
		}
	})
}
