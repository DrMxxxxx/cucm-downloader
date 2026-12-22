package cucm

import (
	"context"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"time"
)

// errNotMultipart marks a response that is not the expected multipart shape.
var errNotMultipart = errors.New("the answer is not multipart")

// errNoFilePart marks a well-formed multipart answer that ends before the file part.
var errNoFilePart = errors.New("the answer holds no file part")

// GetOneFile downloads one file from the node that holds it. The answer is multipart: the first
// part is the SOAP envelope and the second one the file. Only the file part is returned, so that
// the caller pulls it with constant memory.
//
// node and absolutePath select the file. The stream aborts after StallTimeout without data, counted
// from the first byte of the body on, and after DownloadTimeout in total. Its read errors wrap
// ErrUnavailable or are the context's own error.
//
// It returns the file stream, which the caller must close.
func (c *Client) GetOneFile(ctx context.Context, node, absolutePath string) (io.ReadCloser, error) {
	host, err := c.address(node)
	if err != nil {
		return nil, err
	}
	body := render(opGetOneFile.name, requestData{Namespace: sxmlNamespace, FileName: absolutePath})
	// The watchdog cancels with errStalled as the cause, and the download timeout sits below it.
	causeCtx, cancelCause := context.WithCancelCause(ctx)
	downloadCtx, cancelTimeout := context.WithTimeout(causeCtx, c.limits.DownloadTimeout)
	cancel := func() {
		cancelTimeout()
		cancelCause(nil)
	}
	response, err := c.send(downloadCtx, ctx, opGetOneFile, host, pathFileService, body)
	if err != nil {
		cancel()
		return nil, err
	}
	dog := newWatchdog(downloadCtx, c.limits.StallTimeout, cancelCause)
	stream, err := c.openFilePart(ctx, response, dog, cancel, absolutePath)
	if err != nil {
		cancel()
		return nil, err
	}
	return stream, nil
}

// openFilePart positions the response at the file part. On error it closes the response. The
// watchdog is armed from the first byte of the body on, so that a node that goes silent right after
// the headers cannot hold the download until DownloadTimeout. subject is the requested file.
func (c *Client) openFilePart(parent context.Context, response *http.Response, dog *watchdog, cancel context.CancelFunc, subject string) (io.ReadCloser, error) {
	operation := opGetOneFile.name
	if response.StatusCode != http.StatusOK {
		defer response.Body.Close()
		return nil, statusError(operation, response, subject)
	}
	watched := &watchedReader{source: response.Body, dog: dog}
	part, err := filePart(response.Header.Get("Content-Type"), watched)
	if err != nil {
		_ = response.Body.Close()
		if errors.Is(err, errNotMultipart) || errors.Is(err, errNoFilePart) {
			return nil, failCause(ErrProtocol, operation, err)
		}
		return nil, dog.translate(parent, err)
	}
	return &fileStream{part: part, body: response.Body, cancel: cancel, parent: parent, dog: dog}, nil
}

// filePart skips the envelope part and returns the file part. The raw part reader keeps the bytes
// unchanged, whatever transfer encoding the part header names.
func filePart(contentType string, body io.Reader) (io.Reader, error) {
	boundary, found := multipartBoundary(contentType)
	if !found {
		return nil, errNotMultipart
	}
	reader := multipart.NewReader(body, boundary)
	if _, err := reader.NextRawPart(); err != nil {
		return nil, partError(err)
	}
	part, err := reader.NextRawPart()
	if err != nil {
		return nil, partError(err)
	}
	return part, nil
}

// partError tells a complete answer without the file part from a broken transfer. The multipart
// reader returns io.EOF itself only after the closing boundary. A truncated stream gives a wrapped
// error, which stays a transfer error.
func partError(err error) error {
	if err == io.EOF { //nolint:errorlint // only the bare io.EOF marks the closing boundary
		return errNoFilePart
	}
	return err
}

// watchdog aborts a download that delivers no data for the stall timeout. It runs only while a read
// waits for the node, so a slow consumer never counts as a stall.
type watchdog struct {
	timer  *time.Timer
	stall  time.Duration
	ctx    context.Context
	cancel context.CancelCauseFunc
}

// errStalled is the cause the watchdog gives to the download context.
var errStalled = errors.New("no data within the stall timeout")

// newWatchdog returns a stopped watchdog. cancel must cancel ctx.
func newWatchdog(ctx context.Context, stall time.Duration, cancel context.CancelCauseFunc) *watchdog {
	dog := &watchdog{stall: stall, ctx: ctx, cancel: cancel}
	dog.timer = time.AfterFunc(stall, dog.trip)
	dog.timer.Stop()
	return dog
}

func (d *watchdog) trip() {
	d.cancel(errStalled)
}

// translate turns a read error into the error the caller sees.
func (d *watchdog) translate(parent context.Context, err error) error {
	operation := opGetOneFile.name
	if errors.Is(context.Cause(d.ctx), errStalled) {
		return fail(ErrUnavailable, operation, errStalled.Error())
	}
	return networkError(parent, operation, err)
}

// watchedReader arms the watchdog around every read of the underlying body.
type watchedReader struct {
	source io.Reader
	dog    *watchdog
}

// Read implements io.Reader.
func (r *watchedReader) Read(p []byte) (int, error) {
	r.dog.timer.Reset(r.dog.stall)
	n, err := r.source.Read(p)
	r.dog.timer.Stop()
	return n, err
}

// fileStream is the file part of the answer.
type fileStream struct {
	part   io.Reader
	body   io.Closer
	cancel context.CancelFunc
	parent context.Context
	dog    *watchdog
}

// Read implements io.Reader.
func (s *fileStream) Read(p []byte) (int, error) {
	n, err := s.part.Read(p)
	if err == nil || errors.Is(err, io.EOF) {
		return n, err
	}
	return n, s.dog.translate(s.parent, err)
}

// Close implements io.Closer. It aborts a transfer that is still running.
func (s *fileStream) Close() error {
	s.dog.timer.Stop()
	s.cancel()
	return s.body.Close()
}
