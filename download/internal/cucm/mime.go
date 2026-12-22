package cucm

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"strings"
)

const mediaTypeMultipartPrefix = "multipart/"

// errMultipartWithoutBoundary marks a multipart answer whose Content-Type names no boundary.
var errMultipartWithoutBoundary = errors.New("the multipart answer names no boundary")

// errNoEnvelopePart marks a multipart answer without any part.
var errNoEnvelopePart = errors.New("the multipart answer holds no part")

// parseMultipartType tells whether a Content-Type is multipart and returns its boundary, which is ""
// if there is none. A Content-Type that cannot be parsed counts as not multipart.
func parseMultipartType(contentType string) (isMultipart bool, boundary string) {
	mediaType, params, err := mime.ParseMediaType(contentType)
	if err != nil || !strings.HasPrefix(mediaType, mediaTypeMultipartPrefix) {
		return false, ""
	}
	return true, params["boundary"]
}

// multipartBoundary returns the boundary of a multipart Content-Type. It is the one place that parses
// such a header. Axis1 and Axis2 differ in the parameters around the boundary, which is quoted in
// the Axis1 header and follows a tab there.
//
// It returns false for any other media type and for a multipart one without a boundary.
func multipartBoundary(contentType string) (string, bool) {
	isMultipart, boundary := parseMultipartType(contentType)
	return boundary, isMultipart && boundary != ""
}

// envelopeReader returns a reader of the SOAP envelope of an answer. The Log Collection service
// wraps its answers and faults in multipart/related (XOP), while other answers are plain XML.
//
// contentType is the header of the answer and body its stream. A multipart answer yields its first
// part, which RFC 2387 names as the root when the start parameter is missing, and both real servers
// put the envelope first. Any other media type returns body itself. A multipart answer without a
// boundary or without a part is an error, and so is a read error of the part, which says that the
// answer is broken.
func envelopeReader(contentType string, body io.Reader) (io.Reader, error) {
	isMultipart, boundary := parseMultipartType(contentType)
	if !isMultipart {
		return body, nil
	}
	if boundary == "" {
		return nil, errMultipartWithoutBoundary
	}
	part, err := multipart.NewReader(body, boundary).NextRawPart()
	if errors.Is(err, io.EOF) {
		return nil, errNoEnvelopePart
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errBrokenMultipart, err)
	}
	return brokenPartReader{part: part}, nil
}

// errBrokenMultipart prefixes the errors of a multipart answer that cannot be read.
var errBrokenMultipart = errors.New("the multipart answer is broken")

// brokenPartReader names a read error of the part, but passes the end of the part on.
type brokenPartReader struct {
	part io.Reader
}

func (r brokenPartReader) Read(p []byte) (int, error) {
	n, err := r.part.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		err = fmt.Errorf("%w: %w", errBrokenMultipart, err)
	}
	return n, err
}

// soapEnvelope returns the SOAP envelope of a complete answer, with the rules of envelopeReader.
// It serves faults, which are small.
func soapEnvelope(contentType string, body []byte) ([]byte, error) {
	envelope, err := envelopeReader(contentType, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(envelope)
	if err != nil {
		return nil, err
	}
	return data, nil
}
