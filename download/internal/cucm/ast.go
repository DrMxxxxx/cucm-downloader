package cucm

import (
	"context"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"unicode/utf8"
)

const (
	// pathAST is the RTMT interface of CUCM, which Cisco does not document. Its two queries are
	// fixed constants and never built from input.
	pathAST          = "/ast/ASTIsapi.dll"
	queryClusterInfo = "GetClusterInfoList"
	queryServiceInfo = "GetPreCannedInfo&Items=getServiceInfoRequest"

	operationClusterInfo = "GetClusterInfoList"
	operationServiceInfo = "getServiceInfoRequest"

	charsetUTF8   = "utf-8"
	charsetLatin1 = "iso-8859-1"
)

// isASTOperation reports whether operation is one of the AST operations above. Every new AST
// operation must be listed here, because forbiddenHint tells an AST 403 from an SXML one by it.
func isASTOperation(operation string) bool {
	return operation == operationClusterInfo || operation == operationServiceInfo
}

// ast runs one GET against the AST interface of host and streams the body as UTF-8 to decode. AST
// answers HTTP 200 also for errors, so decode must check the return codes. At most one request of
// the Client runs at a time, with ASTInterval between two starts.
//
// host is where the request goes, which is where the credentials go. operation names the call in
// errors, query is one of the fixed query constants, and decode reads the answer and returns
// classified errors, which ast passes on unchanged.
func (c *Client) ast(parent context.Context, host, operation, query string, decode func(io.Reader) error) error {
	release, err := c.pacer.acquire(parent)
	if err != nil {
		return fmt.Errorf("cucm: %s: %w", operation, err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(parent, c.limits.RequestTimeout)
	defer cancel()
	request, err := c.newRequest(ctx, http.MethodGet, c.endpoint(host, pathAST, query), nil)
	if err != nil {
		return fail(ErrProtocol, operation, "cannot build the request")
	}
	response, err := c.do(parent, operation, request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return statusError(operation, response, "")
	}
	answer := newLimitedBody(response.Body, c.limits.MaxResponseBytes)
	return readAnswer(parent, operation, answer, func(reader io.Reader) error {
		utf8Body, err := utf8Reader(response.Header.Get("Content-Type"), reader)
		if err != nil {
			return failCause(ErrProtocol, operation, err)
		}
		return decode(utf8Body)
	})
}

// utf8Reader decodes a body by the charset parameter of its Content-Type. A missing charset
// or utf-8 leaves the body as it is, and iso-8859-1 turns each byte into the rune of the same
// value. Any other charset is an error.
func utf8Reader(contentType string, body io.Reader) (io.Reader, error) {
	if strings.TrimSpace(contentType) == "" {
		return body, nil
	}
	_, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		return nil, fmt.Errorf("unreadable content type: %w", err)
	}
	switch strings.ToLower(params["charset"]) {
	case "", charsetUTF8:
		return body, nil
	case charsetLatin1:
		return &latin1Reader{source: body}, nil
	default:
		return nil, fmt.Errorf("unsupported charset %q", params["charset"])
	}
}

// latin1ChunkBytes is the number of bytes latin1Reader reads from its source at once.
const latin1ChunkBytes = 4 << 10

// latin1Reader turns each byte of its source into the UTF-8 encoding of the rune of the same value.
type latin1Reader struct {
	source  io.Reader
	raw     [latin1ChunkBytes]byte
	encoded []byte
	pending []byte
	err     error
}

func (r *latin1Reader) Read(p []byte) (int, error) {
	if len(r.pending) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		var err error
		r.encoded = r.encoded[:0]
		for len(r.encoded) == 0 && err == nil {
			var n int
			n, err = r.source.Read(r.raw[:])
			for _, b := range r.raw[:n] {
				r.encoded = utf8.AppendRune(r.encoded, rune(b))
			}
		}
		if len(r.encoded) == 0 {
			return 0, err
		}
		// An error that comes with data is held back until the data is delivered.
		r.pending, r.err = r.encoded, err
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}
