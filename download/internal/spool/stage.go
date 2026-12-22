package spool

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
)

// ErrInvalidOptions reports StageOptions that no transfer can satisfy.
var ErrInvalidOptions = errors.New("invalid stage options")

// StageOptions controls one Stage. ExpectedSourceSize demands exactly that many source bytes, as
// PutOptions does, and MinSourceSize demands at least that many, for a file that may grow between
// its listing and its transfer. Both use -1 for "not set", 0 is a valid size, and exactly one of
// them must be set. MaxContentBytes limits the decoded content and must be positive. Observer, if
// not nil, receives the decoded content in order, once, and must not fail.
type StageOptions struct {
	Encoding           Encoding
	ExpectedSourceSize int64
	MinSourceSize      int64
	MaxContentBytes    int64
	Observer           io.Writer
}

func (o StageOptions) validate(src io.Reader) error {
	if err := validateTransfer("stage", src, o.Encoding, o.MaxContentBytes); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidOptions, err)
	}
	if (o.ExpectedSourceSize >= 0) == (o.MinSourceSize >= 0) {
		return fmt.Errorf("%w: exactly one of ExpectedSourceSize and MinSourceSize must be set", ErrInvalidOptions)
	}
	return nil
}

// Staged is a fetched file in the temporary area. Size is the number of content bytes (decoded for
// EncodingGzip), SourceSize the number of transferred bytes and SHA256 the hash of the content. The
// file is invisible to the Agent. The caller must Close it.
type Staged struct {
	Size       int64
	SourceSize int64
	SHA256     string

	file *os.File
}

// Stage streams src into the temporary area with the checks of Put: the encoding, the limit of
// the content and the source size. It shares the writer chain of Put and adds the observer. It
// makes nothing visible below logs/ or live/.
//
// src is read to EOF and o holds the encoding, the limits and the observer.
//
// It returns the staged file, which the caller must Close. Invalid options return
// ErrInvalidOptions. With EncodingGzip, an empty source, a bad header, a checksum failure, a
// truncated stream or trailing garbage returns ErrCorrupt, content above MaxContentBytes returns
// ErrTooLarge, and a source size that violates the check returns ErrSizeMismatch. A read error of
// src is returned wrapped and is never ErrCorrupt. On every error the temporary file is removed.
func (s *Spool) Stage(src io.Reader, o StageOptions) (*Staged, error) {
	if err := o.validate(src); err != nil {
		return nil, err
	}
	temp, err := os.CreateTemp(s.tempDir(), tempPattern)
	if err != nil {
		return nil, fmt.Errorf("spool: stage: %w", err)
	}
	staged, err := receiveStaged(temp, src, o)
	if err != nil {
		return nil, errors.Join(err, temp.Close(), os.Remove(temp.Name()))
	}
	return staged, nil
}

// receiveStaged fills temp. It leaves temp open for the caller to close on error.
func receiveStaged(temp *os.File, src io.Reader, o StageOptions) (*Staged, error) {
	checks := transferChecks{
		Encoding:           o.Encoding,
		ExpectedSourceSize: o.ExpectedSourceSize,
		MinSourceSize:      o.MinSourceSize,
		MaxContentBytes:    o.MaxContentBytes,
	}
	var sinks []io.Writer
	if o.Observer != nil {
		sinks = append(sinks, o.Observer)
	}
	out, source, err := fill("stage", temp, src, checks, sinks...)
	if err != nil {
		return nil, err
	}
	return &Staged{
		Size:       out.size,
		SourceSize: source.count,
		SHA256:     hex.EncodeToString(out.digest.Sum(nil)),
		file:       temp,
	}, nil
}

// Section returns a reader of the content bytes [from, to). Several sections can be read one after
// the other, and they do not move each other.
//
// from and to must satisfy 0 <= from <= to <= Size. Other values give a reader of what lies in
// range, which is nothing if to <= from.
func (st *Staged) Section(from, to int64) *io.SectionReader {
	from = max(from, 0)
	return io.NewSectionReader(st.file, from, max(to-from, 0))
}

// Close removes the temporary file.
//
// It returns the failure of closing or removing it, joined.
func (st *Staged) Close() error {
	return errors.Join(st.file.Close(), os.Remove(st.file.Name()))
}
