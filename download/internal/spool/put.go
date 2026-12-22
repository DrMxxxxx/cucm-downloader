package spool

import (
	"cmp"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
)

const (
	tempPattern = "part-*"

	// linkAttempts is one try plus one retry after the day folder vanished.
	linkAttempts = 2

	// namePlacements bounds the retries of one candidate name when the Agent deletes the file that
	// blocked it before it can be compared.
	namePlacements = 3
)

// hashSuffixLengths are the prefixes of the SHA-256 tried in turn to name a file whose plain name
// holds different content.
var hashSuffixLengths = []int{8, 16, sha256.Size * 2}

// Encoding says how the source bytes are packed.
type Encoding string

// The supported encodings.
const (
	EncodingPlain Encoding = "plain"
	EncodingGzip  Encoding = "gzip"
)

// EncodingFor returns the encoding of a file by its listed name: CUCM compresses a closed file and
// names it with a lower-case .gz suffix. Every other file is stored as it is.
func EncodingFor(listedName string) Encoding {
	if strings.HasSuffix(listedName, names.ClosedSuffix) {
		return EncodingGzip
	}
	return EncodingPlain
}

// PutOptions controls one Put. ExpectedSourceSize is the listed file size, compared with the bytes
// read from the source (the compressed bytes for EncodingGzip), and a negative value skips the
// check. MaxContentBytes limits the stored content, which is the decoded content for EncodingGzip,
// and must be positive.
type PutOptions struct {
	Encoding           Encoding
	ExpectedSourceSize int64
	MaxContentBytes    int64

	// SkipEmpty makes Put store nothing when the content has no bytes: it returns Stored with Empty
	// set and creates no folder. The buffer holds no file of 0 bytes, because a filestream reader
	// never reads or deletes one.
	SkipEmpty bool

	// PathTaken, if set, is asked for each candidate name before the file is placed there. It gets
	// the path in the format of Stored.RelPath and the SHA-256 in the format of Stored.SHA256, and
	// returns true when the path is recorded elsewhere with other content, so that the next name is
	// tried. An error stops Put before anything is visible. Nil asks nothing.
	PathTaken func(relPath, sha256 string) (bool, error)
}

// Stored describes a stored file. RelPath, SHA256 and Size describe the stored bytes, and SourceSize
// is the number of transferred bytes. For EncodingGzip the stored bytes are the decoded content, so
// Size and SourceSize differ; for EncodingPlain they are equal. Reused means an identical file
// already existed. Stamped is true when the stored name carries the stamp of the file head, which
// is also the case for a reused file. A file without a valid head, or with a name too long for the
// stamp, keeps its plain name. FolderDropped is true when the folder of the file on the node broke
// a rule of the buffer contract, so the file was stored without <dir>.
type Stored struct {
	RelPath       string
	SHA256        string
	Size          int64
	SourceSize    int64
	Reused        bool
	Stamped       bool
	FolderDropped bool
	Empty         bool
}

// Put streams src into the buffer with constant memory. EncodingPlain stores the source bytes.
// EncodingGzip stores the decoded bytes of all gzip members, because the Agent reads gzip only as a
// beta feature. The file becomes visible only when it is complete, through a hard link, because a
// rename would silently overwrite a stored file.
//
// ref says where the file belongs: logs/<cluster>/<node>/<service>/<day>/, plus <dir> when the
// remote path lies in a folder below the log root of the service (section 1.1 of the buffer
// contract). With EncodingGzip its name must end in .gz, and the stored name is the name without
// it. src is read to EOF, and o holds the encoding and the limits.
//
// It returns the stored file. An identical file at the final name is reused. Different content gets
// the name <stem>~<first 8 hex digits of the SHA-256><extension>, then 16, then all 64 digits. If
// the content starts with a valid file head, the name also holds its stamp before the extension.
// Without a file head, an application audit file gets the audit stamp and its map of day changes in
// the same place (section 2.3 of the buffer contract).
//
// With PutOptions.SkipEmpty, content of 0 bytes is checked like any other and then not stored. With
// PutOptions.PathTaken, a name that the callback reports as taken is skipped, and an error of the
// callback is returned wrapped.
//
// Invalid options are errors, and an invalid ref or stored name returns ErrInvalidName, both before
// the disk is touched. With EncodingGzip, an empty source, a bad header, a checksum failure, a
// truncated stream or trailing garbage returns ErrCorrupt, content above
// MaxContentBytes returns ErrTooLarge, and a wrong source size returns ErrSizeMismatch. A read error
// of src is returned wrapped and is never ErrCorrupt. Before the link no error makes anything
// visible. If syncing the day folder fails after the link, Put returns that error although the
// complete file is already visible, and a later Put of the same content reuses it.
//
// Every access below the root of the spool goes through one os.Root, so a symbolic link in one of
// the folders cannot send the file outside it: Put then returns ErrOutsideRoot. A link at the final
// name counts as different content and is never reused, so the file is stored under the next name.
// When Put creates new folders, it also syncs the parent of each of them, up to and including
// logs/, so that the new folders survive a power loss. If the file is placed and only removing the
// temporary name fails, Put returns the complete Stored and no error: the temporary name is a
// second link to the stored file, and CleanTemp removes it at the next start.
func (s *Spool) Put(ref FileRef, src io.Reader, o PutOptions) (Stored, error) {
	if err := o.validate(src); err != nil {
		return Stored{}, err
	}
	relDir, dropped, err := ref.relativeDir()
	if err != nil {
		return Stored{}, err
	}
	name, err := storedName(ref.Name, o.Encoding)
	if err != nil {
		return Stored{}, err
	}
	var stored Stored
	err = s.withRoot("put", func(root *os.Root) error {
		var err error
		stored, err = s.putVia(root, relDir, name, src, o)
		return err
	})
	if err != nil {
		return Stored{}, err
	}
	stored.FolderDropped = dropped
	return stored, nil
}

// putVia creates the temporary file and stores it through root. A failure to remove the temporary
// name after a successful placement is ignored, see Put.
func (s *Spool) putVia(root *os.Root, relDir, name string, src io.Reader, o PutOptions) (Stored, error) {
	temp, err := os.CreateTemp(s.tempDir(), tempPattern)
	if err != nil {
		return Stored{}, fmt.Errorf("spool: put: %w", err)
	}
	stored, err := s.receive(root, temp, relDir, name, src, o)
	removeErr := os.Remove(temp.Name())
	if err != nil {
		return Stored{}, errors.Join(err, removeErr)
	}
	return stored, nil
}

func (o PutOptions) validate(src io.Reader) error {
	return validateTransfer("put", src, o.Encoding, o.MaxContentBytes)
}

// validateTransfer checks what Put and Stage have in common. operation names the caller in the
// message.
func validateTransfer(operation string, src io.Reader, encoding Encoding, maxContentBytes int64) error {
	switch {
	case src == nil:
		return fmt.Errorf("spool: %s: the source is missing", operation)
	case encoding != EncodingPlain && encoding != EncodingGzip:
		return fmt.Errorf("spool: %s: unknown encoding %q", operation, encoding)
	case maxContentBytes <= 0:
		return fmt.Errorf("spool: %s: MaxContentBytes %d is not positive", operation, maxContentBytes)
	}
	return nil
}

// storedName returns the base name: the listed name, without .gz for EncodingGzip. The limits of a
// file name apply to the base name, so a listed name a few bytes over the limit may still be stored.
func storedName(name string, encoding Encoding) (string, error) {
	base, ok := name, true
	if encoding == EncodingGzip {
		base, ok = strings.CutSuffix(name, names.ClosedSuffix)
	}
	if !ok || !validFileName(base) {
		return "", fmt.Errorf("%w: name %q", ErrInvalidName, name)
	}
	return base, nil
}

// receive fills temp and links it to its final name. It always closes temp.
func (s *Spool) receive(root *os.Root, temp *os.File, relDir, name string, src io.Reader, o PutOptions) (Stored, error) {
	head := &headCapture{}
	audit := newAuditScanner(name)
	out, source, err := fill("put", temp, src, o.checks(), head, audit)
	if err != nil {
		return Stored{}, errors.Join(err, temp.Close())
	}
	if err := flush(temp); err != nil {
		return Stored{}, fmt.Errorf("spool: put: %w", err)
	}
	sum := hex.EncodeToString(out.digest.Sum(nil))
	if o.SkipEmpty && out.size == 0 {
		return Stored{SHA256: sum, SourceSize: source.count, Empty: true}, nil
	}
	// The name is decided here, because the head is known only after the transfer succeeded.
	name, stamped := stampedName(name, head.data)
	if !stamped {
		name = audit.named(name)
	}
	tempRel := filepath.Join(TempArea, filepath.Base(temp.Name()))
	finalRelPath, reused, err := place(root, tempRel, filepath.Join(relDir, name), out.size, sum, o.PathTaken)
	if err != nil {
		if crossesSymlink(root, relDir, true) {
			return Stored{}, fmt.Errorf("spool: put: %w: %s: %w", ErrOutsideRoot, relDir, err)
		}
		return Stored{}, fmt.Errorf("spool: put: %w", err)
	}
	return Stored{
		RelPath:    finalRelPath,
		SHA256:     sum,
		Size:       out.size,
		SourceSize: source.count,
		Reused:     reused,
		Stamped:    stamped,
	}, nil
}

// transferChecks is what Put and Stage verify of one transfer. A negative size skips its check.
// ExpectedSourceSize demands exactly that many source bytes, MinSourceSize at least that many.
type transferChecks struct {
	Encoding           Encoding
	ExpectedSourceSize int64
	MinSourceSize      int64
	MaxContentBytes    int64
}

// SizeNotSet marks a size check that is switched off, in PutOptions and StageOptions.
const SizeNotSet int64 = -1

func (o PutOptions) checks() transferChecks {
	return transferChecks{
		Encoding:           o.Encoding,
		ExpectedSourceSize: o.ExpectedSourceSize,
		MinSourceSize:      SizeNotSet,
		MaxContentBytes:    o.MaxContentBytes,
	}
}

// fill copies src into temp with the checks and returns what Put and Stage both need of the result.
// operation names the caller in error messages. It leaves temp open.
func fill(operation string, temp *os.File, src io.Reader, checks transferChecks, sinks ...io.Writer) (*output, *countingReader, error) {
	out := &output{file: temp, digest: sha256.New()}
	source := &countingReader{source: src}
	if err := transfer(operation, out, source, checks, sinks...); err != nil {
		return nil, nil, err
	}
	return out, source, nil
}

// transfer checks the source first, because a broken stream also makes the decoder fail, and a
// transfer error must stay distinguishable from a corrupt file. The sinks see the content after the
// limit and before the file, in order. operation names the caller in error messages.
func transfer(operation string, out *output, source *countingReader, o transferChecks, sinks ...io.Writer) error {
	content := &contentLimit{limit: o.MaxContentBytes}
	// The limit comes first, so that content above it never reaches a sink or the file.
	writers := append([]io.Writer{content}, sinks...)
	err := copyVerified(io.MultiWriter(append(writers, out)...), source, o.Encoding)
	switch {
	case source.err != nil:
		return fmt.Errorf("spool: read source: %w", source.err)
	case out.err != nil:
		return fmt.Errorf("spool: %s: %w", operation, out.err)
	case content.err != nil:
		return fmt.Errorf("spool: %s: %w", operation, content.err)
	case err != nil:
		return fmt.Errorf("%w: %v", ErrCorrupt, err)
	case o.ExpectedSourceSize >= 0 && source.count != o.ExpectedSourceSize:
		return fmt.Errorf("%w: read %d bytes, listed %d", ErrSizeMismatch, source.count, o.ExpectedSourceSize)
	case o.MinSourceSize >= 0 && source.count < o.MinSourceSize:
		return fmt.Errorf("%w: read %d bytes, listed at least %d", ErrSizeMismatch, source.count, o.MinSourceSize)
	}
	return nil
}

// copyVerified writes the content of the source to dst and reads the source to EOF. For
// EncodingGzip the content is the decoded stream. The gzip reader leaves multistream on:
// concatenated members are valid, and trailing garbage fails as a bad header. It verifies CRC32 and
// length of each member.
func copyVerified(dst io.Writer, source io.Reader, encoding Encoding) error {
	if encoding == EncodingPlain {
		_, err := io.Copy(dst, source)
		return err
	}
	decoded, err := gzip.NewReader(source)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(dst, decoded)
	return cmp.Or(copyErr, decoded.Close())
}

// contentLimit counts the content and stops the copy at the limit, so that a gzip bomb ends early.
type contentLimit struct {
	size  int64
	limit int64
	err   error
}

func (c *contentLimit) Write(b []byte) (int, error) {
	if c.size+int64(len(b)) > c.limit {
		c.err = fmt.Errorf("%w: more than %d bytes", ErrTooLarge, c.limit)
		return 0, c.err
	}
	c.size += int64(len(b))
	return len(b), nil
}

// headCapture keeps the first headBytes of the content, with constant memory.
type headCapture struct {
	data []byte
}

func (h *headCapture) Write(b []byte) (int, error) {
	if room := headBytes - len(h.data); room > 0 {
		h.data = append(h.data, b[:min(room, len(b))]...)
	}
	return len(b), nil
}

// countingReader counts the transferred bytes and remembers a failure of the source itself.
type countingReader struct {
	source io.Reader
	count  int64
	err    error
}

func (c *countingReader) Read(b []byte) (int, error) {
	read, err := c.source.Read(b)
	c.count += int64(read)
	// io.Reader requires EOF itself, so anything else, even a wrapped EOF, is a failed transfer.
	if err != nil && err != io.EOF && c.err == nil {
		c.err = err
	}
	return read, err
}

// output writes the stored bytes. It remembers its own failure, so that a full disk is not mistaken
// for a corrupt source.
type output struct {
	file   *os.File
	digest hash.Hash
	size   int64
	err    error
}

func (o *output) Write(b []byte) (int, error) {
	written, err := o.file.Write(b)
	o.digest.Write(b[:written])
	o.size += int64(written)
	if err != nil {
		o.err = err
	}
	return written, err
}

func flush(file *os.File) error {
	if err := file.Sync(); err != nil {
		return errors.Join(err, file.Close())
	}
	if err := file.Chmod(fileMode); err != nil {
		return errors.Join(err, file.Close())
	}
	return file.Close()
}

// place tries the plain name, then the names with a hash suffix. All paths are relative to root. A
// name that `taken` reports as recorded with other content is skipped without touching the disk; the
// disk still decides about every other name. A nil taken skips nothing.
func place(root *os.Root, tempRel, relPath string, size int64, sum string, taken func(string, string) (bool, error)) (string, bool, error) {
	for _, candidate := range candidatePaths(relPath, sum) {
		if taken != nil {
			skip, err := taken(candidate, sum)
			if err != nil {
				return "", false, err
			}
			if skip {
				continue
			}
		}
		placed, reused, err := placeAt(root, tempRel, candidate, size, sum)
		if err != nil {
			return "", false, err
		}
		if placed {
			return candidate, reused, nil
		}
	}
	return "", false, fmt.Errorf("no free name for %s", relPath)
}

// placeAt links the file to one name. It returns placed false if the name holds other content. A
// file that the Agent deletes between the failed link and the comparison frees the name, so the
// link is tried again, a bounded number of times.
func placeAt(root *os.Root, tempRel, candidate string, size int64, sum string) (placed, reused bool, err error) {
	for range namePlacements {
		linked, err := link(root, tempRel, candidate)
		if err != nil {
			return false, false, err
		}
		if linked {
			return true, false, syncDir(root, filepath.Dir(candidate))
		}
		same, err := sameContent(root, candidate, size, sum)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		return same, same, err
	}
	return false, false, fmt.Errorf("name %s kept changing while it was placed", candidate)
}

// candidatePaths keeps the extension last, so that path globs of the Agent still match.
func candidatePaths(relPath, sum string) []string {
	extension := filepath.Ext(relPath)
	stem := strings.TrimSuffix(relPath, extension)
	paths := []string{relPath}
	for _, length := range hashSuffixLengths {
		paths = append(paths, stem+"~"+sum[:length]+extension)
	}
	return paths
}

// link returns false if the name is taken. PruneEmptyDays may remove the empty day folder between
// makeDirs and Link, so a missing folder is created and linked once more.
func link(root *os.Root, tempRel, finalRel string) (bool, error) {
	var err error
	for range linkAttempts {
		if err = makeDirs(root, filepath.Dir(finalRel)); err != nil {
			return false, err
		}
		err = root.Link(tempRel, finalRel)
		if !errors.Is(err, fs.ErrNotExist) {
			break
		}
	}
	if errors.Is(err, fs.ErrExist) {
		return false, nil
	}
	return err == nil, err
}

// makeDirs creates dir and its missing parents. For every folder it creates, it syncs the parent,
// so that the new folder survives a power loss; the new leaf folder itself is synced by the caller
// after the link. An existing folder costs one Lstat and no sync, so a parent sync that failed after
// the folders were created is not repeated by the next Put.
func makeDirs(root *os.Root, dir string) error {
	var missing []string
	for current := dir; ; current = filepath.Dir(current) {
		_, err := root.Lstat(current)
		if err == nil {
			break
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		missing = append(missing, current)
	}
	if len(missing) == 0 {
		return nil
	}
	if err := root.MkdirAll(dir, logsDirMode); err != nil {
		return err
	}
	for _, created := range missing {
		if err := syncDir(root, filepath.Dir(created)); err != nil {
			return err
		}
	}
	return nil
}

// sameContent compares the file at rel with size and sum. Anything that is not a regular file, a
// symbolic link included, counts as different content, so a link is never reused as a stored file.
func sameContent(root *os.Root, rel string, size int64, sum string) (bool, error) {
	info, err := root.Lstat(rel)
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() || info.Size() != size {
		return false, nil
	}
	file, err := root.Open(rel)
	if err != nil {
		return false, err
	}
	defer file.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return false, err
	}
	return hex.EncodeToString(digest.Sum(nil)) == sum, nil
}

// syncDir flushes the entries of the folder dir below root to disk.
func syncDir(root *os.Root, dir string) error {
	folder, err := root.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(folder.Sync(), folder.Close())
}
