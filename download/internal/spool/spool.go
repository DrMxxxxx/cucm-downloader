// Package spool is the local buffer below the data directory. A file becomes visible only when it
// is complete and verified, and a stored file is never overwritten. The Elastic Agent deletes a
// file once it has read it, so a missing file means it was ingested.
package spool

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
)

const (
	// LogsArea, LiveArea and TempArea are the top-level folders of the spool root (buffer contract).
	LogsArea = "logs"
	LiveArea = "live"
	TempArea = ".tmp"

	// volumeIDFile sits beside logs/, not in it, because the Agent reads and deletes below logs/.
	volumeIDFile = ".volume-id"

	// The Agent shares the group and needs folder write access to delete files, but must neither
	// read nor enter the temporary area. The process umask must leave group write in place.
	logsDirMode fs.FileMode = 0o770
	tempDirMode fs.FileMode = 0o700
	fileMode    fs.FileMode = 0o640

	probePattern = ".probe-*"
	probeContent = "probe"
	dayLayout    = "2006-01-02"

	// A file name can grow by "~" and 64 hex digits and must still fit the 255 bytes of a name.
	maxNameBytes = 190

	// dayFolderDepth is the distance of logs/<cluster>/<node>/<service>/<day> from logs.
	dayFolderDepth = 4
)

var (
	// ErrNotWritable reports a storage area that cannot be created or written.
	ErrNotWritable = errors.New("storage not writable")
	// ErrInvalidName reports a FileRef that cannot become a path.
	ErrInvalidName = errors.New("invalid file reference")
	// ErrSizeMismatch reports a transfer whose byte count differs from the listed size.
	ErrSizeMismatch = errors.New("source size mismatch")
	// ErrOutsideRoot reports a path that does not lie below logs/ (live/ for the live operations).
	ErrOutsideRoot = errors.New("path outside its storage area")
	// ErrCorrupt reports a source that is not a complete, valid gzip stream, or is empty.
	ErrCorrupt = errors.New("corrupt source")
	// ErrTooLarge reports content above the allowed size, measured after decoding.
	ErrTooLarge = errors.New("file content too large")
)

// Spool is the file storage below one root directory. It is safe for concurrent use.
type Spool struct {
	root string
}

// FileRef says where a file belongs. Day is converted to UTC for the path. RemotePath is the absolute
// path of the file on the node; with a log root for Service it decides <dir> (buffer contract,
// section 1.1). An empty RemotePath stores the file directly in the day folder.
type FileRef struct {
	Cluster    string
	Node       string
	Service    string
	Name       string
	Day        time.Time
	RemotePath string
}

// New prepares the storage areas (logs/, live/ and the temporary one) and proves that each of them is writable.
//
// root is the data directory and must be absolute.
//
// It returns the spool. Every failure wraps ErrNotWritable and names the path and the current UID.
// It sets the mode of the areas but never tries to change ownership.
func New(root string) (*Spool, error) {
	if !filepath.IsAbs(root) {
		return nil, notWritable(root, errors.New("the path is not absolute"))
	}
	areas := map[string]fs.FileMode{LogsArea: logsDirMode, LiveArea: logsDirMode, TempArea: tempDirMode}
	for area, mode := range areas {
		dir := filepath.Join(root, area)
		if err := prepareArea(dir, mode); err != nil {
			return nil, notWritable(dir, err)
		}
	}
	return &Spool{root: filepath.Clean(root)}, nil
}

// prepareArea sets the mode explicitly, because MkdirAll is subject to the umask and leaves an
// existing folder as it is, and the temporary area must stay closed to the Agent in both cases.
func prepareArea(dir string, mode fs.FileMode) error {
	if err := os.MkdirAll(dir, mode); err != nil {
		return err
	}
	if err := os.Chmod(dir, mode); err != nil {
		return err
	}
	probe, err := os.CreateTemp(dir, probePattern)
	if err != nil {
		return err
	}
	_, writeErr := probe.WriteString(probeContent)
	return errors.Join(writeErr, probe.Close(), os.Remove(probe.Name()))
}

func notWritable(path string, cause error) error {
	return fmt.Errorf("%w: %s (uid %d): %v", ErrNotWritable, path, os.Getuid(), cause)
}

// OpenExisting returns the storage below an existing data directory without writing anything, for a
// reader such as the incident capture that must never touch the buffer. Put and the other writers
// of the result work as with New, but New is what proves the areas writable.
//
// root is the data directory and must be absolute.
//
// It returns the storage, and an error if root is not absolute or holds no logs/ area.
func OpenExisting(root string) (*Spool, error) {
	if !filepath.IsAbs(root) {
		return nil, fmt.Errorf("spool: open %s: the path is not absolute", root)
	}
	info, err := os.Stat(filepath.Join(root, LogsArea))
	if err != nil {
		return nil, fmt.Errorf("spool: open %s: %w", root, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("spool: open %s: %s is not a folder", root, LogsArea)
	}
	return &Spool{root: filepath.Clean(root)}, nil
}

// ReadVolumeID returns the identity stored in the marker file, which lies outside logs/ so that the
// Agent neither reads nor deletes it.
//
// It returns "" if the marker does not exist, and an error for any other failure.
func (s *Spool) ReadVolumeID() (string, error) {
	content, err := os.ReadFile(s.volumeIDPath())
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("spool: read volume id: %w", err)
	}
	return strings.TrimSpace(string(content)), nil
}

// CreateVolumeID writes a new random identity to the marker file and returns it. It replaces an
// existing marker, so the caller must have found none.
//
// It returns the failure of the write, if any. The marker appears complete or not at all.
func (s *Spool) CreateVolumeID() (string, error) {
	id := rand.Text()
	temp, err := os.CreateTemp(s.tempDir(), tempPattern)
	if err != nil {
		return "", fmt.Errorf("spool: create volume id: %w", err)
	}
	_, writeErr := temp.WriteString(id)
	err = errors.Join(writeErr, temp.Sync(), temp.Close())
	if err == nil {
		err = os.Rename(temp.Name(), s.volumeIDPath())
	}
	if err != nil {
		return "", fmt.Errorf("spool: create volume id: %w", errors.Join(err, os.Remove(temp.Name())))
	}
	// Without this, a power loss could lose the marker while the database keeps the id, and the
	// volume would stay unverified until someone repairs it by hand.
	err = s.withRoot("create volume id", func(root *os.Root) error { return syncDir(root, ".") })
	if err != nil {
		return "", fmt.Errorf("spool: create volume id: %w", err)
	}
	return id, nil
}

func (s *Spool) volumeIDPath() string {
	return filepath.Join(s.root, volumeIDFile)
}

// CleanTemp removes everything left in the temporary area by an earlier process. It must run only
// while no Put is active, so only the start of the service may call it.
//
// It returns every failure, joined.
func (s *Spool) CleanTemp() error {
	dir := s.tempDir()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("spool: clean temp: %w", err)
	}
	var failures []error
	for _, entry := range entries {
		if err := os.RemoveAll(filepath.Join(dir, entry.Name())); err != nil {
			failures = append(failures, fmt.Errorf("spool: clean temp: %w", err))
		}
	}
	return errors.Join(failures...)
}

// relativeDir returns the folder of the file below the root, with <dir> if the file has one.
// dropped is true when the folder on the node broke a rule of the buffer contract and was left out.
func (r FileRef) relativeDir() (relDir string, dropped bool, err error) {
	service, err := r.segments()
	if err != nil {
		return "", false, err
	}
	if r.Day.IsZero() {
		return "", false, fmt.Errorf("%w: the day is not set", ErrInvalidName)
	}
	day := r.Day.UTC().Format(dayLayout)
	relDir = filepath.Join(LogsArea, r.Cluster, r.Node, service, day)
	relDir, dropped = r.withDir(relDir)
	return relDir, dropped, nil
}

// segments checks the cluster, node and service of the reference and returns the service as a path
// segment, which is its name without spaces.
func (r FileRef) segments() (service string, err error) {
	service = strings.ReplaceAll(r.Service, " ", "")
	switch {
	case !names.Valid(r.Cluster):
		return "", fmt.Errorf("%w: cluster %q", ErrInvalidName, r.Cluster)
	case !names.Valid(r.Node):
		return "", fmt.Errorf("%w: node %q", ErrInvalidName, r.Node)
	case !names.Valid(service):
		return "", fmt.Errorf("%w: service %q", ErrInvalidName, r.Service)
	}
	return service, nil
}

// withDir appends <dir> of the remote path to base, if the file has one.
func (r FileRef) withDir(base string) (relDir string, dropped bool) {
	dir, dropped := logDir(r.Service, r.RemotePath)
	if dir != "" {
		base = filepath.Join(base, filepath.FromSlash(dir))
	}
	return base, dropped
}

// validFileName allows any valid UTF-8 name without a separator or control character. A name that is
// not valid UTF-8 would reach the Agent's JSON as U+FFFD, and log.file.path would no longer identify
// the file.
func validFileName(name string) bool {
	if name == "" || name == "." || name == ".." || len(name) > maxNameBytes || !utf8.ValidString(name) {
		return false
	}
	return !strings.ContainsFunc(name, func(char rune) bool {
		return char == '/' || char == '\\' || unicode.IsControl(char)
	})
}

// Exists reports whether a stored file is still there. The Agent deletes a file after reading it.
//
// relPath is relative to the root and must lie below logs/.
//
// It returns false for a missing file, and ErrOutsideRoot for any other path, including one that
// leaves the root through a symbolic link.
func (s *Spool) Exists(relPath string) (bool, error) {
	target, err := logsTarget(relPath)
	if err != nil {
		return false, err
	}
	var exists bool
	err = s.withRoot("exists "+relPath, func(root *os.Root) error {
		_, err := root.Lstat(target)
		switch {
		case err == nil:
			exists = true
			return nil
		case errors.Is(err, fs.ErrNotExist):
			return nil
		case crossesSymlink(root, target, false):
			return fmt.Errorf("%w: %s", ErrOutsideRoot, relPath)
		default:
			return fmt.Errorf("spool: exists %s: %w", relPath, err)
		}
	})
	return exists, err
}

// Open opens a stored file for reading. The Agent may delete the file while it is read, which a
// reader of an open file survives.
//
// relPath is relative to the root and must lie below logs/. The caller must close the result.
//
// It returns ErrOutsideRoot for any other path. An error on a path that crosses a symbolic link,
// the last segment included, is also reported as ErrOutsideRoot, even if it is not an escape (for
// example a permission error on the target). The exception is a missing target, which stays an
// error wrapping fs.ErrNotExist.
func (s *Spool) Open(relPath string) (io.ReadCloser, error) {
	target, err := logsTarget(relPath)
	if err != nil {
		return nil, err
	}
	var file *os.File
	err = s.withRoot("open "+relPath, func(root *os.Root) error {
		var err error
		file, err = root.Open(target)
		if err == nil {
			return nil
		}
		// A missing file is no escape, even if the last segment is a link that points nowhere.
		if !errors.Is(err, fs.ErrNotExist) && crossesSymlink(root, target, true) {
			return fmt.Errorf("%w: %s", ErrOutsideRoot, relPath)
		}
		return fmt.Errorf("spool: open %s: %w", relPath, err)
	})
	if err != nil {
		return nil, err
	}
	return file, nil
}

// StoredDay returns the UTC storage day of a stored file, read from its path
// logs/<cluster>/<node>/<service>/<day>/... relative to the root. ok is false if the path has no
// valid day segment.
func StoredDay(relPath string) (day time.Time, ok bool) {
	segments := strings.Split(filepath.ToSlash(relPath), "/")
	if len(segments) <= dayFolderDepth || segments[0] != LogsArea {
		return time.Time{}, false
	}
	day, err := time.Parse(dayLayout, segments[dayFolderDepth])
	return day, err == nil
}

// Remove deletes a stored file. Empty folders stay until PruneEmptyDays removes them.
//
// relPath is relative to the root and must lie below logs/.
//
// It returns ErrOutsideRoot for any other path, including one that leaves the root through a
// symbolic link, and an error wrapping fs.ErrNotExist for a missing file.
func (s *Spool) Remove(relPath string) error {
	target, err := logsTarget(relPath)
	if err != nil {
		return err
	}
	return s.withRoot("remove "+relPath, func(root *os.Root) error {
		if err := root.Remove(target); err != nil {
			if crossesSymlink(root, target, false) {
				return fmt.Errorf("%w: %s", ErrOutsideRoot, relPath)
			}
			return fmt.Errorf("spool: remove %s: %w", relPath, err)
		}
		return nil
	})
}

// withRoot opens the root of the spool, runs fn with it and closes the root on every path. A failure
// to open is returned wrapped with operation, which names the caller in the message. The error of fn
// is returned as it is.
func (s *Spool) withRoot(operation string, fn func(root *os.Root) error) error {
	root, err := os.OpenRoot(s.root)
	if err != nil {
		return fmt.Errorf("spool: %s: %w", operation, err)
	}
	defer root.Close()
	return fn(root)
}

func logsTarget(relPath string) (string, error) {
	return areaTarget(relPath, LogsArea)
}

// areaTarget cleans relPath and checks that it lies below the folder area of the root.
func areaTarget(relPath, area string) (string, error) {
	if !filepath.IsLocal(relPath) {
		return "", fmt.Errorf("%w: %s", ErrOutsideRoot, relPath)
	}
	target := filepath.Clean(relPath)
	first, _, below := strings.Cut(target, string(filepath.Separator))
	if !below || first != area {
		return "", fmt.Errorf("%w: %s", ErrOutsideRoot, relPath)
	}
	return target, nil
}

// crossesSymlink explains a failed access. os.Root refuses a link that leaves the root, but its
// error is not exported. The spool itself never creates links.
//
// includeLast says whether the last segment counts too. Only an access that follows the last
// segment (Open) needs it; Lstat and Remove never follow a final link, so for them it is no escape.
func crossesSymlink(root *os.Root, target string, includeLast bool) bool {
	separator := string(filepath.Separator)
	parts := strings.Split(target, separator)
	last := len(parts) - 1
	if includeLast {
		last = len(parts)
	}
	for end := 1; end <= last; end++ {
		info, err := root.Lstat(strings.Join(parts[:end], separator))
		if err != nil {
			return false
		}
		if info.Mode()&fs.ModeSymlink != 0 {
			return true
		}
	}
	return false
}

// PruneEmptyDays removes empty day folders. The day of a path is the UTC storage date (section 7.6),
// so a Put works in today's folder, or in yesterday's if it started before midnight. Both stay,
// which makes a race with Put unlikely but not impossible. Put therefore retries when its folder
// vanishes.
//
// now is the reference time. Folders named YYYY-MM-DD below logs/<cluster>/<node>/<service>/ whose
// date lies before the UTC day of now minus one day are removed if empty, after their empty <dir>
// folders (section 1.1 of the buffer contract) are removed from the deepest up.
//
// It returns the number of removed folders, <dir> folders included, also on error.
func (s *Spool) PruneEmptyDays(now time.Time) (int, error) {
	pruned := 0
	err := s.withRoot("prune", func(root *os.Root) error {
		folders, err := foldersBelow(root, LogsArea, dayFolderDepth)
		if err != nil {
			return fmt.Errorf("spool: prune: %w", err)
		}
		year, month, day := now.UTC().Date()
		yesterday := time.Date(year, month, day-1, 0, 0, 0, 0, time.UTC)
		for _, folder := range folders {
			date, err := time.Parse(dayLayout, filepath.Base(folder))
			if err != nil || !date.Before(yesterday) {
				continue
			}
			removed, err := removeEmptyFolders(root, folder)
			pruned += removed
			if err != nil {
				return fmt.Errorf("spool: prune: %w", err)
			}
		}
		return nil
	})
	return pruned, err
}

// removeEmptyFolders removes dir and the folders below it that are empty, from the deepest up. A
// folder that still holds a file stays. Links are not followed, because an entry of a link reports
// itself as no directory.
//
// It returns the number of removed folders, also on error.
func removeEmptyFolders(root *os.Root, dir string) (int, error) {
	entries, err := fs.ReadDir(root.FS(), dir)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		below, err := removeEmptyFolders(root, filepath.Join(dir, entry.Name()))
		removed += below
		if err != nil {
			return removed, err
		}
	}
	err = root.Remove(dir)
	switch {
	case err == nil:
		removed++
	case !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, fs.ErrExist):
		return removed, err
	}
	return removed, nil
}

// foldersBelow lists the folders exactly depth levels below dir. Links are not followed, because
// an entry of a link reports itself as no directory.
func foldersBelow(root *os.Root, dir string, depth int) ([]string, error) {
	if depth == 0 {
		return []string{dir}, nil
	}
	entries, err := fs.ReadDir(root.FS(), dir)
	if err != nil {
		return nil, err
	}
	var folders []string
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		below, err := foldersBelow(root, filepath.Join(dir, entry.Name()), depth-1)
		if err != nil {
			return nil, err
		}
		folders = append(folders, below...)
	}
	return folders, nil
}

func (s *Spool) tempDir() string {
	return filepath.Join(s.root, TempArea)
}
