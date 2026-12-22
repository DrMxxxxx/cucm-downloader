package spool

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
)

const (
	// generationLayout is the time layout of the generation tag, always 16 bytes.
	generationLayout = "20060102T150405Z"
	generationMarker = "~g"
)

// ErrExists reports a live file that exists already, so the producer must not append to it, because
// its state does not own it.
var ErrExists = errors.New("live file exists")

// LiveFile is a regular file below live/ with its modification time.
type LiveFile struct {
	RelPath  string
	Modified time.Time
}

// LiveRelPath returns the path of the live file that a generation starts, relative to the root:
// live/<cluster>/<node>/<service>/[<dir>/]<stem>~g<YYYYMMDDTHHMMSSZ><ext> (buffer contract 4,
// section 7.1). It is pure: it reads no clock and touches no file.
//
// ref gives cluster, node, service, the listed name and the remote path, which decides <dir>. Its
// Day is not used. created is the UTC time of the generation, to the second.
//
// It returns the path, and folderDropped true if the folder on the node broke a rule of the
// contract and was left out. ErrInvalidName is returned for an invalid cluster, node, service or
// base name, and for a zero created.
func LiveRelPath(ref FileRef, created time.Time) (relPath string, folderDropped bool, err error) {
	service, err := ref.segments()
	if err != nil {
		return "", false, err
	}
	base := strings.TrimSuffix(ref.Name, names.ActiveSuffix)
	if !validFileName(base) {
		return "", false, fmt.Errorf("%w: name %q", ErrInvalidName, ref.Name)
	}
	if created.IsZero() {
		return "", false, fmt.Errorf("%w: the creation time is not set", ErrInvalidName)
	}
	stem, extension := base, ""
	if dot := strings.LastIndex(base, "."); dot >= 0 {
		stem, extension = base[:dot], base[dot:]
	}
	name := stem + generationMarker + created.UTC().Format(generationLayout) + extension
	relDir, dropped := ref.withDir(filepath.Join(LiveArea, ref.Cluster, ref.Node, service))
	return filepath.Join(relDir, name), dropped, nil
}

// AppendLive appends the bytes of src to a live file, syncs it, and, if it created the file, syncs
// its folder.
//
// relPath must lie below live/. With create, the file must not exist: it is created exclusively,
// with its folders, and an existing file returns ErrExists, so a name is never reused. Without
// create, the file must exist and the bytes go to its end.
//
// It returns the number of bytes written, also on error, because a failed write can leave some.
// ErrOutsideRoot is returned for a path outside live/, and an error wrapping fs.ErrNotExist for a
// missing file without create.
func (s *Spool) AppendLive(relPath string, src io.Reader, create bool) (int64, error) {
	target, err := areaTarget(relPath, LiveArea)
	if err != nil {
		return 0, err
	}
	var written int64
	err = s.withRoot("append live "+relPath, func(root *os.Root) error {
		file, err := openLive(root, target, create)
		if err != nil {
			return fmt.Errorf("spool: append live %s: %w", relPath, err)
		}
		written, err = io.Copy(file, src)
		err = errors.Join(err, file.Sync())
		if err == nil && create {
			err = errors.Join(file.Chmod(fileMode), syncDir(root, filepath.Dir(target)))
		}
		if err = errors.Join(err, file.Close()); err != nil {
			return fmt.Errorf("spool: append live %s: %w", relPath, err)
		}
		return nil
	})
	return written, err
}

// openLive opens a live file for appending, or creates it exclusively.
func openLive(root *os.Root, target string, create bool) (*os.File, error) {
	if !create {
		return root.OpenFile(target, os.O_WRONLY|os.O_APPEND, fileMode)
	}
	if err := root.MkdirAll(filepath.Dir(target), logsDirMode); err != nil {
		return nil, err
	}
	file, err := root.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, fileMode)
	if errors.Is(err, fs.ErrExist) {
		return nil, ErrExists
	}
	return file, err
}

// LiveSize returns the size of a live file.
//
// relPath must lie below live/.
//
// It returns ErrOutsideRoot for another path, and an error wrapping fs.ErrNotExist for a missing
// file.
func (s *Spool) LiveSize(relPath string) (int64, error) {
	target, err := areaTarget(relPath, LiveArea)
	if err != nil {
		return 0, err
	}
	var size int64
	err = s.withRoot("live size "+relPath, func(root *os.Root) error {
		info, err := root.Lstat(target)
		if err != nil {
			return fmt.Errorf("spool: live size %s: %w", relPath, err)
		}
		size = info.Size()
		return nil
	})
	return size, err
}

// LiveUnterminated reports whether a live file ends with an incomplete line: it is not empty and its
// last byte is not a line feed.
//
// relPath must lie below live/.
//
// It returns ErrOutsideRoot for another path, and an error wrapping fs.ErrNotExist for a missing
// file.
func (s *Spool) LiveUnterminated(relPath string) (bool, error) {
	target, err := areaTarget(relPath, LiveArea)
	if err != nil {
		return false, err
	}
	var unterminated bool
	err = s.withRoot("live unterminated "+relPath, func(root *os.Root) error {
		// Lstat first: opening a FIFO would block, and a symbolic link must not be followed.
		info, err := root.Lstat(target)
		if err != nil {
			return fmt.Errorf("spool: live unterminated %s: %w", relPath, err)
		}
		if !info.Mode().IsRegular() || info.Size() == 0 {
			return nil
		}
		file, err := root.Open(target)
		if err != nil {
			return fmt.Errorf("spool: live unterminated %s: %w", relPath, err)
		}
		defer file.Close()
		info, err = file.Stat()
		if err != nil {
			return fmt.Errorf("spool: live unterminated %s: %w", relPath, err)
		}
		if info.Size() == 0 {
			return nil
		}
		var last [1]byte
		if _, err := file.ReadAt(last[:], info.Size()-1); err != nil {
			return fmt.Errorf("spool: live unterminated %s: %w", relPath, err)
		}
		unterminated = last[0] != '\n'
		return nil
	})
	return unterminated, err
}

// RemoveLive deletes a live file. A file that is already gone counts as removed.
//
// relPath must lie below live/.
//
// It returns ErrOutsideRoot for another path, and the failure of the removal otherwise.
func (s *Spool) RemoveLive(relPath string) error {
	target, err := areaTarget(relPath, LiveArea)
	if err != nil {
		return err
	}
	return s.withRoot("remove live "+relPath, func(root *os.Root) error {
		if err := root.Remove(target); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("spool: remove live %s: %w", relPath, err)
		}
		return nil
	})
}

// ListLive returns the regular files below live/ with their modification times, so that the sweep
// can find files that no state names. Links and folders are not followed or listed.
//
// It returns the files in path order, or the failure of reading a folder.
func (s *Spool) ListLive() ([]LiveFile, error) {
	var files []LiveFile
	err := s.withRoot("list live", func(root *os.Root) error {
		err := fs.WalkDir(root.FS(), LiveArea, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil || !entry.Type().IsRegular() {
				return walkErr
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			files = append(files, LiveFile{RelPath: filepath.FromSlash(path), Modified: info.ModTime()})
			return nil
		})
		if err != nil {
			return fmt.Errorf("spool: list live: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return files, nil
}
