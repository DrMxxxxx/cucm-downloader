package capture

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"time"
)

// Cleaner deletes the captures that passed their maximum age.
type Cleaner struct {
	dir    string
	maxAge time.Duration
	log    *slog.Logger
}

// NewCleaner returns a cleaner for the archive folder dir. Captures older than maxAge are removed.
func NewCleaner(dir string, maxAge time.Duration, log *slog.Logger) *Cleaner {
	return &Cleaner{dir: dir, maxAge: maxAge, log: log}
}

// RemoveExpired deletes every capture whose id time is at least the maximum age before now, and
// logs each removal. Only folders named by newID are touched.
//
// now is the reference time. A missing archive folder is no error, and neither is a lock held by a
// running capture: the removal then waits for the next call.
//
// It returns every failure to remove a capture, joined. The other captures are still removed.
func (c *Cleaner) RemoveExpired(now time.Time) (err error) {
	unlock, err := lockArchive(c.dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case errors.Is(err, ErrBusy):
		c.log.Debug("capture removal skipped, the archive is locked")
		return nil
	case err != nil:
		return err
	}
	defer func() { err = errors.Join(err, unlock()) }()
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return fmt.Errorf("capture: remove expired: %w", err)
	}
	var failures []error
	for _, entry := range entries {
		captured, ok := parseIDTime(entry.Name())
		age := now.Sub(captured)
		if !ok || !entry.IsDir() || age < c.maxAge {
			continue
		}
		if err := os.RemoveAll(filepath.Join(c.dir, entry.Name())); err != nil {
			c.log.Error("capture not removed", "capture", entry.Name(), "error", err)
			failures = append(failures, fmt.Errorf("capture: remove %s: %w", entry.Name(), err))
			continue
		}
		c.log.Info("capture removed", "capture", entry.Name(), "age", age.Round(time.Second))
	}
	return errors.Join(failures...)
}
