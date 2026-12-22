// Package capture builds the incident capture: a copy of the SDL files and call logs of a
// time window in a folder of its own, kept for a limited time. It is never part of the buffer
// contract, and no path of the Agent points to it.
package capture

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/errkind"
	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	// selectionMargin widens the rows that are loaded beyond the window. A file first seen shortly
	// before the window can still hold its start, and one closing shortly after can still overlap it.
	selectionMargin = 24 * time.Hour

	archiveDirMode = 0o750
	manifestName   = "capture.json"
	manifestMode   = 0o640

	reasonLost = "lost"
	reasonGone = "no longer on CUCM"
)

var (
	// ErrInvalidRequest reports a capture request that cannot be run.
	ErrInvalidRequest = errors.New("capture: invalid request")
	// ErrNothingToCapture reports that no file overlaps the window.
	ErrNothingToCapture = errors.New("capture: no file overlaps the window")
	// ErrTooLarge reports a capture above the size limit.
	ErrTooLarge = errors.New("capture: larger than the size limit")
	// ErrBusy reports that the archive is locked by another capture or by the removal of old captures.
	ErrBusy = errors.New("capture: another capture is running or captures are being removed")
)

// Store is the part of the state store a capture reads.
type Store interface {
	FilesFirstSeen(ctx context.Context, cluster, node string, services []string, from, to time.Time) ([]state.FileRecord, error)
}

// Remote is the part of the CUCM client a capture uses.
type Remote interface {
	ListNodes(ctx context.Context, via string) ([]cucm.Node, error)
	SelectLogFiles(ctx context.Context, node, service string, w *cucm.TimeWindow) ([]cucm.RemoteFile, error)
	GetOneFile(ctx context.Context, node, absolutePath string) (io.ReadCloser, error)
}

// Buffer reads the files of the buffer.
type Buffer interface {
	// Open opens a stored file by its path relative to the data directory.
	Open(relPath string) (io.ReadCloser, error)
}

// Request is one capture. Node is "" for all nodes of the cluster. From and To are the window.
type Request struct {
	Cluster  string
	Node     string
	From, To time.Time
}

// Deps holds what Run works with. All fields are required. MaxBytes limits the size of one capture
// and MaxContentBytes the decoded size of one file.
type Deps struct {
	Store           Store
	Remote          Remote
	Buffer          Buffer
	ArchiveDir      string
	MaxBytes        int64
	MaxContentBytes int64
	Now             func() time.Time
	Log             *slog.Logger
}

// Missing is a file of the window that the capture could not get, with the reason.
type Missing struct {
	Node    string `json:"node"`
	Service string `json:"service"`
	Name    string `json:"name"`
	Reason  string `json:"reason"`
}

// Result describes a finished capture. Dir is its folder. Copied counts the files taken from the
// buffer and Fetched those fetched again from CUCM. Bytes is the size of the stored files.
type Result struct {
	ID      string
	Dir     string
	Copied  int
	Fetched int
	Missing []Missing
	Bytes   int64
}

// manifest is capture.json, the record of a capture. It lists names and reasons, never content.
type manifest struct {
	ID      string    `json:"id"`
	Cluster string    `json:"cluster"`
	Node    string    `json:"node"`
	From    string    `json:"from"`
	To      string    `json:"to"`
	Created string    `json:"created"`
	Copied  int       `json:"copied"`
	Fetched int       `json:"fetched"`
	Bytes   int64     `json:"bytes"`
	Missing []Missing `json:"missing"`
}

// Run copies the files of the window into a new folder below the archive.
//
// ctx stops the capture, d holds the dependencies and r is the request. A file still in the buffer
// is copied from there. A file the Agent has deleted is fetched again from CUCM if CUCM still lists
// the same version, and is reported missing otherwise. Nothing half-done stays: on any error the
// unfinished folder is removed.
//
// It returns the result. A file that cannot be had is reported in Result.Missing and is no error.
// Errors: ErrInvalidRequest, ErrNothingToCapture, ErrTooLarge (before or during the run), ErrBusy
// and cucm.ErrAuth, which stops the capture at once, and any failure to write the archive.
func Run(ctx context.Context, d Deps, r Request) (Result, error) {
	if err := validate(d, r); err != nil {
		return Result{}, err
	}
	if err := os.MkdirAll(d.ArchiveDir, archiveDirMode); err != nil {
		return Result{}, fmt.Errorf("capture: %w", err)
	}
	unlock, err := lockArchive(d.ArchiveDir)
	if err != nil {
		return Result{}, err
	}
	result, err := runLocked(ctx, d, r)
	return result, errors.Join(err, unlock())
}

func validate(d Deps, r Request) error {
	switch {
	case d.ArchiveDir == "":
		return fmt.Errorf("%w: the archive folder is not set", ErrInvalidRequest)
	case !names.Valid(r.Cluster):
		return fmt.Errorf("%w: the cluster name is not valid", ErrInvalidRequest)
	case r.Node != "" && !names.Valid(r.Node):
		return fmt.Errorf("%w: the node name is not valid", ErrInvalidRequest)
	case !r.From.Before(r.To):
		return fmt.Errorf("%w: the window must end after it starts", ErrInvalidRequest)
	}
	return nil
}

// runLocked runs the capture while the archive lock is held.
func runLocked(ctx context.Context, d Deps, r Request) (Result, error) {
	now := d.Now()
	id := newID(now, r.Cluster)
	selected, planned, err := plan(ctx, d, r)
	if err != nil {
		return Result{}, err
	}
	finalDir := filepath.Join(d.ArchiveDir, id)
	if _, err := os.Lstat(finalDir); err == nil {
		return Result{}, fmt.Errorf("capture: %s already exists", id)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return Result{}, fmt.Errorf("capture: %w", err)
	}
	partialDir := filepath.Join(d.ArchiveDir, partialPrefix+id)
	if err := os.Mkdir(partialDir, archiveDirMode); err != nil {
		return Result{}, fmt.Errorf("capture: %w", err)
	}
	result, err := fill(ctx, d, r, id, partialDir, now, selected, planned)
	if err == nil {
		err = os.Rename(partialDir, finalDir)
	}
	if err != nil {
		return Result{}, errors.Join(err, os.RemoveAll(partialDir))
	}
	result.ID, result.Dir = id, finalDir
	d.Log.Info("capture done", "capture", id, "path", finalDir, "copied", result.Copied,
		"fetched", result.Fetched, "missing", len(result.Missing), "bytes", result.Bytes)
	return result, nil
}

// plan selects the files of the window and checks the planned size before anything is written.
func plan(ctx context.Context, d Deps, r Request) ([]state.FileRecord, int64, error) {
	rows, err := d.Store.FilesFirstSeen(ctx, r.Cluster, r.Node, captureServices,
		r.From.Add(-selectionMargin), r.To.Add(selectionMargin))
	if err != nil {
		return nil, 0, fmt.Errorf("capture: %w", err)
	}
	selected := Select(rows, r.From, r.To)
	if len(selected) == 0 {
		return nil, 0, ErrNothingToCapture
	}
	planned := plannedBytes(selected)
	if planned > d.MaxBytes {
		return nil, 0, fmt.Errorf("%w: %d bytes planned, limit %d bytes", ErrTooLarge, planned, d.MaxBytes)
	}
	return selected, planned, nil
}

// plannedBytes sums the stored size of each stored file once, and the listed size of each file that
// has to be fetched. A lost file adds nothing.
func plannedBytes(rows []state.FileRecord) int64 {
	var total int64
	counted := make(map[string]bool, len(rows))
	for _, row := range rows {
		switch {
		case row.Status == state.StatusLost:
		case row.RelPath == "":
			total += row.Key.RemoteSize
		case !counted[row.RelPath]:
			counted[row.RelPath] = true
			total += row.StoredSize
		}
	}
	return total
}

// fill stores the files into the unfinished folder, then writes the manifest and removes the
// temporary and live areas of the spool.
func fill(ctx context.Context, d Deps, r Request, id, dir string, now time.Time, selected []state.FileRecord, planned int64) (Result, error) {
	files, err := spool.New(dir)
	if err != nil {
		return Result{}, err
	}
	d.Log.Info("capture started", "capture", id, "cluster", r.Cluster, "node", r.Node,
		"from", r.From.UTC().Format(time.RFC3339), "to", r.To.UTC().Format(time.RFC3339),
		"files", len(selected), "planned_bytes", planned)
	run := &session{
		deps: d, request: r, files: files, now: now,
		listings: make(map[listingKey]listing), blocked: make(map[string]string),
		result: Result{Missing: []Missing{}},
	}
	for _, row := range selected {
		if err := run.take(ctx, row); err != nil {
			return Result{}, err
		}
	}
	for _, folder := range []string{spool.TempArea, spool.LiveArea} {
		if err := os.RemoveAll(filepath.Join(dir, folder)); err != nil {
			return Result{}, fmt.Errorf("capture: %w", err)
		}
	}
	if err := writeManifest(dir, id, run); err != nil {
		return Result{}, err
	}
	return run.result, nil
}

func writeManifest(dir, id string, run *session) error {
	data, err := json.MarshalIndent(manifest{
		ID: id, Cluster: run.request.Cluster, Node: run.request.Node,
		From:    run.request.From.UTC().Format(time.RFC3339),
		To:      run.request.To.UTC().Format(time.RFC3339),
		Created: run.now.UTC().Format(time.RFC3339),
		Copied:  run.result.Copied, Fetched: run.result.Fetched, Bytes: run.result.Bytes,
		Missing: run.result.Missing,
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("capture: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, manifestName), data, manifestMode); err != nil {
		return fmt.Errorf("capture: %w", err)
	}
	return nil
}

// listingKey and listing cache the full listing of one service of one node for the run.
type listingKey struct{ node, service string }

type listing struct {
	files []cucm.RemoteFile
	err   error
}

// session is the state of one capture while it fills the folder.
type session struct {
	deps    Deps
	request Request
	files   *spool.Spool
	now     time.Time
	result  Result

	nodesListed bool
	listings    map[listingKey]listing
	// blocked maps a node to the error that stopped the calls to it.
	blocked map[string]string
}

// take gets one file. It returns an error only if the whole capture must stop.
func (s *session) take(ctx context.Context, row state.FileRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if row.Status == state.StatusLost {
		s.missing(row, reasonLost)
		return nil
	}
	handled, err := s.fromBuffer(ctx, row)
	if handled || err != nil {
		return err
	}
	return s.fromCUCM(ctx, row)
}

// fromBuffer copies a file that is still in the buffer. handled is false if the file is not there.
func (s *session) fromBuffer(ctx context.Context, row state.FileRecord) (handled bool, err error) {
	inBuffer := row.RelPath != "" && !strings.HasSuffix(row.RelPath, names.ClosedSuffix) &&
		(row.Status == state.StatusStored || row.Status == state.StatusEvicting)
	if !inBuffer {
		return false, nil
	}
	body, err := s.deps.Buffer.Open(row.RelPath)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return true, s.fileFailure(ctx, row, err)
	}
	name := strings.TrimSuffix(row.Name, names.ClosedSuffix)
	stored, err := s.put(row, name, body, spool.EncodingPlain, row.StoredSize)
	if err != nil {
		return true, s.fileFailure(ctx, row, err)
	}
	s.result.Copied++
	return true, s.count(stored)
}

// fromCUCM fetches a file again if CUCM still lists the version of the row. CUCM reuses names, so
// the same path alone is no proof.
func (s *session) fromCUCM(ctx context.Context, row state.FileRecord) error {
	node := row.Key.Node
	if reason, stopped := s.blocked[node]; stopped {
		s.missing(row, reason)
		return nil
	}
	if err := s.learnNodes(ctx); err != nil {
		return err
	}
	listed, err := s.list(ctx, node, row.Service)
	if err != nil {
		return s.fileFailure(ctx, row, err)
	}
	if !slices.ContainsFunc(listed, func(file cucm.RemoteFile) bool { return sameVersion(row.Key, file) }) {
		s.missing(row, reasonGone)
		return nil
	}
	body, err := s.deps.Remote.GetOneFile(ctx, node, row.Key.RemotePath)
	if err != nil {
		return s.fileFailure(ctx, row, err)
	}
	stored, err := s.put(row, row.Name, body, spool.EncodingFor(row.Name), row.Key.RemoteSize)
	if err != nil {
		return s.fileFailure(ctx, row, err)
	}
	s.result.Fetched++
	return s.count(stored)
}

func sameVersion(key state.FileKey, file cucm.RemoteFile) bool {
	return file.AbsolutePath == key.RemotePath && file.ModifiedDate == key.RemoteModified && file.Size == key.RemoteSize
}

// learnNodes asks the Publisher for the node list once, so that the client knows the host names of
// the nodes. A failure is logged and the fetches go on, except a rejected login.
func (s *session) learnNodes(ctx context.Context) error {
	if s.nodesListed {
		return nil
	}
	s.nodesListed = true
	_, err := s.deps.Remote.ListNodes(ctx, "")
	if errors.Is(err, cucm.ErrAuth) {
		return fmt.Errorf("capture: %w", err)
	}
	if err != nil {
		s.deps.Log.Warn("capture node list failed", "error", err)
	}
	return nil
}

// list returns the full listing of a service on a node, one request per run.
func (s *session) list(ctx context.Context, node, service string) ([]cucm.RemoteFile, error) {
	key := listingKey{node: node, service: service}
	if cached, ok := s.listings[key]; ok {
		return cached.files, cached.err
	}
	files, err := s.deps.Remote.SelectLogFiles(ctx, node, service, nil)
	s.listings[key] = listing{files: files, err: err}
	return files, err
}

// fileFailure handles the error of one file. A rejected login stops the capture, so that the login
// is not tried again. Throttling and unavailability also stop the calls to the node. Only an
// error that belongs to the file or to its source costs just this file. Every other error, such as
// a full or read-only archive or a cancelled context, stops the capture, because the capture would
// otherwise look complete with files missing for a reason that is not theirs.
func (s *session) fileFailure(ctx context.Context, row state.FileRecord, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("capture: %w", ctx.Err())
	}
	switch {
	case errors.Is(err, cucm.ErrThrottled), errors.Is(err, cucm.ErrUnavailable):
		s.blocked[row.Key.Node] = err.Error()
	case !errkind.BelongsToFile(err): // includes cucm.ErrAuth
		return fmt.Errorf("capture: %w", err)
	}
	s.missing(row, err.Error())
	return nil
}

// put stores one source in the folder and closes it. The day is the one of the file in the buffer, so
// the paths are those of the buffer.
func (s *session) put(row state.FileRecord, name string, src io.ReadCloser, encoding spool.Encoding, expectedSize int64) (spool.Stored, error) {
	defer src.Close()
	ref := spool.FileRef{
		Cluster: s.request.Cluster, Node: row.Key.Node, Service: row.Service, Name: name,
		Day: dayOf(row.RelPath, s.now), RemotePath: row.Key.RemotePath,
	}
	return s.files.Put(ref, src, spool.PutOptions{
		Encoding: encoding, ExpectedSourceSize: expectedSize, MaxContentBytes: s.deps.MaxContentBytes,
	})
}

// dayOf returns the storage day of a path in the buffer, or fallback if there is none.
func dayOf(relPath string, fallback time.Time) time.Time {
	if day, ok := spool.StoredDay(relPath); ok {
		return day
	}
	return fallback
}

// count adds a stored file to the size and stops the capture above the limit. A reused file adds
// nothing, because it was already there.
func (s *session) count(stored spool.Stored) error {
	if !stored.Reused {
		s.result.Bytes += stored.Size
	}
	if s.result.Bytes > s.deps.MaxBytes {
		return fmt.Errorf("%w: more than %d bytes written", ErrTooLarge, s.deps.MaxBytes)
	}
	return nil
}

func (s *session) missing(row state.FileRecord, reason string) {
	s.result.Missing = append(s.result.Missing, Missing{
		Node: row.Key.Node, Service: row.Service, Name: row.Name, Reason: reason,
	})
	s.deps.Log.Warn("capture file missing", "node", row.Key.Node, "service", row.Service,
		"name", row.Name, "reason", reason)
}
