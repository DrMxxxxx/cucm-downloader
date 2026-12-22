package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// captureSetup is a data directory, a state directory with a database and an archive path.
type captureSetup struct {
	dir     string
	data    string
	state   string
	archive string
}

// newCaptureSetup creates the folders the capture command needs: data/logs and a state database.
func newCaptureSetup(t *testing.T) captureSetup {
	t.Helper()
	dir := t.TempDir()
	s := captureSetup{dir: dir, data: filepath.Join(dir, "data"), state: filepath.Join(dir, "state"), archive: filepath.Join(dir, "archive")}
	mustMkdir(t, filepath.Join(s.data, "logs"))
	mustMkdir(t, s.state)
	store, err := state.Open(filepath.Join(s.state, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	return s
}

// config writes a configuration with one enabled cluster, cucm1. archiveLine is the line for
// archive_dir, or "" to leave the capture off.
func (s captureSetup) config(t *testing.T, archiveLine string) string {
	t.Helper()
	mustWrite(t, filepath.Join(s.dir, "user"), "axl-user\n")
	mustWrite(t, filepath.Join(s.dir, "password"), "synthetic-password\n")
	content := "data_dir: " + s.data + "\nstate_dir: " + s.state + "\n" + archiveLine + `
clusters:
  - name: cucm1
    enabled: true
    publisher: cucm1.example.test
    soap_port: 8443
    username_file: ` + filepath.Join(s.dir, "user") + `
    password_file: ` + filepath.Join(s.dir, "password") + `
    insecure_skip_verify: true
    services:
      - name: Cisco CallManager
        list_interval: 60s
        priority: 1
`
	path := filepath.Join(s.dir, "config.yaml")
	mustWrite(t, path, content)
	return path
}

const (
	window      = "--from=2026-11-18T10:00:00+01:00"
	windowEnd   = "--to=2026-11-18T13:00:00+01:00"
	sdlContent  = "10000001.000 |09:59:00.000 |FileHead |UTC:+00:00,Date: 2026/11/18, AppName: CCM\nrecord\n"
	storedRel   = "logs/cucm1/n1/CiscoCallManager/2026-11-18/SDL001_100_000001~h20261118T095900000+0000.txt"
	firstSeenAt = "2026-11-18T10:30:00Z"
)

// seedStoredFile records one stored SDL file in the state database and puts its bytes into the
// buffer. It is first seen at 10:30 UTC, inside the window of the tests (09:00 to 12:00 UTC).
func (s captureSetup) seedStoredFile(t *testing.T) {
	t.Helper()
	store, err := state.Open(filepath.Join(s.state, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	seen, err := time.Parse(time.RFC3339, firstSeenAt)
	if err != nil {
		t.Fatal(err)
	}
	key := state.FileKey{Cluster: "cucm1", Node: "n1", RemotePath: "/var/log/active/cm/trace/ccm/sdl/SDL001_100_000001.txt.gz", RemoteModified: "m1", RemoteSize: 99}
	file := state.DiscoveredFile{Key: key, Service: "Cisco CallManager", Name: "SDL001_100_000001.txt.gz", Priority: 1}
	if _, err := store.Discover(ctx, []state.DiscoveredFile{file}, false, seen); err != nil {
		t.Fatal(err)
	}
	info := state.StoredInfo{RelPath: storedRel, SHA256: "x", Size: int64(len(sdlContent))}
	if err := store.MarkStored(ctx, key, info, seen); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(s.data, filepath.FromSlash(storedRel))
	mustMkdir(t, filepath.Dir(path))
	mustWrite(t, path, sdlContent)
}

func TestCapture_WithoutArchiveDir_ExitsWith78AndWritesNothing(t *testing.T) {
	// Catches: a capture that runs while it is off (the default), or that exits with 1 (a restart
	// loop in a supervisor) or 2 (usage) instead of 78 (EX_CONFIG). The window is valid.
	s := newCaptureSetup(t)
	configPath := s.config(t, "")
	code, stdout, stderr := execute("capture", "--config", configPath, window, windowEnd)
	if code != 78 {
		t.Fatalf("exit = %d, want 78; stderr: %s", code, stderr)
	}
	if !strings.Contains(stderr, "archive_dir is not set") || stdout != "" {
		t.Fatalf("stdout %q, stderr %q", stdout, stderr)
	}
	if _, err := os.Stat(s.archive); !os.IsNotExist(err) {
		t.Fatalf("the archive folder exists: %v", err)
	}
}

func TestCapture_ArchiveInsideDataDir_ExitsWith78(t *testing.T) {
	// Catches: the folder rule not enforced for the command (the capture inside the buffer).
	s := newCaptureSetup(t)
	configPath := s.config(t, "archive_dir: "+filepath.Join(s.data, "archive"))
	code, _, stderr := execute("capture", "--config", configPath, window, windowEnd)
	if code != 78 || !strings.Contains(stderr, "archive_dir") {
		t.Fatalf("exit = %d, want 78 naming archive_dir; stderr: %s", code, stderr)
	}
}

func TestCapture_BadWindowArguments_ExitWith2(t *testing.T) {
	// Catches: a missing or malformed window that is run or exits with another code. The offset is
	// required, so that a window is never read in the zone of the host.
	s := newCaptureSetup(t)
	configPath := s.config(t, "archive_dir: "+s.archive)
	cases := map[string][]string{
		"no-from":            {windowEnd},
		"no-to":              {window},
		"no-window":          {},
		"from-without-zone":  {"--from=2026-11-18T10:00:00", windowEnd},
		"to-without-zone":    {window, "--to=2026-11-18T13:00:00"},
		"from-is-a-date":     {"--from=2026-11-18", windowEnd},
		"to-is-text":         {window, "--to=tomorrow"},
		"from-with-space":    {"--from=2026-11-18 10:00:00+01:00", windowEnd},
		"unexpected-operand": {window, windowEnd, "extra"},
		"unknown-flag":       {window, windowEnd, "--all"},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			code, _, stderr := execute(append([]string{"capture", "--config", configPath}, args...)...)
			if code != 2 || !strings.Contains(stderr, "usage:") {
				t.Fatalf("exit = %d, want 2 with the usage text; stderr: %s", code, stderr)
			}
			if _, err := os.Stat(s.archive); !os.IsNotExist(err) {
				t.Fatalf("the archive folder exists: %v", err)
			}
		})
	}
}

func TestCapture_FilesInTheBuffer_ExitsWith0AndWritesTheCapture(t *testing.T) {
	// Catches: a capture that does not copy the file, a window read without its offset (10:00 at
	// +01:00 is 09:00 UTC), a node or cluster mix-up, content in the log, and an exit code other than
	// 0 on success. The file is first seen at 10:30 UTC and in the buffer, so no CUCM call is made.
	s := newCaptureSetup(t)
	s.seedStoredFile(t)
	configPath := s.config(t, "archive_dir: "+s.archive)

	code, stdout, stderr := execute("capture", "--config", configPath, window, windowEnd, "--node", "n1")

	if code != 0 {
		t.Fatalf("exit = %d; stderr: %s", code, stderr)
	}
	list, err := os.ReadDir(s.archive)
	if err != nil {
		t.Fatal(err)
	}
	var folders []string
	for _, entry := range list {
		if entry.Name() != ".lock" {
			folders = append(folders, entry.Name())
		}
	}
	if len(folders) != 1 || !strings.HasPrefix(folders[0], "capture-") || !strings.HasSuffix(folders[0], "Z-cucm1") {
		t.Fatalf("archive holds %v, want one capture-<time>Z-cucm1", folders)
	}
	folder := filepath.Join(s.archive, folders[0])
	copied, err := os.ReadFile(filepath.Join(folder, filepath.FromSlash(storedRel)))
	if err != nil || string(copied) != sdlContent {
		t.Fatalf("copied file = %q, %v", copied, err)
	}
	manifest, err := os.ReadFile(filepath.Join(folder, "capture.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"cluster": "cucm1"`, `"node": "n1"`, `"from": "2026-11-18T09:00:00Z"`,
		`"to": "2026-11-18T12:00:00Z"`, `"copied": 1`, `"fetched": 0`} {
		if !strings.Contains(string(manifest), want) {
			t.Fatalf("capture.json lacks %s:\n%s", want, manifest)
		}
	}
	if !strings.Contains(stdout, `"msg":"capture done"`) || strings.Contains(stdout+stderr, "record") {
		t.Fatalf("stdout = %q (stderr %q)", stdout, stderr)
	}
}

func TestCapture_OtherNode_ExitsWith1BecauseNothingOverlaps(t *testing.T) {
	// Catches: the --node filter ignored (the file of n1 would be captured for n2), and an empty
	// selection that exits with 0 or leaves a folder.
	s := newCaptureSetup(t)
	s.seedStoredFile(t)
	configPath := s.config(t, "archive_dir: "+s.archive)
	code, _, stderr := execute("capture", "--config", configPath, window, windowEnd, "--node", "n2")
	if code != 1 || !strings.Contains(stderr, "no file overlaps the window") {
		t.Fatalf("exit = %d, want 1; stderr: %s", code, stderr)
	}
	list, err := os.ReadDir(s.archive)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range list {
		names = append(names, entry.Name())
	}
	if !reflect.DeepEqual(names, []string{".lock"}) {
		t.Fatalf("archive holds %v, want only .lock", names)
	}
}

func TestCapture_ArchiveCannotBeWritten_ExitsWith1AndNotWith78(t *testing.T) {
	// Catches: a write failure of the archive that exits with 0 (a capture that looks done) or 78
	// (the configuration is fine, so a restart might help). The parent of archive_dir is a file,
	// which no user can write below, root included.
	s := newCaptureSetup(t)
	s.seedStoredFile(t)
	blocker := filepath.Join(s.dir, "blocker")
	mustWrite(t, blocker, "x")
	configPath := s.config(t, "archive_dir: "+filepath.Join(blocker, "archive"))
	code, _, stderr := execute("capture", "--config", configPath, window, windowEnd)
	if code != 1 || stderr == "" {
		t.Fatalf("exit = %d, want 1 with a message; stderr: %q", code, stderr)
	}
}

func TestCapture_WindowEndsBeforeItStarts_ExitsWith1(t *testing.T) {
	// Catches: an invalid window that is run (it passes the flag check, because both ends are valid
	// times, and is refused by the capture).
	s := newCaptureSetup(t)
	s.seedStoredFile(t)
	configPath := s.config(t, "archive_dir: "+s.archive)
	code, _, stderr := execute("capture", "--config", configPath, "--from=2026-11-18T13:00:00+01:00", "--to=2026-11-18T10:00:00+01:00")
	if code != 1 || !strings.Contains(stderr, "the window must end after it starts") {
		t.Fatalf("exit = %d; stderr: %s", code, stderr)
	}
}

func TestCapture_UnknownCluster_ExitsWith1(t *testing.T) {
	// Catches: a capture of the wrong cluster when --cluster names one that does not exist.
	s := newCaptureSetup(t)
	configPath := s.config(t, "archive_dir: "+s.archive)
	code, _, stderr := execute("capture", "--config", configPath, window, windowEnd, "--cluster", "nope")
	if code != 1 || !strings.Contains(stderr, `no enabled cluster named "nope"`) {
		t.Fatalf("exit = %d; stderr: %s", code, stderr)
	}
}
