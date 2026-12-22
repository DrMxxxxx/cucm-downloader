package spool_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

// link creates logs/<name> as a symbolic link to target below the root of the spool.
func link(t *testing.T, root, name, target string) {
	t.Helper()
	if err := os.Symlink(target, filepath.Join(root, "logs", name)); err != nil {
		t.Fatal(err)
	}
}

func TestOpen_DanglingLinkWithATargetOutsideTheRoot_IsOutsideRootAndNotMissing(t *testing.T) {
	// Catches: the "missing target stays ErrNotExist" exception of Open applied to a link that
	// leaves the root. Such a link must not be reported as a plain missing file, or the guard
	// hides an escape. The link points out of the root, to a file that does not exist.
	cases := []struct {
		name   string
		target func(outside string) string
	}{
		{"absolute", func(outside string) string { return filepath.Join(outside, "nope") }},
		// root/logs/dangling -> ../../nope resolves to the parent of the root.
		{"relative", func(string) string { return filepath.Join("..", "..", "nope") }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, root := newSpool(t)
			link(t, root, "dangling", c.target(t.TempDir()))
			body, err := s.Open("logs/dangling")
			if body != nil {
				body.Close()
			}
			if !errors.Is(err, spool.ErrOutsideRoot) {
				t.Fatalf("err = %v, want ErrOutsideRoot", err)
			}
			if errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("err = %v, an escape must not look like a missing file", err)
			}
		})
	}
}

func TestOpen_DanglingLinkInsideTheRoot_IsMissingAndNotOutsideRoot(t *testing.T) {
	// Catches: a link that stays in the root and points to a deleted file reported as
	// ErrOutsideRoot. The capture must treat it like any file the Agent deleted.
	s, root := newSpool(t)
	link(t, root, "dangling", "gone.txt")
	body, err := s.Open("logs/dangling")
	if body != nil {
		body.Close()
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want fs.ErrNotExist", err)
	}
	if errors.Is(err, spool.ErrOutsideRoot) {
		t.Fatalf("err = %v, a link inside the root is no escape", err)
	}
}

func TestOpen_LinkInsideTheRootToAFileInsideTheRoot_ReturnsItsContent(t *testing.T) {
	// Catches: a guard that refuses every link, also one that stays inside the root.
	s, root := newSpool(t)
	if err := os.WriteFile(filepath.Join(root, "logs", "real.txt"), []byte("inside"), 0o600); err != nil {
		t.Fatal(err)
	}
	link(t, root, "alias.txt", "real.txt")
	body, err := s.Open("logs/alias.txt")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := readAll(t, body); got != "inside" {
		t.Fatalf("content = %q, want inside", got)
	}
}

func TestRemove_LastSegmentLinkToAFileOutsideTheRoot_RemovesOnlyTheLink(t *testing.T) {
	// Catches: Remove that follows the final link and deletes the foreign file, and one that
	// refuses to remove the link itself (includeLast wrongly true for Remove).
	s, root := newSpool(t)
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "victim"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	link(t, root, "file-link", filepath.Join(outside, "victim"))
	if err := s.Remove("logs/file-link"); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(root, "logs", "file-link")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the link is still there: %v", err)
	}
	if got := readFile(t, outside, "victim"); got != "keep" {
		t.Fatalf("victim = %q, want keep", got)
	}
}

func TestExists_LastSegmentLink_IsTrueForOutsideAndDanglingTargets(t *testing.T) {
	// Catches: Exists that follows the final link (a dangling or outside link reported as missing
	// or as ErrOutsideRoot). Exists looks at the entry itself, so a link is there.
	s, root := newSpool(t)
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	link(t, root, "to-file", filepath.Join(outside, "secret"))
	link(t, root, "dangling", filepath.Join(outside, "nope"))
	for _, rel := range []string{"logs/to-file", "logs/dangling"} {
		t.Run(rel, func(t *testing.T) {
			ok, err := s.Exists(rel)
			if err != nil || !ok {
				t.Fatalf("Exists = %v, %v, want true, nil", ok, err)
			}
		})
	}
}

func TestRemove_FailureOnAnInRootLastSegmentLink_ReturnsTheOriginalError(t *testing.T) {
	// Catches: a Remove failure on a link that stays in the root dressed up as ErrOutsideRoot
	// (includeLast wrongly true for Remove), which hides the real cause such as a permission error.
	if os.Geteuid() == 0 {
		t.Skip("running as root: a read-only folder does not stop root, so the permission error cannot be produced")
	}
	s, root := newSpool(t)
	if err := os.WriteFile(filepath.Join(root, "logs", "real.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "logs", "locked")
	if err := os.Mkdir(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("..", "real.txt"), filepath.Join(dir, "alias")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o750) })
	err := s.Remove("logs/locked/alias")
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("err = %v, want fs.ErrPermission", err)
	}
	if errors.Is(err, spool.ErrOutsideRoot) {
		t.Fatalf("err = %v, an in-root link is no escape", err)
	}
}

func TestOpen_PathBelowARegularFile_KeepsItsOwnErrorAndIsNotOutsideRoot(t *testing.T) {
	// Catches: a guard in Open that turns every error into ErrOutsideRoot without asking whether
	// the path crosses a link. logs/real.txt is a plain file, so logs/real.txt/x fails with "not a
	// directory", and no link is involved.
	s, root := newSpool(t)
	if err := os.WriteFile(filepath.Join(root, "logs", "real.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	body, err := s.Open("logs/real.txt/x")
	if body != nil {
		body.Close()
	}
	if err == nil || errors.Is(err, spool.ErrOutsideRoot) || errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want the not-a-directory error, neither ErrOutsideRoot nor ErrNotExist", err)
	}
	if !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("err = %v, want syscall.ENOTDIR", err)
	}
}

// linkAbs creates the symbolic link at path (below root) that points to the absolute target.
func linkAbs(t *testing.T, path, target string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
}

func TestPut_SymlinkedFolderPointingOutsideTheRoot_IsRefusedAndWritesNothingOutside(t *testing.T) {
	// Catches: a Put that follows a link in the service or day folder (os.Link on a joined path)
	// and stores the file in a folder outside the spool, or reports a plain error instead of
	// ErrOutsideRoot. Folder names come from buffer-contract.md: logs/<cluster>/<node>/<service
	// without spaces>/<UTC day>/.
	cases := []struct {
		name string
		link string // path of the link below the root
	}{
		{"day folder", "logs/c1/n1/CiscoCallManager/2026-11-06"},
		{"service folder", "logs/c1/n1/CiscoCallManager"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, root := newSpool(t)
			outside := t.TempDir()
			linkAbs(t, filepath.Join(root, filepath.FromSlash(c.link)), outside)
			stored, err := s.Put(ref("a.txt"), strings.NewReader("abc"), plain(3))
			if !errors.Is(err, spool.ErrOutsideRoot) {
				t.Fatalf("err = %v, want ErrOutsideRoot", err)
			}
			if stored != (spool.Stored{}) {
				t.Fatalf("stored = %+v, want the zero value", stored)
			}
			if got := entries(t, outside, "."); len(got) != 0 {
				t.Fatalf("files written outside the root: %v", got)
			}
			if got := entries(t, root, ".tmp"); len(got) != 0 {
				t.Fatalf(".tmp is not empty: %v", got)
			}
		})
	}
}

func TestPut_LinkAtTheFinalNamePointingToAnOutsideFile_StoresUnderTheHashNameAndKeepsTheOutsideFile(t *testing.T) {
	// Catches: a Put that treats the link as "name taken by the same content" and reuses it, one
	// that writes through the link and overwrites the foreign file, and one that fails. The
	// outside file has the same size and the same bytes as the new content, so only the
	// "not a regular file" rule keeps the link from being reused. "abc" has the SHA-256
	// ba7816bf8f01cf... (sha256sum), so the collision name is a~ba7816bf.txt (buffer-contract.md 2.2).
	s, root := newSpool(t)
	outside := t.TempDir()
	victim := filepath.Join(outside, "victim")
	if err := os.WriteFile(victim, []byte("abc"), 0o600); err != nil {
		t.Fatal(err)
	}
	linkAbs(t, filepath.Join(root, dayDir, "a.txt"), victim)
	stored, err := s.Put(ref("a.txt"), strings.NewReader("abc"), plain(3))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if want := dayDir + "/a~ba7816bf.txt"; stored.RelPath != want {
		t.Fatalf("RelPath = %q, want %q", stored.RelPath, want)
	}
	if stored.Reused {
		t.Fatal("Reused = true, a link must not count as the stored file")
	}
	if got := readFile(t, root, stored.RelPath); got != "abc" {
		t.Fatalf("stored content = %q, want abc", got)
	}
	info, err := os.Lstat(filepath.Join(root, stored.RelPath))
	if err != nil || !info.Mode().IsRegular() {
		t.Fatalf("stored entry: mode=%v err=%v, want a regular file", info, err)
	}
	if got := entries(t, outside, "."); len(got) != 1 || got[0] != "victim" {
		t.Fatalf("outside folder = %v, want only victim", got)
	}
	if got := readFile(t, outside, "victim"); got != "abc" {
		t.Fatalf("victim = %q, want abc", got)
	}
	if got := entries(t, root, ".tmp"); len(got) != 0 {
		t.Fatalf(".tmp is not empty: %v", got)
	}
}

func TestPut_LinkAtTheFinalNameToAnOutsideFileWithOtherContent_KeepsTheOutsideFileUnchanged(t *testing.T) {
	// Catches: a write through the link at the final name that replaces the foreign file's bytes.
	s, root := newSpool(t)
	outside := t.TempDir()
	victim := filepath.Join(outside, "victim")
	if err := os.WriteFile(victim, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	linkAbs(t, filepath.Join(root, dayDir, "a.txt"), victim)
	stored, err := s.Put(ref("a.txt"), strings.NewReader("abc"), plain(3))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if want := dayDir + "/a~ba7816bf.txt"; stored.RelPath != want {
		t.Fatalf("RelPath = %q, want %q", stored.RelPath, want)
	}
	if got := readFile(t, outside, "victim"); got != "keep me" {
		t.Fatalf("victim = %q, want keep me", got)
	}
}

func TestPut_AllFolderLevelsNew_CreatesThemAndStoresTheFile(t *testing.T) {
	// Catches: a makeDirs/root.MkdirAll port that fails when cluster, node, service and day
	// folders are all missing, or that leaves a level out. The names follow
	// buffer-contract.md: logs/c1/n1/CiscoCallManager/2026-11-06/a.txt (modes are covered by
	// the umask test).
	s, root := newSpool(t)
	if got := entries(t, root, "logs"); len(got) != 0 {
		t.Fatalf("precondition: logs/ = %v, want empty", got)
	}
	stored, err := s.Put(ref("a.txt"), strings.NewReader("abc"), plain(3))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if want := dayDir + "/a.txt"; stored.RelPath != want {
		t.Fatalf("RelPath = %q, want %q", stored.RelPath, want)
	}
	want := []string{
		"logs/c1",
		"logs/c1/n1",
		"logs/c1/n1/CiscoCallManager",
		"logs/c1/n1/CiscoCallManager/2026-11-06",
		"logs/c1/n1/CiscoCallManager/2026-11-06/a.txt",
	}
	got := entries(t, root, "logs")
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("logs/ = %v, want %v", got, want)
	}
	if got := readFile(t, root, stored.RelPath); got != "abc" {
		t.Fatalf("content = %q, want abc", got)
	}
}
