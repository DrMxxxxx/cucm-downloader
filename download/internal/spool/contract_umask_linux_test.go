//go:build linux

package spool_test

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestPut_FolderBelowTheRoot_CreatesFoldersWith0770AndTheFileWith0640(t *testing.T) {
	// Section 3: every folder below logs/, <dir> folders included, has mode 0770 and files 0640. The
	// service runs with umask 007 (cmd/cucm-downloader/service.go), which the test sets for itself
	// and restores, so the result does not depend on the umask of the machine.
	// Catches: <dir> folders created with a mode that drops group write (the Agent could not delete
	// the files it has read), and a file mode other than 0640 below a <dir>.
	old := syscall.Umask(0o007)
	defer syscall.Umask(old)
	s, root := newSpool(t)
	stored := putAt(t, s, "Cisco Tomcat", "x.log", tomcatRoot+"a/b/x.log", "x\n")
	if want := contractTomcatDir + "a/b/x.log"; stored.RelPath != want {
		t.Fatalf("stored at %s, want %s", stored.RelPath, want)
	}
	for _, folder := range []string{contractTomcatDir + "a", contractTomcatDir + "a/b"} {
		info, err := os.Stat(filepath.Join(root, folder))
		if err != nil || info.Mode().Perm() != 0o770 {
			t.Fatalf("%s: mode %v, err %v, want 0770", folder, info.Mode().Perm(), err)
		}
	}
	info, err := os.Stat(filepath.Join(root, stored.RelPath))
	if err != nil || info.Mode().Perm() != 0o640 {
		t.Fatalf("file: mode %v, err %v, want 0640", info.Mode().Perm(), err)
	}
}
