package logsync_test

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

const (
	noHeadWarning = "sdl file stored without head stamp, timestamps are estimated"
	// marker is invented text that must never reach a log line (names only, no content).
	marker = "invented-body-marker-7c1f"
	head   = "10000001.000 |08:50:30.400 |FileHead |UTC:+00:00,Date: 2019/03/14, AppName: CCM, AppId: 100\n"
)

// noContentInLogs fails if any log record holds the marker, in its message or in an attribute.
func noContentInLogs(t *testing.T, r *rig) {
	t.Helper()
	for _, record := range r.logs.Records() {
		if strings.Contains(record.Msg, marker) || strings.Contains(fmt.Sprint(record.Attrs), marker) {
			t.Fatalf("log record %q holds file content: %v", record.Msg, record.Attrs)
		}
	}
}

func TestDownload_SDLFileWithoutHead_WarnsOnceWithNamesOnly(t *testing.T) {
	// Catches: no warning for an unstamped SDL file, a warning per poll instead of per download,
	// a wrong level, extra attributes (such as file content or the remote path), and content in the log.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.add(svcCM, sdlName(1), sdlPath(1), "d1", "60647654.000 |08:50:35.000 |AppInfo  |"+marker+"\n")
		w := start(r.syncer(nil), "n1")
		settle(130 * time.Second) // two polls: the stored file is not fetched again
		if row := r.only(sdlPath(1)); row.Status != "stored" {
			t.Fatalf("row = %+v", row)
		}
		warnings := r.logs.Find(noHeadWarning)
		if len(warnings) != 1 {
			t.Fatalf("%d warnings, want exactly 1: %+v", len(warnings), warnings)
		}
		got := warnings[0]
		wantAttrs := map[string]any{"cluster": "c1", "node": "n1", "file": sdlName(1)}
		if got.Level != slog.LevelWarn || fmt.Sprint(got.Attrs) != fmt.Sprint(wantAttrs) {
			t.Fatalf("warning = level %v attrs %v, want WARN and %v", got.Level, got.Attrs, wantAttrs)
		}
		noContentInLogs(t, r)
		_ = w.stop(t)
	})
}

func TestDownload_SDLFileWithHead_LogsNoStampWarning(t *testing.T) {
	// Catches: a warning that ignores Stamped and fires for every SDL file.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.add(svcCM, sdlName(1), sdlPath(1), "d1", head+"60647654.000 |08:50:35.000 |AppInfo  |"+marker+"\n")
		w := start(r.syncer(nil), "n1")
		settle(10 * time.Second)
		if row := r.only(sdlPath(1)); row.Status != "stored" || !strings.Contains(row.RelPath, "~h20190314T085030400+0000") {
			t.Fatalf("row = %+v, want a stored file with the stamp in its name", row)
		}
		if got := r.logs.Find(noHeadWarning); len(got) != 0 {
			t.Fatalf("%d warnings for a stamped SDL file: %+v", len(got), got)
		}
		noContentInLogs(t, r)
		_ = w.stop(t)
	})
}

func TestDownload_NonSDLFileWithoutHead_LogsNoStampWarning(t *testing.T) {
	// Catches: a warning for files that are not SDL files, which never have a head.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.add(svcCM, "a.gz", "/trace/a.gz", "m1", "plain log "+marker+"\n")
		w := start(r.syncer(nil), "n1")
		settle(10 * time.Second)
		if row := r.only("/trace/a.gz"); row.Status != "stored" {
			t.Fatalf("row = %+v", row)
		}
		if got := r.logs.Find(noHeadWarning); len(got) != 0 {
			t.Fatalf("%d warnings for a non-SDL file: %+v", len(got), got)
		}
		noContentInLogs(t, r)
		_ = w.stop(t)
	})
}

func TestDownload_TwoSDLFilesOneWithHead_WarnsOnlyForTheOneWithout(t *testing.T) {
	// Catches: a warning that names the wrong file, or one that is shared between files.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.add(svcCM, sdlName(1), sdlPath(1), "d1", head+"x\n")
		r.remote.add(svcCM, sdlName(2), sdlPath(2), "d2", "no head here\n")
		w := start(r.syncer(nil), "n1")
		settle(10 * time.Second)
		warnings := r.logs.Find(noHeadWarning)
		if len(warnings) != 1 || warnings[0].Attrs["file"] != sdlName(2) {
			t.Fatalf("warnings = %+v, want one for %s", warnings, sdlName(2))
		}
		_ = w.stop(t)
	})
}

const folderDroppedWarning = "folder of the file breaks the buffer contract, stored without it"

func TestDownload_FileInAFolderBelowTheLogRoot_KeepsTheFolder(t *testing.T) {
	// Catches: the remote path not handed to the spool, so a file of a second Tomcat instance lands in
	// the day folder (gap G5), and a warning for a folder that follows the contract.
	inBubble(t, tomcatOnly, func(t *testing.T, r *rig) {
		r.remote.add(svcTC, "catalina.log.gz", "/var/log/active/tomcat/logs/axl-tomcat/catalina.log.gz", "m1", "tomcat\n")
		w := start(r.syncer(nil), "n1")
		settle(10 * time.Second)
		row := r.only("/var/log/active/tomcat/logs/axl-tomcat/catalina.log.gz")
		if row.Status != "stored" || !strings.HasSuffix(row.RelPath, "/axl-tomcat/catalina.log") {
			t.Fatalf("row = %+v, want a stored file below axl-tomcat/", row)
		}
		if got := r.logs.Find(folderDroppedWarning); len(got) != 0 {
			t.Fatalf("%d warnings for a valid folder: %+v", len(got), got)
		}
		_ = w.stop(t)
	})
}

func TestDownload_FolderThatBreaksTheContract_WarnsWithTheRemotePath(t *testing.T) {
	// Catches: a FolderDropped result that is ignored (the origin vanishes without a trace), a warning
	// without the remote path that would explain it, a wrong level, and content in the log.
	inBubble(t, tomcatOnly, func(t *testing.T, r *rig) {
		const remote = "/var/log/active/tomcat/logs/a b/catalina.log.gz"
		r.remote.add(svcTC, "catalina.log.gz", remote, "m1", "tomcat "+marker+"\n")
		w := start(r.syncer(nil), "n1")
		settle(10 * time.Second)
		row := r.only(remote)
		if row.Status != "stored" || strings.Contains(row.RelPath, "a b") {
			t.Fatalf("row = %+v, want a stored file without the folder", row)
		}
		warnings := r.logs.Find(folderDroppedWarning)
		if len(warnings) != 1 || warnings[0].Level != slog.LevelWarn || warnings[0].Attrs["remote_path"] != remote {
			t.Fatalf("warnings = %+v, want one WARN with remote_path %s", warnings, remote)
		}
		noContentInLogs(t, r)
		_ = w.stop(t)
	})
}

// tomcatOnly configures the Tomcat service alone.
func tomcatOnly(c *config.Cluster) {
	c.Services = []config.Service{{Name: svcTC, ListInterval: 60 * time.Second, Priority: 3}}
}

func TestDownload_FileDirectlyInTheLogRoot_StoredInTheDayFolderWithoutWarning(t *testing.T) {
	// Catches: a warning for every file that lies directly in the root (log noise on each download),
	// and a folder invented for a root file.
	inBubble(t, tomcatOnly, func(t *testing.T, r *rig) {
		const remote = "/var/log/active/tomcat/logs/catalina.log.gz"
		r.remote.add(svcTC, "catalina.log.gz", remote, "m1", "tomcat\n")
		w := start(r.syncer(nil), "n1")
		settle(10 * time.Second)
		row := r.only(remote)
		// logs/<cluster>/<node>/CiscoTomcat/<day>/catalina.log.gz: five segments, no <dir>.
		if row.Status != "stored" || strings.Count(row.RelPath, "/") != 5 || !strings.HasSuffix(row.RelPath, "/catalina.log") {
			t.Fatalf("row = %+v, want a stored file directly in the day folder", row)
		}
		if got := r.logs.Find(folderDroppedWarning); len(got) != 0 {
			t.Fatalf("%d warnings for a file in the root: %+v", len(got), got)
		}
		_ = w.stop(t)
	})
}
