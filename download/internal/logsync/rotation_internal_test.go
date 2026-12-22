package logsync

import (
	"slices"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
)

func TestRenamePrefix_Table_KeepsThePathUpToTheLastDotBeforeTheNumber(t *testing.T) {
	// Catches: a family identity that cuts at the wrong dot, takes a folder name for the file name,
	// accepts a name without a base or without digits, or treats .gz files as numbered.
	cases := []struct {
		name string
		path string
		want string
	}{
		{"two-digit-number", "/var/log/active/audit/vos/vos-audit.log.12", "/var/log/active/audit/vos/vos-audit.log."},
		{"one-digit-number", "/var/log/active/audit/vos/vos-audit.log.1", "/var/log/active/audit/vos/vos-audit.log."},
		{"leading-zeros", "/a/vos-audit.log.007", "/a/vos-audit.log."},
		{"active-file-has-no-number", "/a/vos-audit.log", ""},
		{"gzip-file", "/a/trace.log.gz", ""},
		{"gzip-file-with-number-before", "/a/trace.log.1.gz", ""},
		{"empty-base-before-the-dot", "/x/.5", ""},
		{"no-dot-at-all", "/x/5", ""},
		{"dot-without-digits", "/x/a.", ""},
		{"digits-then-letters", "/x/a.12b", ""},
		{"only-the-last-dot-counts", "/x/a.1.2", "/x/a.1."},
		{"digits-only-after-the-last-dot", "/x/archive.2026.log.3", "/x/archive.2026.log."},
		{"number-in-the-folder-only", "/var/log/a.1/vos-audit.log", ""},
		{"dated-name", "/a/catalina.2026-11-18.log", ""},
		{"numbered-audit-file-without-dot-number", "/a/AuditApp/Audit00000027.log", ""},
		{"non-ascii-digit", "/x/a.٣", ""},
		{"relative-name-without-slash", "a.7", "a."},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := renamePrefix(c.path); got != c.want {
				t.Fatalf("renamePrefix(%q) = %q, want %q", c.path, got, c.want)
			}
		})
	}
}

func listedPaths(paths ...string) []cucm.RemoteFile {
	files := make([]cucm.RemoteFile, 0, len(paths))
	for _, path := range paths {
		files = append(files, cucm.RemoteFile{AbsolutePath: path})
	}
	return files
}

func activePaths(files []cucm.RemoteFile, now time.Time) []string {
	paths := make([]string, 0)
	for path := range activeFiles(files, now) {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	return paths
}

// The listing time of the dated cases: 2026-11-19 12:00 UTC. The cut-off is two days before, 2026-11-17.
var activeNow = time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC)

func TestActiveFiles_Table_HoldsTheNewestMemberOfEachSequence(t *testing.T) {
	// Catches: the wrong member held (the oldest, the first listed, the last listed), groups that
	// merge across folders, digit widths or extensions, names that are wrongly numbered or dated,
	// and a dated release at the wrong day.
	const audit = "/var/log/active/audit/AuditApp/"
	const tomcat = "/var/log/active/tomcat/logs/"
	cases := []struct {
		name  string
		now   time.Time
		files []string
		want  []string
	}{
		{"empty-listing", activeNow, nil, []string{}},
		{"numbered-newest-of-several", activeNow,
			[]string{audit + "Audit00000026.log", audit + "Audit00000027.log", audit + "Audit00000025.log"},
			[]string{audit + "Audit00000027.log"}},
		{"numbered-newest-is-listed-first", activeNow,
			[]string{audit + "Audit00000027.log", audit + "Audit00000025.log", audit + "Audit00000026.log"},
			[]string{audit + "Audit00000027.log"}},
		{"numbered-order-is-numeric-across-a-carry", activeNow,
			[]string{audit + "Audit00000009.log", audit + "Audit00000010.log", audit + "Audit00000008.log"},
			[]string{audit + "Audit00000010.log"}},
		{"numbered-one-member", activeNow, []string{audit + "Audit00000001.log"}, []string{audit + "Audit00000001.log"}},
		{"numbered-four-digits-is-enough", activeNow, []string{audit + "Audit0001.log"}, []string{audit + "Audit0001.log"}},
		{"numbered-three-digits-is-not-a-sequence", activeNow, []string{audit + "Audit001.log"}, []string{}},
		{"numbered-needs-a-letter-before-the-digits", activeNow,
			[]string{audit + "00000001.log", audit + "trace_0001.log"}, []string{}},
		{"numbered-without-extension", activeNow,
			[]string{audit + "Audit00000001", audit + "Audit00000002"}, []string{audit + "Audit00000002"}},
		{"numbered-digit-widths-are-separate-groups", activeNow,
			[]string{audit + "Audit0001.log", audit + "Audit00000002.log"},
			[]string{audit + "Audit0001.log", audit + "Audit00000002.log"}},
		{"numbered-extensions-are-separate-groups", activeNow,
			[]string{audit + "Audit00000001.log", audit + "Audit00000002.txt"},
			[]string{audit + "Audit00000001.log", audit + "Audit00000002.txt"}},
		{"numbered-stems-are-separate-groups", activeNow,
			[]string{audit + "Audit00000005.log", audit + "Other00000001.log"},
			[]string{audit + "Audit00000005.log", audit + "Other00000001.log"}},
		{"numbered-folders-are-separate-groups", activeNow,
			[]string{"/a/x/Audit00000001.log", "/a/y/Audit00000002.log"},
			[]string{"/a/x/Audit00000001.log", "/a/y/Audit00000002.log"}},
		{"rotated-vos-files-are-never-numbered-sequences", activeNow,
			[]string{"/a/vos/vos-audit.log.1", "/a/vos/vos-audit.log.2", "/a/vos/vos-audit.log.12345"}, []string{}},
		{"fixed-active-names-are-no-sequence", activeNow,
			[]string{"/a/vos/vos-audit.log", tomcat + "catalina.out"}, []string{}},
		{"dated-newest-of-several-is-held", activeNow,
			[]string{tomcat + "manager.2026-11-17.log", tomcat + "manager.2026-11-19.log", tomcat + "manager.2026-11-18.log"},
			[]string{tomcat + "manager.2026-11-19.log"}},
		{"dated-newest-one-day-old-is-held", activeNow,
			[]string{tomcat + "manager.2026-11-18.log", tomcat + "manager.2026-11-17.log"},
			[]string{tomcat + "manager.2026-11-18.log"}},
		{"dated-newest-exactly-two-days-old-is-released", activeNow,
			[]string{tomcat + "catalina.2026-11-17.log", tomcat + "catalina.2026-11-16.log"}, []string{}},
		{"dated-newest-three-days-old-is-released", activeNow,
			[]string{tomcat + "catalina.2026-11-16.log"}, []string{}},
		{"dated-future-date-is-held", activeNow,
			[]string{tomcat + "catalina.2026-11-20.log", tomcat + "catalina.2026-11-19.log"},
			[]string{tomcat + "catalina.2026-11-20.log"}},
		{"dated-cut-off-uses-the-utc-day-not-the-local-day", time.Date(2026, 11, 19, 23, 30, 0, 0, time.FixedZone("UTC-5", -5*3600)),
			// 2026-11-19 23:30 at UTC-5 is 2026-11-20 04:30 UTC, so the cut-off is 2026-11-18.
			[]string{tomcat + "catalina.2026-11-18.log", tomcat + "catalina.2026-11-17.log"}, []string{}},
		{"dated-cut-off-uses-the-utc-day-east-of-utc", time.Date(2026, 11, 20, 1, 0, 0, 0, time.FixedZone("UTC+14", 14*3600)),
			// 2026-11-20 01:00 at UTC+14 is 2026-11-19 11:00 UTC, so the cut-off is 2026-11-17.
			[]string{tomcat + "catalina.2026-11-18.log"}, []string{tomcat + "catalina.2026-11-18.log"}},
		{"dated-stems-are-separate-groups", activeNow,
			[]string{tomcat + "catalina.2026-11-19.log", tomcat + "manager.2026-11-18.log"},
			[]string{tomcat + "catalina.2026-11-19.log", tomcat + "manager.2026-11-18.log"}},
		{"dated-extensions-are-separate-groups", activeNow,
			[]string{tomcat + "manager.2026-11-19.log", tomcat + "manager.2026-11-18.txt"},
			[]string{tomcat + "manager.2026-11-19.log", tomcat + "manager.2026-11-18.txt"}},
		{"dated-folders-are-separate-groups", activeNow,
			[]string{tomcat + "catalina.2026-11-19.log", tomcat + "axl-tomcat/catalina.2026-11-18.log"},
			[]string{tomcat + "catalina.2026-11-19.log", tomcat + "axl-tomcat/catalina.2026-11-18.log"}},
		{"dated-invalid-date-is-not-dated", activeNow,
			[]string{tomcat + "manager.2026-13-40.log"}, []string{}},
		{"dated-invalid-date-does-not-take-the-place-of-a-valid-one", activeNow,
			[]string{tomcat + "manager.2026-13-40.log", tomcat + "manager.2026-11-18.log"},
			[]string{tomcat + "manager.2026-11-18.log"}},
		{"dated-leap-day-that-does-not-exist-is-not-dated", activeNow,
			[]string{tomcat + "manager.2026-02-29.log"}, []string{}},
		{"mixed-numbered-and-dated", activeNow,
			[]string{audit + "Audit00000001.log", audit + "Audit00000002.log", tomcat + "manager.2026-11-19.log", tomcat + "catalina.out"},
			[]string{audit + "Audit00000002.log", tomcat + "manager.2026-11-19.log"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			want := slices.Clone(c.want)
			slices.Sort(want)
			if got := activePaths(listedPaths(c.files...), c.now); !slices.Equal(got, want) {
				t.Fatalf("activeFiles = %v, want %v", got, want)
			}
		})
	}
}

func TestActiveFiles_DoesNotChangeItsInput(t *testing.T) {
	// Catches: a sort or an in-place edit of the caller's listing.
	files := listedPaths("/a/Audit00000002.log", "/a/Audit00000001.log")
	before := slices.Clone(files)
	activeFiles(files, activeNow)
	if !slices.Equal(files, before) {
		t.Fatalf("input changed: %v, was %v", files, before)
	}
}
