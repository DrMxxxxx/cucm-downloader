package spool

import (
	"strings"
	"testing"
)

func TestLogDir_RulesOfBufferContract2(t *testing.T) {
	// Catches every way <dir> could go wrong (buffer contract 2, section 1.1): a guessed root for an
	// unknown service, a prefix match without the folder boundary (logsX), a root taken from the
	// inactive partition, empty, "." and ".." segments that would leave the day folder, characters
	// outside the ASCII pattern, and the limits of 4 segments and 64 bytes off by one. A broken rule
	// must report dropped, a missing folder must not.
	seg := func(n int) string { return strings.Repeat("a", n) }
	cases := []struct {
		name, service, remote, wantDir string
		wantDropped                    bool
	}{
		{"file_in_root", "Cisco Tomcat", "/var/log/active/tomcat/logs/catalina.out", "", false},
		{"one_folder", "Cisco Tomcat", "/var/log/active/tomcat/logs/axl-tomcat/catalina.out", "axl-tomcat", false},
		{"four_folders", "Cisco Tomcat", "/var/log/active/tomcat/logs/a/b/c/d/x.log", "a/b/c/d", false},
		{"five_folders", "Cisco Tomcat", "/var/log/active/tomcat/logs/a/b/c/d/e/x.log", "", true},
		{"64_bytes", "Cisco Tomcat", "/var/log/active/tomcat/logs/" + seg(31) + "/" + seg(32) + "/x.log", seg(31) + "/" + seg(32), false},
		{"65_bytes", "Cisco Tomcat", "/var/log/active/tomcat/logs/" + seg(32) + "/" + seg(32) + "/x.log", "", true},
		// 15+15+15+16 bytes and 3 separators = 64; one more byte makes 65.
		{"four_segments_64_bytes", "Cisco Tomcat", "/var/log/active/tomcat/logs/" + seg(15) + "/" + seg(15) + "/" + seg(15) + "/" + seg(16) + "/x.log", seg(15) + "/" + seg(15) + "/" + seg(15) + "/" + seg(16), false},
		{"four_segments_65_bytes", "Cisco Tomcat", "/var/log/active/tomcat/logs/" + seg(16) + "/" + seg(15) + "/" + seg(15) + "/" + seg(16) + "/x.log", "", true},
		{"one_segment_64_bytes", "Cisco Tomcat", "/var/log/active/tomcat/logs/" + seg(64) + "/x.log", seg(64), false},
		{"one_segment_65_bytes", "Cisco Tomcat", "/var/log/active/tomcat/logs/" + seg(65) + "/x.log", "", true},
		{"leading_digit", "Cisco Tomcat", "/var/log/active/tomcat/logs/1a/x.log", "1a", false},
		{"leading_dash", "Cisco Tomcat", "/var/log/active/tomcat/logs/-a/x.log", "", true},
		{"leading_underscore", "Cisco Tomcat", "/var/log/active/tomcat/logs/_a/x.log", "", true},
		{"remote_is_the_root_itself", "Cisco Tomcat", "/var/log/active/tomcat/logs/", "", false},
		{"remote_is_the_root_without_slash", "Cisco Tomcat", "/var/log/active/tomcat/logs", "", false},
		{"sdl_root_prefix_without_boundary", "Cisco CallManager", "/var/log/active/cm/trace/ccm/sdlx/f", "", false},
		{"audit_root_prefix_without_boundary", "Cisco Audit Logs", "/var/log/active/auditX/vos/f", "", false},
		{"dots_and_dash_inside", "Cisco Tomcat", "/var/log/active/tomcat/logs/a.b_c-1/x.log", "a.b_c-1", false},
		{"empty_segment", "Cisco Tomcat", "/var/log/active/tomcat/logs/a//x.log", "", true},
		{"dot_segment", "Cisco Tomcat", "/var/log/active/tomcat/logs/./x.log", "", true},
		{"dotdot_segment", "Cisco Tomcat", "/var/log/active/tomcat/logs/../x.log", "", true},
		{"hidden_folder", "Cisco Tomcat", "/var/log/active/tomcat/logs/.hidden/x.log", "", true},
		{"space", "Cisco Tomcat", "/var/log/active/tomcat/logs/a b/x.log", "", true},
		{"non_ascii", "Cisco Tomcat", "/var/log/active/tomcat/logs/ä/x.log", "", true},
		{"backslash", "Cisco Tomcat", "/var/log/active/tomcat/logs/a\\b/x.log", "", true},
		{"prefix_without_boundary", "Cisco Tomcat", "/var/log/active/tomcat/logsX/a/x.log", "", false},
		{"inactive_partition", "Cisco Tomcat", "/var/log/inactive/tomcat/logs/axl-tomcat/x.log", "", false},
		{"unknown_service", "Cisco Syslog", "/var/log/active/syslog/a/x.log", "", false},
		{"empty_remote_path", "Cisco Tomcat", "", "", false},
		{"audit_root", "Cisco Audit Logs", "/var/log/active/audit/vos/vos-audit.log", "vos", false},
		{"sdl_in_root", "Cisco CallManager", "/var/log/active/cm/trace/ccm/sdl/SDL001_100_000001.txt.gz", "", false},
		{"cti_in_root", "Cisco CTIManager", "/var/log/active/cm/trace/cti/sdl/SDL001_200_000001.txt.gz", "", false},
		{"service_name_is_exact", "cisco tomcat", "/var/log/active/tomcat/logs/axl-tomcat/x.log", "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir, dropped := logDir(c.service, c.remote)
			if dir != c.wantDir || dropped != c.wantDropped {
				t.Fatalf("logDir(%q, %q) = %q, %v; want %q, %v", c.service, c.remote, dir, dropped, c.wantDir, c.wantDropped)
			}
		})
	}
}

func TestLogRoots_MatchTheContractTable(t *testing.T) {
	// Catches a row added, removed or changed in code without a new contract number. The expected
	// table is copied by value from buffer contract 2, section 1.1.
	want := map[string]string{
		"Cisco CallManager": "/var/log/active/cm/trace/ccm/sdl/",
		"Cisco CTIManager":  "/var/log/active/cm/trace/cti/sdl/",
		"Cisco Tomcat":      "/var/log/active/tomcat/logs/",
		"Cisco Audit Logs":  "/var/log/active/audit/",
	}
	if len(logRoots) != len(want) {
		t.Fatalf("logRoots has %d rows, want %d", len(logRoots), len(want))
	}
	for service, root := range want {
		if logRoots[service] != root {
			t.Fatalf("logRoots[%q] = %q, want %q", service, logRoots[service], root)
		}
	}
}
