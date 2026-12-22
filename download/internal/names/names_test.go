package names_test

import (
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
)

func TestValid_Name_Result(t *testing.T) {
	// Catches: a name that could escape or hide a path segment being accepted, or a real name refused.
	tests := []struct {
		name string
		in   string
		want bool
	}{
		{"empty", "", false},
		{"leading dot", ".hidden", false},
		{"leading dash", "-x", false},
		{"dot dot", "..", false},
		{"single dot", ".", false},
		{"unicode letter", "clüster", false},
		{"space", "a b", false},
		{"slash", "a/b", false},
		{"newline at end", "abc\n", false},
		{"letters", "cucm1", true},
		{"digit first", "1cucm", true},
		{"inner dot dash underscore", "cucm-1.example_x", true},
		{"single char", "a", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := names.Valid(test.in); got != test.want {
				t.Fatalf("Valid(%q) = %v, want %v", test.in, got, test.want)
			}
		})
	}
}

func TestConstants_Values(t *testing.T) {
	// Catches: a changed suffix or service name, which would break the file names on disk.
	if names.ClosedSuffix != ".gz" || names.ActiveSuffix != ".gzo" {
		t.Fatalf("suffixes = %q, %q", names.ClosedSuffix, names.ActiveSuffix)
	}
	if names.CallManager != "Cisco CallManager" || names.CTIManager != "Cisco CTIManager" ||
		names.Tomcat != "Cisco Tomcat" || names.AuditLogs != "Cisco Audit Logs" {
		t.Fatal("a service name changed")
	}
}
