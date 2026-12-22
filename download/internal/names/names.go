// Package names holds the identifiers that several packages must agree on: the rule for cluster
// and node names, the suffixes of closed and active files and the CUCM service names. It imports
// nothing from this module, so every package can use it.
package names

import "regexp"

// Pattern is the rule for a path segment: a cluster, node or service folder name, or a host name.
// It starts with a letter or digit and holds only letters, digits, dot, underscore and dash, which
// keeps it safe as a path segment.
const Pattern = "^[A-Za-z0-9][A-Za-z0-9._-]*$"

const (
	// ClosedSuffix ends the name of a closed (complete) gzip file.
	ClosedSuffix = ".gz"
	// ActiveSuffix ends the name of a gzip file that CUCM is still writing.
	ActiveSuffix = ClosedSuffix + "o"
)

// The names of the CUCM services the downloader treats specially.
const (
	CallManager = "Cisco CallManager"
	CTIManager  = "Cisco CTIManager"
	Tomcat      = "Cisco Tomcat"
	AuditLogs   = "Cisco Audit Logs"
)

var pattern = regexp.MustCompile(Pattern)

// Valid reports whether name matches Pattern. An empty name is not valid.
func Valid(name string) bool {
	return pattern.MatchString(name)
}
