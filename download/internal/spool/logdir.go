package spool

import (
	"strings"

	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
)

const (
	// maxDirSegments and maxDirBytes bound <dir>, separators included (the buffer contract, section 1.1).
	maxDirSegments = 4
	maxDirBytes    = 64
)

// logRoots is the log root table of the buffer contract, section 1.1, by configured service name. The
// roots were read from a CUCM 15.0.1 test system. Adding, removing or changing a row changes
// stored paths, so it needs a new contract number in the downloader and in the integration package `cucm`.
var logRoots = map[string]string{
	names.CallManager: "/var/log/active/cm/trace/ccm/sdl/",
	names.CTIManager:  "/var/log/active/cm/trace/cti/sdl/",
	names.Tomcat:      "/var/log/active/tomcat/logs/",
	names.AuditLogs:   "/var/log/active/audit/",
}

// logDir returns <dir> of the buffer contract: the folder of a file on the node below the log root of
// its service, with "/" between segments.
//
// service is the configured service name and remotePath the absolute path on the node.
//
// It returns "" when there is no <dir>: the file lies directly in the root, the service has no root,
// the path is empty or does not start with the root. dropped is true only when a folder exists but
// breaks a rule of the contract, so the caller can warn; the file is then stored without <dir>.
func logDir(service, remotePath string) (dir string, dropped bool) {
	root, known := logRoots[service]
	if !known {
		return "", false
	}
	rest, below := strings.CutPrefix(remotePath, root)
	if !below {
		return "", false
	}
	segments := strings.Split(rest, "/")
	folders := segments[:len(segments)-1]
	if len(folders) == 0 {
		return "", false
	}
	dir = strings.Join(folders, "/")
	if len(folders) > maxDirSegments || len(dir) > maxDirBytes {
		return "", true
	}
	for _, folder := range folders {
		// The pattern also refuses empty segments, "." and "..", because a segment must start with a
		// letter or a digit.
		if !names.Valid(folder) {
			return "", true
		}
	}
	return dir, false
}
