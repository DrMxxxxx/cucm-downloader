package spool

import (
	"path/filepath"
	"strings"
)

const (
	// livePathSegments is the least number of segments of a path below the root: live, cluster,
	// node, service and the name.
	livePathSegments = 5
	liveClusterIndex = 1
	liveNodeIndex    = 2
)

// SplitLivePath returns the cluster and node of a path live/<cluster>/<node>/<service>/.../<name>,
// relative to the root. ok is false if the path has fewer segments or an empty cluster or node.
func SplitLivePath(relPath string) (cluster, node string, ok bool) {
	segments := strings.Split(filepath.ToSlash(relPath), "/")
	if len(segments) < livePathSegments {
		return "", "", false
	}
	cluster, node = segments[liveClusterIndex], segments[liveNodeIndex]
	return cluster, node, cluster != "" && node != ""
}
