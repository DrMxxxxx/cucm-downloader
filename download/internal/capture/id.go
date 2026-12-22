package capture

import (
	"strings"
	"time"
)

const (
	idPrefix = "capture-"
	// partialPrefix marks a capture that is still being written.
	partialPrefix = ".partial-"
	// idTimeLayout has no "-", so the cluster name after the time is found by the next one.
	idTimeLayout = "20060102T150405Z"
)

// newID returns capture-<YYYYMMDDTHHMMSSZ>-<cluster>, the name of the folder of a capture. The time is
// the capture time in UTC.
func newID(now time.Time, cluster string) string {
	return idPrefix + now.UTC().Format(idTimeLayout) + "-" + cluster
}

// parseIDTime returns the capture time of a folder name that newID made, with or without the
// prefix of an unfinished capture. ok is false for any other name.
func parseIDTime(entry string) (time.Time, bool) {
	rest, found := strings.CutPrefix(strings.TrimPrefix(entry, partialPrefix), idPrefix)
	if !found {
		return time.Time{}, false
	}
	stamp, cluster, found := strings.Cut(rest, "-")
	if !found || cluster == "" {
		return time.Time{}, false
	}
	captured, err := time.Parse(idTimeLayout, stamp)
	if err != nil {
		return time.Time{}, false
	}
	return captured, true
}
