package capture

import (
	"cmp"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	callLogPrefix = "calllogs_"
	// streamSeparator ends the stream part of a listed name: SDL001_100_000001.txt.gz belongs to
	// the stream SDL001_100 and calllogs_000012.gz to calllogs.
	streamSeparator = "_"
)

// captureServices are the services whose files a capture reads.
var captureServices = []string{names.CallManager, names.CTIManager}

// stream identifies the files that CUCM writes one after the other.
type stream struct {
	node, service, name string
}

// Select returns the files whose time range overlaps the window.
//
// files are rows of one cluster in any order. from and to are the window, both inclusive. Only SDL
// files of CallManager and CTIManager and closed call logs of CallManager take part.
//
// The range of a file is [start, end]. end is the time the Downloader first saw the file, which is
// never before the real close. start is the stamp of the stored name if it has one, and otherwise
// the end of the previous file of the same stream, or unbounded for the first one. A file is
// selected if start <= to and end >= from, so an edge case includes a file rather than misses it.
//
// It returns the selected rows ordered by node, service, first-seen time and ID.
func Select(files []state.FileRecord, from, to time.Time) []state.FileRecord {
	streams := make(map[stream][]state.FileRecord)
	for _, file := range files {
		if key, ok := streamOf(file); ok {
			streams[key] = append(streams[key], file)
		}
	}
	var selected []state.FileRecord
	for _, rows := range streams {
		slices.SortFunc(rows, compareRows)
		var previousEnd time.Time
		for _, row := range rows {
			start := startOf(row, previousEnd)
			if !start.After(to) && !row.FirstSeenAt.Before(from) {
				selected = append(selected, row)
			}
			previousEnd = row.FirstSeenAt
		}
	}
	// The ID is unique, so this order is total and does not depend on the map order above.
	slices.SortFunc(selected, compareRows)
	return selected
}

// streamOf says whether the row takes part and which stream it belongs to.
func streamOf(file state.FileRecord) (stream, bool) {
	sdl := (file.Service == names.CallManager || file.Service == names.CTIManager) && config.IsSDLName(file.Name)
	callLog := file.Service == names.CallManager &&
		strings.HasPrefix(file.Name, callLogPrefix) && strings.HasSuffix(file.Name, names.ClosedSuffix)
	if !sdl && !callLog {
		return stream{}, false
	}
	name := file.Name
	if last := strings.LastIndex(name, streamSeparator); last >= 0 {
		name = name[:last]
	}
	return stream{node: file.Key.Node, service: file.Service, name: name}, true
}

// startOf returns the stamp of the stored name, else the end of the previous file. The zero time of
// the first file lies before every window.
func startOf(row state.FileRecord, previousEnd time.Time) time.Time {
	if row.RelPath != "" {
		if stamp, ok := spool.StampTime(path.Base(row.RelPath)); ok {
			return stamp
		}
	}
	return previousEnd
}

// compareRows orders by node, service, first-seen time and ID.
func compareRows(a, b state.FileRecord) int {
	return cmp.Or(
		cmp.Compare(a.Key.Node, b.Key.Node),
		cmp.Compare(a.Service, b.Service),
		a.FirstSeenAt.Compare(b.FirstSeenAt),
		cmp.Compare(a.ID, b.ID),
	)
}
