// Package logsync decides what to fetch from CUCM, fetches it, and detects missing SDL files. The
// decisions are pure functions. The Syncer holds the I/O around them.
package logsync

import (
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// Class is the kind of a listed file.
type Class string

// The classes of listed files.
const (
	// ClassClosed is a finished file whose name ends in .gz. It is fetched at once.
	ClassClosed Class = "closed"
	// ClassLive is an active file that matches live_include. Stage 3 handles it.
	ClassLive Class = "live"
	// ClassExcluded matches an exclude pattern and is never fetched.
	ClassExcluded Class = "excluded"
	// ClassOther is fetched only after it stayed unchanged across two listings.
	ClassOther Class = "other"
)

// sdlNamePattern matches closed SDL files and their uncompressed form. The first group is the
// stream, the second the sequence number.
var sdlNamePattern = regexp.MustCompile(`(?i)^(SDL\d+_\d+)_(\d+)\.txt(?:\.gz)?$`)

// Classify returns the class of a listed file name. An SDL name in any form is never live,
// and neither is a name ending in .gz. A name that matches live_include is live, also when an
// exclude pattern matches, because the default configuration excludes *.gzo and still wants the
// live call logs. An SDL file is never excluded, whatever the patterns say, so a configuration that
// slipped past Load cannot drop call data.
//
// name is the file name and s the service configuration.
func Classify(name string, s config.Service) Class {
	switch {
	case isLiveName(name, s):
		return ClassLive
	case !config.IsSDLName(name) && matchesAny(s.Exclude, name):
		return ClassExcluded
	case strings.HasSuffix(name, names.ClosedSuffix):
		return ClassClosed
	default:
		return ClassOther
	}
}

// isLiveName applies the first three rules of Classify.
func isLiveName(name string, s config.Service) bool {
	return !config.IsSDLFamily(name) && !strings.HasSuffix(name, names.ClosedSuffix) && matchesAny(s.LiveInclude, name)
}

// isSuccessorCandidate reports whether a closed file may be the successor of an active live file:
// its name ends in .gz and the name with an o appended is a live name.
func isSuccessorCandidate(name string, s config.Service) bool {
	return strings.HasSuffix(name, names.ClosedSuffix) && isLiveName(strings.TrimSuffix(name, names.ClosedSuffix)+names.ActiveSuffix, s)
}

func matchesAny(patterns []string, name string) bool {
	for _, pattern := range patterns {
		// Load has validated the patterns, so a malformed one cannot match anything here.
		if matched, err := path.Match(pattern, name); err == nil && matched {
			return true
		}
	}
	return false
}

// Observation is what one listing showed of a file of class Other.
type Observation struct {
	ModifiedDate string
	Size         int64
}

// PlanInput is one listing and what the previous listings showed.
type PlanInput struct {
	Cluster string
	Node    string
	Service config.Service
	Listed  []cucm.RemoteFile
	// Previous holds the observations of class Other files by absolute path.
	Previous map[string]Observation
	// Now is the time of the listing. Plan uses it to release the newest file of a dated sequence
	// whose day is long over.
	Now time.Time
}

// PlanResult says what a listing leads to. Discover is what to record, Live holds the active
// files of the live mode, and Successors the closed files that may be the end of an active live
// file: the live lane decides for each whether it is absorbed or recorded for logs/.
// Observed holds the class Other files of this listing, and Sequence the SDL files for gap
// detection. Active counts the class Other files held back because they are probably still growing.
type PlanResult struct {
	Discover   []state.DiscoveredFile
	Successors []state.DiscoveredFile
	Live       []cucm.RemoteFile
	Excluded   int
	Observed   map[string]Observation
	Sequence   []SequenceRecord
	Active     int
}

// Plan classifies a listing. It is pure: no I/O and no clock.
//
// in holds the listing and the observations of the previous one.
//
// It returns the files to record. A file of class Other is recorded only if the previous listing
// showed the same modifiedDate and size, and a new version restarts that check. The newest file of
// a sequence is observed but not recorded while it is active.
func Plan(in PlanInput) PlanResult {
	result := PlanResult{Observed: make(map[string]Observation)}
	classes := make([]Class, len(in.Listed))
	for index, file := range in.Listed {
		classes[index] = Classify(listedName(file), in.Service)
	}
	active := activeFiles(otherFiles(in, classes), in.Now)
	for index, file := range in.Listed {
		name := listedName(file)
		// A listed SDL file counts as seen even while it still waits to be fetched.
		if record, found := sequenceRecord(name, file); found {
			result.Sequence = append(result.Sequence, record)
		}
		switch classes[index] {
		case ClassExcluded:
			result.Excluded++
		case ClassLive:
			result.Live = append(result.Live, file)
		case ClassClosed:
			result.addClosed(in, file, name)
		case ClassOther:
			seen := Observation{ModifiedDate: file.ModifiedDate, Size: file.Size}
			result.Observed[file.AbsolutePath] = seen
			if active[file.AbsolutePath] {
				result.Active++
				continue
			}
			if previous, found := in.Previous[file.AbsolutePath]; found && previous == seen {
				result.add(in, file, name)
			}
		}
	}
	return result
}

// listedName returns the name of a listed file, taken from its path if the listing gave none.
func listedName(file cucm.RemoteFile) string {
	if file.Name != "" {
		return file.Name
	}
	return path.Base(file.AbsolutePath)
}

// otherFiles returns the files of class Other that are candidates for the active rule. SDL files
// are left out, because they have their own rules. classes holds the class of each listed file.
func otherFiles(in PlanInput, classes []Class) []cucm.RemoteFile {
	var others []cucm.RemoteFile
	for index, file := range in.Listed {
		if classes[index] == ClassOther && !config.IsSDLName(listedName(file)) {
			others = append(others, file)
		}
	}
	return others
}

// addClosed records a closed file, as a successor candidate if it may end an active live file.
func (r *PlanResult) addClosed(in PlanInput, file cucm.RemoteFile, name string) {
	if isSuccessorCandidate(name, in.Service) {
		r.Successors = append(r.Successors, discovered(in, file, name))
		return
	}
	r.add(in, file, name)
}

func (r *PlanResult) add(in PlanInput, file cucm.RemoteFile, name string) {
	r.Discover = append(r.Discover, discovered(in, file, name))
}

// discovered returns the record of a listed file.
func discovered(in PlanInput, file cucm.RemoteFile, name string) state.DiscoveredFile {
	return state.DiscoveredFile{
		Key: state.FileKey{
			Cluster:        in.Cluster,
			Node:           in.Node,
			RemotePath:     file.AbsolutePath,
			RemoteModified: file.ModifiedDate,
			RemoteSize:     file.Size,
		},
		Service:      in.Service.Name,
		Name:         name,
		Priority:     in.Service.Priority,
		RenamePrefix: renamePrefix(file.AbsolutePath),
	}
}

// sequenceRecord returns the SDL sequence record of a file, if its name is an SDL name.
func sequenceRecord(name string, file cucm.RemoteFile) (SequenceRecord, bool) {
	match := sdlNamePattern.FindStringSubmatch(name)
	if match == nil {
		return SequenceRecord{}, false
	}
	number, err := strconv.Atoi(match[2])
	if err != nil {
		return SequenceRecord{}, false
	}
	return SequenceRecord{
		Stream:  match[1],
		Number:  number,
		Version: file.ModifiedDate + "|" + strconv.FormatInt(file.Size, 10),
	}, true
}
