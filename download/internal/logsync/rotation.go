package logsync

import (
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
)

const (
	// dateLayout is the layout of the date in the name of a dated log such as manager.2026-11-18.log.
	dateLayout = "2006-01-02"
	// datePlaceholder replaces the date in the group key of a dated sequence.
	datePlaceholder = "<date>"
	// dateReleaseDays is how many UTC days back the newest member of a dated sequence must lie to be
	// fetched. Every zone lies between UTC-12 and UTC+14, so such a day is over everywhere.
	dateReleaseDays = 2
	// groupKeySeparator joins the parts of a group key. It cannot occur in a path.
	groupKeySeparator = "\x00"
)

var (
	// rotatedNamePattern matches the name of a numbered rotated file. The first group is the base.
	rotatedNamePattern = regexp.MustCompile(`^(.+)\.([0-9]+)$`)
	// datePattern finds the date in the name of a dated log.
	datePattern = regexp.MustCompile(`[0-9]{4}-[0-9]{2}-[0-9]{2}`)
	// numberedPattern matches a base name of a numbered sequence such as Audit00000027.log. The
	// groups are the stem, the number and the optional extension.
	numberedPattern = regexp.MustCompile(`^(.*[A-Za-z])([0-9]{4,})(\.[A-Za-z0-9]+)?$`)
)

// renamePrefix returns the rotation family of a file: the path up to and including the last dot
// before the trailing digits of a name like vos-audit.log.12. It returns "" for any other name.
func renamePrefix(absolutePath string) string {
	base := absolutePath[strings.LastIndex(absolutePath, "/")+1:]
	match := rotatedNamePattern.FindStringSubmatch(base)
	if match == nil {
		return ""
	}
	return absolutePath[:len(absolutePath)-len(match[2])]
}

// activeFiles returns the absolute paths of the files that are probably still growing: the newest
// member of each numbered sequence, and the newest member of each dated sequence unless its date
// lies at least dateReleaseDays UTC days before now.
//
// others are the files of class Other of one listing, and now is the time of the listing.
func activeFiles(others []cucm.RemoteFile, now time.Time) map[string]bool {
	cutoff := now.UTC().AddDate(0, 0, -dateReleaseDays).Format(dateLayout)
	newest := make(map[string]sequenceMember)
	for _, file := range others {
		group, order, dated := sequenceOf(file)
		if group == "" {
			continue
		}
		if current, found := newest[group]; !found || order > current.order {
			newest[group] = sequenceMember{path: file.AbsolutePath, order: order, dated: dated}
		}
	}
	active := make(map[string]bool, len(newest))
	for _, member := range newest {
		if member.dated && member.order <= cutoff {
			continue
		}
		active[member.path] = true
	}
	return active
}

// sequenceMember is the newest file of a sequence seen so far. order is the date text or the
// number text, which sort like the values they stand for.
type sequenceMember struct {
	path  string
	order string
	dated bool
}

// sequenceOf returns the group key and the order text of a file, or an empty group if the name
// belongs to no sequence. A name with a valid date is dated, otherwise it is checked for a number.
func sequenceOf(file cucm.RemoteFile) (group, order string, dated bool) {
	folder, base := path.Split(file.AbsolutePath)
	if date := datePattern.FindString(base); date != "" {
		if _, err := time.Parse(dateLayout, date); err == nil {
			stem := strings.Replace(base, date, datePlaceholder, 1)
			return strings.Join([]string{folder, "d", stem}, groupKeySeparator), date, true
		}
	}
	match := numberedPattern.FindStringSubmatch(base)
	if match == nil {
		return "", "", false
	}
	return strings.Join([]string{folder, "n", match[1], strconv.Itoa(len(match[2])), match[3]}, groupKeySeparator), match[2], false
}
