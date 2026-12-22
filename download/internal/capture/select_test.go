package capture_test

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/capture"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// The window of the selection tests is 2026-11-19 10:00:00.000 to 11:00:00.000 UTC, both inclusive.
var (
	selFrom = time.Date(2026, 11, 19, 10, 0, 0, 0, time.UTC)
	selTo   = time.Date(2026, 11, 19, 11, 0, 0, 0, time.UTC)
)

// at returns a time of 2026-11-19 from "HH:MM:SS.mmm".
func at(text string) time.Time {
	parsed, err := time.Parse("2006-01-02 15:04:05.000", "2026-11-19 "+text)
	if err != nil {
		panic(err)
	}
	return parsed
}

// seq is one file of the selection tests: stamp is the time part of the stamp in its stored name
// ("" for no stamp) and seen the time the Downloader first saw it.
func seq(id int64, name, stamp, seen string) state.FileRecord {
	row := state.FileRecord{
		ID: id, Service: serviceCM, Name: name, Status: state.StatusStored, FirstSeenAt: at(seen),
		Key: state.FileKey{Cluster: clusterName, Node: "n1"},
	}
	base := strings.TrimSuffix(strings.TrimSuffix(name, ".gz"), ".txt")
	if stamp != "" {
		row.RelPath = "logs/c1/n1/CiscoCallManager/2026-11-19/" + base + "~h20261119T" + digits(stamp) + "+0000.txt"
	} else {
		row.RelPath = "logs/c1/n1/CiscoCallManager/2026-11-19/" + base + ".txt"
	}
	return row
}

func idsOf(rows []state.FileRecord) []int64 {
	ids := make([]int64, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	return ids
}

func assertIDs(t *testing.T, got []state.FileRecord, want ...int64) {
	t.Helper()
	if want == nil {
		want = []int64{}
	}
	if ids := idsOf(got); !reflect.DeepEqual(ids, want) {
		t.Fatalf("selected IDs = %v, want %v", ids, want)
	}
}

const (
	nameOne   = "SDL001_100_000001.txt.gz"
	nameTwo   = "SDL001_100_000002.txt.gz"
	nameThree = "SDL001_100_000003.txt.gz"
)

func TestSelect_FileEndingAtTheWindowStart_IsInclusive(t *testing.T) {
	// Catches: an exclusive window start (end > from instead of end >= from) and an off-by-one
	// millisecond. The file starts long before the window; only its end changes.
	cases := []struct {
		name string
		seen string
		want []int64
	}{
		{"one-ms-before-the-start", "09:59:59.999", nil},
		{"exactly-at-the-start", "10:00:00.000", []int64{1}},
		{"one-ms-after-the-start", "10:00:00.001", []int64{1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := capture.Select([]state.FileRecord{seq(1, nameOne, "09:00:00.000", c.seen)}, selFrom, selTo)
			assertIDs(t, got, c.want...)
		})
	}
}

func TestSelect_FileStartingAtTheWindowEnd_IsInclusive(t *testing.T) {
	// Catches: an exclusive window end (start < to instead of start <= to). The file ends after the
	// window, so only its stamp decides.
	cases := []struct {
		name  string
		stamp string
		want  []int64
	}{
		{"one-ms-before-the-end", "10:59:59.999", []int64{1}},
		{"exactly-at-the-end", "11:00:00.000", []int64{1}},
		{"one-ms-after-the-end", "11:00:00.001", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := capture.Select([]state.FileRecord{seq(1, nameOne, c.stamp, "12:00:00.000")}, selFrom, selTo)
			assertIDs(t, got, c.want...)
		})
	}
}

func TestSelect_FileWithoutStamp_StartsWhereThePreviousFileOfItsStreamEnded(t *testing.T) {
	// Catches: a start taken from the file's own end, or from a stamp that is not there. File 1 is
	// stamped and ends at e. File 2 has no stamp, so it starts at e and ends after the window; it is
	// in if and only if e <= 11:00:00.000 (the end of the window, inclusive).
	cases := []struct {
		name string
		prev string
		want []int64
	}{
		{"previous-ends-one-ms-before-the-window-end", "10:59:59.999", []int64{1, 2}},
		{"previous-ends-at-the-window-end", "11:00:00.000", []int64{1, 2}},
		{"previous-ends-one-ms-after-the-window-end", "11:00:00.001", []int64{1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rows := []state.FileRecord{
				seq(1, nameOne, "09:00:00.000", c.prev),
				seq(2, nameTwo, "", "12:00:00.000"),
			}
			assertIDs(t, capture.Select(rows, selFrom, selTo), c.want...)
		})
	}
}

func TestSelect_FirstFileOfAStreamWithoutStamp_HasNoStart(t *testing.T) {
	// Catches: a first file without stamp that is dropped, or that is cut off at some start. It
	// ends at 12:00 after the window, so it can only be in because its start is unbounded.
	got := capture.Select([]state.FileRecord{seq(1, nameOne, "", "12:00:00.000")}, selFrom, selTo)
	assertIDs(t, got, 1)
}

func TestSelect_FirstFileWithoutStamp_StillNeedsItsEndInTheWindowOrLater(t *testing.T) {
	// Catches: an unbounded start that lets a file in that ended before the window.
	got := capture.Select([]state.FileRecord{seq(1, nameOne, "", "09:59:59.999")}, selFrom, selTo)
	assertIDs(t, got)
}

func TestSelect_StampAndPreviousEnd_TheStampWins(t *testing.T) {
	// Catches: a stamp that is ignored in favour of the previous end. File 1 ends 09:00, so file 2
	// would start there and be in. Its stamp says 11:30, after the window, so it is out.
	rows := []state.FileRecord{
		seq(1, nameOne, "08:00:00.000", "09:00:00.000"),
		seq(2, nameTwo, "11:30:00.000", "12:00:00.000"),
	}
	assertIDs(t, capture.Select(rows, selFrom, selTo))
}

func TestSelect_StampWithOffset_IsConvertedToUTC(t *testing.T) {
	// Catches: the offset of the stamp ignored or added instead of subtracted. File 1 is stamped
	// 11:55 at +01:00 = 10:55 UTC, inside the window. File 2 is stamped 09:55 at -02:00 = 11:55 UTC,
	// after the window. Ignoring the offset gives the opposite for both.
	first := seq(1, nameOne, "", "12:00:00.000")
	first.RelPath = "logs/c1/n1/CiscoCallManager/2026-11-19/SDL001_100_000001~h20261119T115500000+0100.txt"
	second := seq(2, nameTwo, "", "13:00:00.000")
	second.RelPath = "logs/c1/n1/CiscoCallManager/2026-11-19/SDL001_100_000002~h20261119T095500000-0200.txt"
	assertIDs(t, capture.Select([]state.FileRecord{first, second}, selFrom, selTo), 1)
}

func TestSelect_StreamsAreSeparate_PreviousEndComesFromTheSameStream(t *testing.T) {
	// Catches: one chain for all files. Stream SDL001_100: file 1 ends 08:00, file 3 has no stamp and
	// ends 12:00, so it starts 08:00 and is in. File 2 is of stream SDL001_200 and ends 11:30. A
	// chain that ignores the stream would start file 3 at 11:30 (after the window) and drop it.
	other := seq(2, "SDL001_200_000001.txt.gz", "", "11:30:00.000")
	rows := []state.FileRecord{
		seq(1, nameOne, "07:00:00.000", "08:00:00.000"),
		other,
		seq(3, nameTwo, "", "12:00:00.000"),
	}
	assertIDs(t, capture.Select(rows, selFrom, selTo), 2, 3)
}

func TestSelect_SameStreamNameOnTwoNodes_AreTwoStreams(t *testing.T) {
	// Catches: a chain across nodes. Node n1: file 1 ends 08:00 and file 3 (no stamp, ends 12:00)
	// is in. Node n2 has a file of the same name that ends 11:30; it must not move the start of file 3.
	otherNode := seq(2, nameOne, "", "11:30:00.000")
	otherNode.Key.Node = "n2"
	rows := []state.FileRecord{seq(1, nameOne, "07:00:00.000", "08:00:00.000"), otherNode, seq(3, nameTwo, "", "12:00:00.000")}
	// Order is by node first: file 3 of n1, then file 2 of n2.
	assertIDs(t, capture.Select(rows, selFrom, selTo), 3, 2)
}

func TestSelect_SameStreamNameInTwoServices_AreTwoStreams(t *testing.T) {
	// Catches: a chain across the services CallManager and CTIManager.
	cti := seq(2, nameOne, "", "11:30:00.000")
	cti.Service = serviceCTI
	rows := []state.FileRecord{seq(1, nameOne, "07:00:00.000", "08:00:00.000"), cti, seq(3, nameTwo, "", "12:00:00.000")}
	assertIDs(t, capture.Select(rows, selFrom, selTo), 2, 3)
}

func TestSelect_CallLogsAndSDLInOneService_AreTwoStreams(t *testing.T) {
	// Catches: a stream key made of node and service only. The call log 3 has no stamp and ends
	// 12:00. Its predecessor is the call log 1 (ends 08:00), not the SDL file 2 (ends 11:30).
	callOne := seq(1, "calllogs_000001.gz", "", "08:00:00.000")
	callTwo := seq(3, "calllogs_000002.gz", "", "12:00:00.000")
	sdl := seq(2, nameOne, "", "11:30:00.000")
	assertIDs(t, capture.Select([]state.FileRecord{callOne, sdl, callTwo}, selFrom, selTo), 2, 3)
}

func TestSelect_LostFile_StillEndsItsPredecessorsRange(t *testing.T) {
	// Catches: lost rows that are skipped when the chain is built. File 2 is lost and ends 11:30, so
	// file 3 (no stamp, ends 12:00) starts at 11:30, after the window, and is out. Skipping the lost
	// row would start it at 08:00 and let it in. The lost file 2 is itself in: it starts at 08:00.
	lost := seq(2, nameTwo, "", "11:30:00.000")
	lost.Status, lost.RelPath = state.StatusLost, ""
	rows := []state.FileRecord{seq(1, nameOne, "07:00:00.000", "08:00:00.000"), lost, seq(3, nameThree, "", "12:00:00.000")}
	assertIDs(t, capture.Select(rows, selFrom, selTo), 2)
}

func TestSelect_Eligibility_OnlySDLAndClosedCallLogsOfTheCallServices(t *testing.T) {
	// Catches: a wrong file class taking part. Every row is a lone file that ends 10:30, inside the
	// window, so only the class decides.
	cases := []struct {
		name    string
		service string
		file    string
		want    bool
	}{
		{"sdl-of-callmanager", serviceCM, "SDL001_100_000001.txt.gz", true},
		{"sdl-of-ctimanager", serviceCTI, "SDL001_100_000001.txt.gz", true},
		{"sdl-in-lower-case", serviceCM, "sdl001_100_000001.txt.gz", true},
		{"active-sdl-file", serviceCM, "SDL001_100_000001.txt.gzo", false},
		{"sdl-name-in-tomcat", "Cisco Tomcat", "SDL001_100_000001.txt.gz", false},
		{"closed-call-log-of-callmanager", serviceCM, "calllogs_000012.gz", true},
		{"call-log-of-ctimanager", serviceCTI, "calllogs_000012.gz", false},
		{"open-call-log", serviceCM, "calllogs_000012", false},
		{"other-callmanager-file", serviceCM, "ccm000001.txt", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			row := seq(1, nameOne, "", "10:30:00.000")
			row.Service, row.Name = c.service, c.file
			var want []int64
			if c.want {
				want = []int64{1}
			}
			assertIDs(t, capture.Select([]state.FileRecord{row}, selFrom, selTo), want...)
		})
	}
}

func TestSelect_Order_NodeServiceFirstSeenThenID_WhateverTheInputOrder(t *testing.T) {
	// Catches: map order leaking into the result, a missing tie-break by ID and a wrong key order.
	// Every row ends inside the window. Expected by hand: node n1 before n2; in n1 "Cisco CTIManager"
	// before "Cisco CallManager" because 'T' sorts before 'a'; within one service by first-seen
	// time; equal times by ID. That gives 6 (n1 CTI, though seen last), 2, 3, 4 (n1 CM, 10:20), 5 (10:30), 7 (n2).
	build := func(id int64, node, service, name, seen string) state.FileRecord {
		row := seq(id, name, "", seen)
		row.Key.Node, row.Service = node, service
		return row
	}
	input := []state.FileRecord{
		build(7, "n2", serviceCM, "SDL001_100_000001.txt.gz", "10:10:00.000"),
		build(6, "n1", serviceCTI, "SDL001_100_000001.txt.gz", "10:40:00.000"),
		build(5, "n1", serviceCM, "SDL001_100_000003.txt.gz", "10:30:00.000"),
		build(4, "n1", serviceCM, "SDL001_200_000001.txt.gz", "10:20:00.000"),
		build(3, "n1", serviceCM, "SDL001_300_000001.txt.gz", "10:20:00.000"),
		build(2, "n1", serviceCM, "SDL001_100_000002.txt.gz", "10:20:00.000"),
	}
	before := slices.Clone(input)
	got := capture.Select(input, selFrom, selTo)
	assertIDs(t, got, 6, 2, 3, 4, 5, 7)
	if !reflect.DeepEqual(input, before) {
		t.Fatalf("Select changed its input: %+v", input)
	}
}

func TestSelect_NoRowsOrNoOverlap_SelectsNothing(t *testing.T) {
	// Catches: a nil input that panics, and rows outside the window that are returned.
	assertIDs(t, capture.Select(nil, selFrom, selTo))
	assertIDs(t, capture.Select([]state.FileRecord{}, selFrom, selTo))
	late := []state.FileRecord{seq(1, nameOne, "11:30:00.000", "12:00:00.000")}
	assertIDs(t, capture.Select(late, selFrom, selTo))
}

func TestSelect_Result_KeepsTheRowsUnchanged(t *testing.T) {
	// Catches: a selection that returns changed rows (a stripped RelPath, status or key).
	row := seq(1, nameOne, "09:00:00.000", "10:30:00.000")
	row.StoredSize = 321
	row.Key.RemoteModified, row.Key.RemoteSize = "mod", 77
	got := capture.Select([]state.FileRecord{row}, selFrom, selTo)
	if len(got) != 1 || !reflect.DeepEqual(got[0], row) {
		t.Fatalf("got %+v, want %+v", got, row)
	}
}

func TestSelect_FirstFileOfAStreamInAnotherService_IsNotChainedToTheLastFileOfTheOtherService(t *testing.T) {
	// Catches: a stream key without the service, which chains the first CallManager file to the
	// last CTIManager file of the same name. The CTIManager file ends at 12:00. The CallManager
	// file has no stamp and no predecessor in its own stream, so its start is unbounded and it is
	// in. Chained, it would start at 12:00, after the window, and drop out.
	cti := seq(1, nameOne, "09:00:00.000", "12:00:00.000")
	cti.Service = serviceCTI
	callManager := seq(2, nameOne, "", "10:30:00.000")
	assertIDs(t, capture.Select([]state.FileRecord{cti, callManager}, selFrom, selTo), 1, 2)
}

func TestSelect_ChainFollowsFirstSeenTimeNotTheID(t *testing.T) {
	// Catches: a chain ordered by ID. File 2 was seen at 11:30 and file 1 (a lower ID) at 12:00, so
	// by time file 2 comes first: it has no predecessor and is in, and file 1 starts at 11:30,
	// after the window, and is out. Ordered by ID the result would be the opposite: [1].
	rows := []state.FileRecord{
		seq(1, nameTwo, "", "12:00:00.000"),
		seq(2, nameOne, "", "11:30:00.000"),
	}
	assertIDs(t, capture.Select(rows, selFrom, selTo), 2)
}
