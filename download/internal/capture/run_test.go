package capture_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/capture"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

func run(t *testing.T, r *rig, req capture.Request) (capture.Result, error) {
	t.Helper()
	return capture.Run(context.Background(), r.deps, req)
}

// mustRun runs the capture and fails the test on an error.
func mustRun(t *testing.T, r *rig, req capture.Request) capture.Result {
	t.Helper()
	result, err := run(t, r, req)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	return result
}

// assertNothingWritten checks that the archive holds no capture and no unfinished one.
func assertNothingWritten(t *testing.T, r *rig) {
	t.Helper()
	if got := entries(t, r.archive); !reflect.DeepEqual(got, onlyLock) {
		t.Fatalf("archive holds %v, want only %v", got, onlyLock)
	}
}

// fetchedPlain is the row of a file that the Agent deleted and that CUCM lists without .gz, so that
// the bytes CUCM sends are the content.
func fetchedPlain(id int64, seq string, content []byte, seen time.Time) state.FileRecord {
	name := "SDL001_100_" + seq + ".txt"
	return state.FileRecord{
		ID: id, Service: serviceCM, Name: name, Status: state.StatusIngested, FirstSeenAt: seen,
		Key: state.FileKey{
			Cluster: clusterName, Node: "n1", RemotePath: sdlRoot + name,
			RemoteModified: "mod-" + seq, RemoteSize: int64(len(content)),
		},
	}
}

func TestRun_FilesInTheBuffer_AreCopiedAndTheManifestListsThem(t *testing.T) {
	// Catches: a file not copied from the buffer, a wrong path (the path of the buffer is kept below
	// the capture folder), changed content, a missing or wrong manifest, an unfinished folder or the
	// temporary area of the spool left behind, a source that stays open, and a wrong id.
	rowA, contentA := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	rowB, contentB := storedSDL(2, "000002", "10:31:00.000", clock("11:00:00.000"))
	r := newRig(t, rowA, rowB)
	r.stock(rowA, contentA)
	r.stock(rowB, contentB)

	result := mustRun(t, r, request())

	wantSize := int64(len(contentA) + len(contentB))
	if result.ID != captureID || result.Dir != filepath.Join(r.archive, captureID) ||
		result.Copied != 2 || result.Fetched != 0 || len(result.Missing) != 0 || result.Bytes != wantSize {
		t.Fatalf("result = %+v, want id %s, 2 copied, 0 fetched, nothing missing, %d bytes", result, captureID, wantSize)
	}
	if got := entries(t, r.archive); !reflect.DeepEqual(got, []string{".lock", captureID}) {
		t.Fatalf("archive holds %v", got)
	}
	if got := entries(t, result.Dir); !reflect.DeepEqual(got, []string{"capture.json", "logs"}) {
		t.Fatalf("capture folder holds %v, want capture.json and logs only", got)
	}
	paths, contents := tree(t, result.Dir)
	wantPaths := []string{
		"capture.json",
		"logs/c1/n1/CiscoCallManager/2026-11-18/SDL001_100_000001~h20261118T095900000+0000.txt",
		"logs/c1/n1/CiscoCallManager/2026-11-18/SDL001_100_000002~h20261118T103100000+0000.txt",
	}
	if !reflect.DeepEqual(paths, wantPaths) {
		t.Fatalf("files = %v, want %v", paths, wantPaths)
	}
	if contents[wantPaths[1]] != string(contentA) || contents[wantPaths[2]] != string(contentB) {
		t.Fatalf("content changed: %q", contents)
	}
	manifest, raw := readManifest(t, result.Dir)
	want := manifestFile{
		ID: captureID, Cluster: "c1", Node: "", From: "2026-11-18T09:00:00Z", To: "2026-11-18T12:00:00Z",
		Created: "2026-11-19T10:15:00Z", Copied: 2, Fetched: 0, Bytes: wantSize, Missing: []capture.Missing{},
	}
	if !reflect.DeepEqual(manifest, want) {
		t.Fatalf("manifest = %+v, want %+v", manifest, want)
	}
	if !strings.Contains(raw, `"missing": []`) {
		t.Fatalf("an empty missing list must be [] and not null:\n%s", raw)
	}
	if strings.Contains(raw, "record") {
		t.Fatalf("the manifest holds file content:\n%s", raw)
	}
	if r.buffer.closed != 2 {
		t.Fatalf("%d of 2 buffer sources were closed", r.buffer.closed)
	}
}

func TestRun_CaptureTimeInAnotherZone_GivesTheIDInUTC(t *testing.T) {
	// Catches: an id or a created time in the local zone. 12:15 at +02:00 is 10:15 UTC.
	rowA, contentA := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	r := newRig(t, rowA)
	r.stock(rowA, contentA)
	zone := time.FixedZone("test", 2*3600)
	r.deps.Now = func() time.Time { return time.Date(2026, 11, 19, 12, 15, 0, 0, zone) }
	result := mustRun(t, r, request())
	if result.ID != "capture-20261119T101500Z-c1" {
		t.Fatalf("id = %q", result.ID)
	}
	if manifest, _ := readManifest(t, result.Dir); manifest.Created != "2026-11-19T10:15:00Z" {
		t.Fatalf("created = %q", manifest.Created)
	}
}

func TestRun_RequestToTheStore_CarriesClusterNodeServicesAndAMarginOf24Hours(t *testing.T) {
	// Catches: a wrong cluster, node or service list, and rows loaded without the margin that a
	// file first seen just outside the window needs to be recognised as overlapping.
	r := newRig(t)
	req := request()
	req.Node = "n2"
	_, err := run(t, r, req)
	if !errors.Is(err, capture.ErrNothingToCapture) {
		t.Fatalf("err = %v, want ErrNothingToCapture", err)
	}
	wantServices := []string{serviceCM, serviceCTI}
	wantFrom, wantTo := windowFrom.Add(-24*time.Hour), windowTo.Add(24*time.Hour)
	if r.store.calls != 1 || r.store.cluster != "c1" || r.store.node != "n2" ||
		!reflect.DeepEqual(r.store.services, wantServices) || !r.store.from.Equal(wantFrom) || !r.store.to.Equal(wantTo) {
		t.Fatalf("store got %+v, want c1 n2 %v %v..%v", r.store, wantServices, wantFrom, wantTo)
	}
}

func TestRun_NodeFilter_CapturesOnlyThatNode(t *testing.T) {
	// Catches: a node filter that is not passed on (both nodes captured) or that drops everything.
	rowOne, contentOne := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	rowTwo, contentTwo := storedSDL(2, "000001", "09:59:00.000", clock("10:30:00.000"))
	rowTwo.Key.Node = "n2"
	rowTwo.RelPath = strings.Replace(rowTwo.RelPath, "/n1/", "/n2/", 1)
	cases := []struct {
		name string
		node string
		want []string
	}{
		{"all-nodes", "", []string{"n1", "n2"}},
		{"one-node", "n2", []string{"n2"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, rowOne, rowTwo)
			r.stock(rowOne, contentOne)
			r.stock(rowTwo, contentTwo)
			req := request()
			req.Node = c.node
			result := mustRun(t, r, req)
			paths, _ := tree(t, result.Dir)
			var nodes []string
			for _, path := range paths {
				if parts := strings.Split(path, "/"); len(parts) > 2 {
					nodes = append(nodes, parts[2])
				}
			}
			if !reflect.DeepEqual(nodes, c.want) {
				t.Fatalf("nodes captured = %v, want %v (paths %v)", nodes, c.want, paths)
			}
			if manifest, _ := readManifest(t, result.Dir); manifest.Node != c.node {
				t.Fatalf("manifest node = %q, want %q", manifest.Node, c.node)
			}
		})
	}
}

func TestRun_EvictingFileStillInTheBuffer_IsCopied(t *testing.T) {
	// Catches: a status check that accepts stored only. A file marked evicting is still on disk.
	row, content := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	row.Status = state.StatusEvicting
	r := newRig(t, row)
	r.stock(row, content)
	result := mustRun(t, r, request())
	if result.Copied != 1 || result.Fetched != 0 {
		t.Fatalf("result = %+v, want 1 copied", result)
	}
}

func TestRun_FileGoneFromTheBuffer_IsFetchedFromCUCMWhenTheSameVersionIsListed(t *testing.T) {
	// Catches: no fallback to CUCM, a fetched file that is stored compressed (it is stored
	// decompressed), a wrong day or name, and a wrong count. The Agent deleted the file after the
	// row was stored, so the buffer answers "not found". The path is that of the buffer.
	content := headed("09:59:00.000", "record fetched")
	row, packed := fetchedSDL(t, 1, "000001", content, clock("10:30:00.000"))
	row.Status = state.StatusStored
	row.RelPath = "logs/c1/n1/CiscoCallManager/2026-11-18/SDL001_100_000001~h20261118T095900000+0000.txt"
	row.StoredSize = int64(len(content))
	r := newRig(t, row)
	r.remote.offer(row, packed)

	result := mustRun(t, r, request())

	if result.Copied != 0 || result.Fetched != 1 || result.Bytes != int64(len(content)) || len(result.Missing) != 0 {
		t.Fatalf("result = %+v, want 1 fetched of %d bytes", result, len(content))
	}
	_, contents := tree(t, result.Dir)
	if got, ok := contents[row.RelPath]; !ok || got != string(content) {
		t.Fatalf("stored files = %q, want %s with the decompressed content", contents, row.RelPath)
	}
	if !reflect.DeepEqual(r.remote.nodeCalls, []string{""}) {
		t.Fatalf("ListNodes calls = %q, want one call to the Publisher", r.remote.nodeCalls)
	}
	if !reflect.DeepEqual(r.remote.getCalls(), []string{"n1|" + row.Key.RemotePath}) {
		t.Fatalf("GetOneFile calls = %v", r.remote.getCalls())
	}
	if r.remote.closed != 1 {
		t.Fatalf("%d of 1 CUCM bodies were closed", r.remote.closed)
	}
}

func TestRun_FileWithoutStoredPath_IsStoredUnderTheDayOfTheCapture(t *testing.T) {
	// Catches: a day taken from nothing (zero time, an error) when the row has no stored path. The
	// capture was made on 2026-11-19, so the day folder is 2026-11-19. The listed name ends in .gz,
	// so the file is decompressed and the stamp of its head (09:59:00.000 UTC) is added.
	content := headed("09:59:00.000", "record")
	row, packed := fetchedSDL(t, 1, "000001", content, clock("10:30:00.000"))
	r := newRig(t, row)
	r.remote.offer(row, packed)
	result := mustRun(t, r, request())
	paths, contents := tree(t, result.Dir)
	want := "logs/c1/n1/CiscoCallManager/2026-11-19/SDL001_100_000001~h20261118T095900000+0000.txt"
	if !reflect.DeepEqual(paths, []string{"capture.json", want}) || contents[want] != string(content) {
		t.Fatalf("files = %v, want %s", paths, want)
	}
}

func TestRun_ListedVersionDiffers_FileIsMissingAndNotFetched(t *testing.T) {
	// Catches: a fetch of a reused file name. CUCM reuses names, so the same path with another
	// date, another size, another path or no listing at all is another file. One case per part of
	// the version; each must report the file missing with the reason and fetch nothing.
	content := headed("09:59:00.000", "record")
	cases := []struct {
		name   string
		change func(*cucm.RemoteFile)
		drop   bool
	}{
		{"other-modified-date", func(f *cucm.RemoteFile) { f.ModifiedDate = "later" }, false},
		{"other-size", func(f *cucm.RemoteFile) { f.Size++ }, false},
		{"other-path", func(f *cucm.RemoteFile) { f.AbsolutePath += ".1" }, false},
		{"not-listed", nil, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			row, packed := fetchedSDL(t, 1, "000001", content, clock("10:30:00.000"))
			r := newRig(t, row)
			r.remote.offer(row, packed)
			key := "n1|" + serviceCM
			if c.drop {
				r.remote.listings[key] = nil
			} else {
				c.change(&r.remote.listings[key][0])
			}
			result := mustRun(t, r, request())
			wantMissing := []capture.Missing{{Node: "n1", Service: serviceCM, Name: "SDL001_100_000001.txt.gz", Reason: "no longer on CUCM"}}
			if result.Fetched != 0 || result.Copied != 0 || !reflect.DeepEqual(result.Missing, wantMissing) {
				t.Fatalf("result = %+v, want nothing fetched and %v missing", result, wantMissing)
			}
			if gets := r.remote.getCalls(); len(gets) != 0 {
				t.Fatalf("GetOneFile was called: %v", gets)
			}
			manifest, _ := readManifest(t, result.Dir)
			if !reflect.DeepEqual(manifest.Missing, wantMissing) || manifest.Fetched != 0 {
				t.Fatalf("manifest = %+v", manifest)
			}
		})
	}
}

func TestRun_ListingsAreRequestedOncePerNodeAndService_AsFullListings(t *testing.T) {
	// Catches: a listing request per file (load on CUCM), a listing with a time window (it must be
	// the full listing, so that an old version is still seen), and the node list asked more than once.
	content := headed("09:59:00.000", "record")
	var rows []state.FileRecord
	r := newRig(t)
	for index, seqNo := range []string{"000001", "000002", "000003"} {
		row, packed := fetchedSDL(t, int64(index+1), seqNo, content, clock(fmt.Sprintf("10:3%d:00.000", index)))
		rows = append(rows, row)
		r.remote.offer(row, packed)
	}
	otherNode, packed := fetchedSDL(t, 4, "000001", content, clock("10:40:00.000"))
	otherNode.Key.Node = "n2"
	rows = append(rows, otherNode)
	r.remote.offer(otherNode, packed)
	r.store.rows = rows

	result := mustRun(t, r, request())

	if result.Fetched != 4 {
		t.Fatalf("result = %+v, want 4 fetched", result)
	}
	want := []listCall{{node: "n1", service: serviceCM}, {node: "n2", service: serviceCM}}
	if !reflect.DeepEqual(r.remote.lists, want) {
		t.Fatalf("listing calls = %+v, want %+v with a nil window", r.remote.lists, want)
	}
	if !reflect.DeepEqual(r.remote.nodeCalls, []string{""}) {
		t.Fatalf("ListNodes calls = %q, want one", r.remote.nodeCalls)
	}
}

func TestRun_FailedNodeList_IsOnlyLoggedAndTheFetchGoesOn(t *testing.T) {
	// Catches: a failed node list that stops the capture. Only a rejected login does (see the
	// ErrAuth tests); the fetch itself decides whether the file can be had.
	content := headed("09:59:00.000", "record")
	row, packed := fetchedSDL(t, 1, "000001", content, clock("10:30:00.000"))
	r := newRig(t, row)
	r.remote.offer(row, packed)
	r.deps.Remote = nodeListFails{r.remote}
	result := mustRun(t, r, request())
	if result.Fetched != 1 {
		t.Fatalf("result = %+v, want 1 fetched", result)
	}
}

// nodeListFails makes ListNodes fail with an error that is not a login failure.
type nodeListFails struct{ *fakeRemote }

func (nodeListFails) ListNodes(context.Context, string) ([]cucm.Node, error) {
	return nil, fmt.Errorf("%w: node list", cucm.ErrUnavailable)
}

func TestRun_LostRow_IsReportedAndNeitherReadNorFetched(t *testing.T) {
	// Catches: a lost file that is looked up in the buffer or on CUCM, and one that is not reported.
	// The reason is the fixed word "lost".
	lost := fetchedPlain(1, "000001", nil, clock("10:30:00.000"))
	lost.Status = state.StatusLost
	lost.Key.RemoteSize = 500
	r := newRig(t, lost)
	result := mustRun(t, r, request())
	want := []capture.Missing{{Node: "n1", Service: serviceCM, Name: "SDL001_100_000001.txt", Reason: "lost"}}
	if !reflect.DeepEqual(result.Missing, want) || result.Copied != 0 || result.Fetched != 0 {
		t.Fatalf("result = %+v, want %v", result, want)
	}
	if len(r.buffer.openedPaths()) != 0 || len(r.remote.getCalls()) != 0 || len(r.remote.lists) != 0 || len(r.remote.nodeCalls) != 0 {
		t.Fatalf("a lost file caused calls: buffer %v, CUCM %v %v %v", r.buffer.openedPaths(), r.remote.nodeCalls, r.remote.lists, r.remote.getCalls())
	}
}

// twoFiles returns an unreadable first file and a good second file of one node, in this order, with
// the good one stocked in the buffer.
func twoFiles(t *testing.T) (r *rig, bad, good state.FileRecord) {
	t.Helper()
	bad, packed := fetchedSDL(t, 1, "000001", headed("09:59:00.000", "bad"), clock("10:30:00.000"))
	good, goodContent := storedSDL(2, "000002", "10:31:00.000", clock("11:00:00.000"))
	r = newRig(t, bad, good)
	r.remote.offer(bad, packed)
	r.stock(good, goodContent)
	return r, bad, good
}

func TestRun_FileErrorsOfTheFile_AreMissingAndTheCaptureGoesOn(t *testing.T) {
	// Catches: an error class of the file that aborts the capture instead of costing one file (cucm.ErrFileGone,
	// ErrProtocol, ErrTooLarge), a class missing from the list, an error that is matched by text
	// and not by errors.Is (the wrapped cases), and a missing file that is not reported with the
	// text of its error. The second file is good and must still be captured.
	cases := []struct {
		name string
		err  error
	}{
		{"file-gone", fmt.Errorf("%w: GetOneFile: no such file", cucm.ErrFileGone)},
		{"protocol", fmt.Errorf("%w: GetOneFile: odd reply", cucm.ErrProtocol)},
		{"too-large", fmt.Errorf("%w: GetOneFile: too much", cucm.ErrTooLarge)},
		{"wrapped-twice", fmt.Errorf("outer: %w", fmt.Errorf("%w: inner", cucm.ErrFileGone))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r, bad, _ := twoFiles(t)
			r.remote.getErr["n1|"+bad.Key.RemotePath] = c.err
			result := mustRun(t, r, request())
			want := []capture.Missing{{Node: "n1", Service: serviceCM, Name: bad.Name, Reason: c.err.Error()}}
			if !reflect.DeepEqual(result.Missing, want) || result.Copied != 1 || result.Fetched != 0 {
				t.Fatalf("result = %+v, want 1 copied and %v missing", result, want)
			}
		})
	}
}

func TestRun_ThrottledOrUnavailableNode_StopsTheCallsToThatNodeOnly(t *testing.T) {
	// Catches: a throttled or unavailable node that is called again for every later file (load
	// on a node that asked for relief), the same on the listing, and a block that spreads to the
	// other node. n1 has two fetch rows, n2 one. The failing call comes first and the second row of
	// n1 must be missing with the same reason, without a call. n2 is fetched.
	for _, kind := range []error{cucm.ErrThrottled, cucm.ErrUnavailable} {
		for _, where := range []string{"on-fetch", "on-listing"} {
			t.Run(kind.Error()+"-"+where, func(t *testing.T) {
				content := headed("09:59:00.000", "record")
				first, packedFirst := fetchedSDL(t, 1, "000001", content, clock("10:30:00.000"))
				second, packedSecond := fetchedSDL(t, 2, "000002", content, clock("10:31:00.000"))
				other, packedOther := fetchedSDL(t, 3, "000001", content, clock("10:32:00.000"))
				other.Key.Node = "n2"
				r := newRig(t, first, second, other)
				r.remote.offer(first, packedFirst)
				r.remote.offer(second, packedSecond)
				r.remote.offer(other, packedOther)
				failure := fmt.Errorf("%w: server said no", kind)
				if where == "on-fetch" {
					r.remote.getErr["n1|"+first.Key.RemotePath] = failure
				} else {
					r.remote.listErr["n1|"+serviceCM] = failure
				}

				result := mustRun(t, r, request())

				want := []capture.Missing{
					{Node: "n1", Service: serviceCM, Name: first.Name, Reason: failure.Error()},
					{Node: "n1", Service: serviceCM, Name: second.Name, Reason: failure.Error()},
				}
				if !reflect.DeepEqual(result.Missing, want) || result.Fetched != 1 {
					t.Fatalf("result = %+v, want 1 fetched and %v missing", result, want)
				}
				wantGets := []string{"n2|" + other.Key.RemotePath}
				if where == "on-fetch" {
					wantGets = []string{"n1|" + first.Key.RemotePath, "n2|" + other.Key.RemotePath}
				}
				if got := r.remote.getCalls(); !reflect.DeepEqual(got, wantGets) {
					t.Fatalf("GetOneFile calls = %v, want %v", got, wantGets)
				}
				if n1Lists := countLists(r.remote, "n1"); n1Lists != 1 {
					t.Fatalf("%d listings of n1, want 1", n1Lists)
				}
			})
		}
	}
}

func countLists(remote *fakeRemote, node string) int {
	count := 0
	for _, call := range remote.lists {
		if call.node == node {
			count++
		}
	}
	return count
}

func TestRun_SpoolErrorsOfTheFile_AreMissingAndTheCaptureGoesOn(t *testing.T) {
	// Catches: a spool error of one file that aborts the capture: ErrSizeMismatch (stored size
	// lies), ErrTooLarge (content above the limit), ErrInvalidName (a control character in the
	// name) and ErrCorrupt (not a gzip stream). Also a half-written file left in the capture.
	cases := []struct {
		name     string
		sentinel error
		prepare  func(r *rig, bad state.FileRecord) state.FileRecord
	}{
		{"size-mismatch", spool.ErrSizeMismatch, func(r *rig, bad state.FileRecord) state.FileRecord {
			content := headed("09:59:00.000", "bad")
			bad.Status, bad.RelPath, bad.StoredSize = state.StatusStored, "logs/c1/n1/CiscoCallManager/2026-11-18/x.txt", int64(len(content))+1
			r.buffer.files[bad.RelPath] = content
			return bad
		}},
		{"content-too-large", spool.ErrTooLarge, func(r *rig, bad state.FileRecord) state.FileRecord {
			// 200 bytes of record put this file above the limit of 150; the good file is below it.
			content := headed("09:59:00.000", strings.Repeat("b", 200))
			bad.Status, bad.RelPath, bad.StoredSize = state.StatusStored, "logs/c1/n1/CiscoCallManager/2026-11-18/x.txt", int64(len(content))
			r.buffer.files[bad.RelPath] = content
			r.deps.MaxContentBytes = 150
			return bad
		}},
		{"invalid-name", spool.ErrInvalidName, func(r *rig, bad state.FileRecord) state.FileRecord {
			content := headed("09:59:00.000", "bad")
			bad.Name = "SDL001_100_000001\x01.txt.gz"
			bad.Status, bad.RelPath, bad.StoredSize = state.StatusStored, "logs/c1/n1/CiscoCallManager/2026-11-18/x.txt", int64(len(content))
			r.buffer.files[bad.RelPath] = content
			return bad
		}},
		{"corrupt-gzip", spool.ErrCorrupt, func(r *rig, bad state.FileRecord) state.FileRecord {
			notGzip := []byte("this is not a gzip stream at all")
			bad.Key.RemoteSize = int64(len(notGzip))
			r.remote.listings["n1|"+serviceCM] = []cucm.RemoteFile{{
				Name: bad.Name, AbsolutePath: bad.Key.RemotePath, ModifiedDate: bad.Key.RemoteModified, Size: bad.Key.RemoteSize,
			}}
			r.remote.content["n1|"+bad.Key.RemotePath] = notGzip
			return bad
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r, bad, _ := twoFiles(t)
			bad = c.prepare(r, bad)
			r.store.rows[0] = bad
			result := mustRun(t, r, request())
			if len(result.Missing) != 1 || result.Missing[0].Name != bad.Name || result.Missing[0].Node != "n1" ||
				!strings.Contains(result.Missing[0].Reason, c.sentinel.Error()) {
				t.Fatalf("missing = %+v, want one entry for %s with %q", result.Missing, bad.Name, c.sentinel)
			}
			if result.Copied != 1 || result.Fetched != 0 || result.Bytes == 0 {
				t.Fatalf("result = %+v, want the second file copied", result)
			}
			paths, _ := tree(t, result.Dir)
			want := []string{"capture.json", "logs/c1/n1/CiscoCallManager/2026-11-18/SDL001_100_000002~h20261118T103100000+0000.txt"}
			if !reflect.DeepEqual(paths, want) {
				t.Fatalf("files = %v, want %v", paths, want)
			}
		})
	}
}

func TestRun_SizeMismatchReason_NamesTheSizes(t *testing.T) {
	// Catches: a reason that does not say what went wrong. The stored size is 1 above the real
	// size L, so the reason is exactly "source size mismatch: read L bytes, listed L+1".
	content := headed("09:59:00.000", "bad")
	row, _ := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	row.StoredSize = int64(len(content)) + 1
	r := newRig(t, row)
	r.stock(row, content)
	result := mustRun(t, r, request())
	want := fmt.Sprintf("source size mismatch: read %d bytes, listed %d", len(content), len(content)+1)
	if len(result.Missing) != 1 || result.Missing[0].Reason != want {
		t.Fatalf("missing = %+v, want reason %q", result.Missing, want)
	}
}

func TestRun_ErrorsThatAreNotOfTheFile_AbortAndLeaveNothing(t *testing.T) {
	// Catches: a rejected login (ErrAuth) or an unknown error that is recorded as a missing file and
	// lets the capture look complete, a login tried again for the second file, and a
	// folder left behind. ErrAuth is checked on each of the three CUCM calls. Each error is placed
	// on the first of two files, and the run must return it, write nothing and not go on.
	boom := errors.New("input/output error")
	cases := []struct {
		name  string
		setup func(r *rig, bad *state.FileRecord)
		want  error
	}{
		{"auth-on-fetch", func(r *rig, bad *state.FileRecord) {
			r.remote.getErr["n1|"+bad.Key.RemotePath] = fmt.Errorf("%w: GetOneFile", cucm.ErrAuth)
		}, cucm.ErrAuth},
		{"auth-on-listing", func(r *rig, _ *state.FileRecord) {
			r.remote.listErr["n1|"+serviceCM] = fmt.Errorf("%w: selectLogFiles", cucm.ErrAuth)
		}, cucm.ErrAuth},
		{"auth-on-node-list", func(r *rig, _ *state.FileRecord) {
			r.deps.Remote = nodeListAuth{r.remote}
		}, cucm.ErrAuth},
		{"unknown-error-on-fetch", func(r *rig, bad *state.FileRecord) {
			r.remote.getErr["n1|"+bad.Key.RemotePath] = boom
		}, boom},
		{"unknown-error-on-listing", func(r *rig, _ *state.FileRecord) {
			r.remote.listErr["n1|"+serviceCM] = boom
		}, boom},
		{"read-error-in-the-buffer", func(r *rig, bad *state.FileRecord) {
			bad.Status, bad.RelPath, bad.StoredSize = state.StatusStored, "logs/c1/n1/CiscoCallManager/2026-11-18/x.txt", 10
			r.buffer.readers[bad.RelPath] = func() io.Reader { return iotest.ErrReader(boom) }
		}, boom},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r, bad, _ := twoFiles(t)
			c.setup(r, &bad)
			r.store.rows[0] = bad
			result, err := run(t, r, request())
			if !errors.Is(err, c.want) {
				t.Fatalf("err = %v, want %v", err, c.want)
			}
			if !reflect.DeepEqual(result, capture.Result{}) {
				t.Fatalf("result = %+v, want the zero Result", result)
			}
			assertNothingWritten(t, r)
			if gets := r.remote.getCalls(); len(gets) > 1 {
				t.Fatalf("the capture went on after the error: %v", gets)
			}
			if opened := r.buffer.openedPaths(); len(opened) > 1 {
				t.Fatalf("the capture went on after the error: %v", opened)
			}
		})
	}
}

// nodeListAuth makes ListNodes fail with a rejected login.
type nodeListAuth struct{ *fakeRemote }

func (nodeListAuth) ListNodes(context.Context, string) ([]cucm.Node, error) {
	return nil, fmt.Errorf("%w: GetClusterInfoList", cucm.ErrAuth)
}

func TestRun_ArchiveWriteFails_AbortsAndRemovesTheUnfinishedFolder(t *testing.T) {
	// Catches: a write error (a full or read-only archive) that is recorded as a missing file, so
	// that the capture looks complete, and an unfinished folder left behind. The test blocks
	// the cluster folder inside the unfinished capture with a regular file, which is a write error of
	// the same kind. The second file must not be tried.
	rowA, contentA := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	rowB, contentB := storedSDL(2, "000002", "10:31:00.000", clock("11:00:00.000"))
	r := newRig(t, rowA, rowB)
	r.stock(rowA, contentA)
	r.stock(rowB, contentB)
	r.buffer.onOpen = func(string) {
		blocker := filepath.Join(r.archive, ".partial-"+captureID, "logs", "c1")
		if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
			t.Errorf("cannot block the folder: %v", err)
		}
	}

	result, err := run(t, r, request())

	if !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("err = %v, want the write error (ENOTDIR)", err)
	}
	if !reflect.DeepEqual(result, capture.Result{}) {
		t.Fatalf("result = %+v, want the zero Result", result)
	}
	assertNothingWritten(t, r)
	if opened := r.buffer.openedPaths(); len(opened) != 1 {
		t.Fatalf("buffer opened %v, want only the first file", opened)
	}
}

// cancellingReader cancels the context on its first read and then fails with err.
func cancellingReader(cancel context.CancelFunc, err error) func() io.Reader {
	return func() io.Reader {
		return readerFunc(func([]byte) (int, error) {
			cancel()
			return 0, err
		})
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func TestRun_CancelledDuringABufferRead_AbortsAndIsNeverMissing(t *testing.T) {
	// Catches: a cancel that is not honoured in the buffer. A read that fails because the context was cancelled is recorded as
	// a missing file, or the capture ends with a result. Both an error that is context.Canceled and
	// an error that only follows the cancel (an interrupted read) must abort.
	for name, readErr := range map[string]error{
		"read-returns-canceled":     context.Canceled,
		"read-error-after-a-cancel": errors.New("read interrupted"),
	} {
		t.Run(name, func(t *testing.T) {
			r, bad, _ := twoFiles(t)
			bad.Status, bad.RelPath, bad.StoredSize = state.StatusStored, "logs/c1/n1/CiscoCallManager/2026-11-18/x.txt", 10
			r.store.rows[0] = bad
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r.buffer.readers[bad.RelPath] = cancellingReader(cancel, readErr)

			result, err := capture.Run(ctx, r.deps, request())

			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v, want context.Canceled", err)
			}
			if !reflect.DeepEqual(result, capture.Result{}) {
				t.Fatalf("result = %+v, want the zero Result (nothing recorded as missing)", result)
			}
			assertNothingWritten(t, r)
		})
	}
}

func TestRun_CancelledDuringACUCMCall_AbortsEvenIfTheErrorIsOfAFileClass(t *testing.T) {
	// Catches: a cancel that is not honoured on CUCM. The call fails with an error that would cost one file (unavailable,
	// throttled, file gone) while the context is cancelled. The cancel is the cause, so the capture
	// must abort and the file must not be recorded as missing or the node as blocked.
	cases := []struct {
		name string
		hook func(r *rig, cancel context.CancelFunc, failure error)
	}{
		{"during-fetch", func(r *rig, cancel context.CancelFunc, failure error) {
			r.remote.beforeGet = func(context.Context, string, string) error { cancel(); return failure }
		}},
		{"during-listing", func(r *rig, cancel context.CancelFunc, failure error) {
			r.remote.beforeList = func(context.Context, string, string) error { cancel(); return failure }
		}},
	}
	for _, c := range cases {
		for _, failure := range []error{cucm.ErrUnavailable, cucm.ErrThrottled, cucm.ErrFileGone, context.Canceled} {
			t.Run(c.name+"-"+failure.Error(), func(t *testing.T) {
				r, _, _ := twoFiles(t)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				c.hook(r, cancel, fmt.Errorf("%w: interrupted", failure))

				result, err := capture.Run(ctx, r.deps, request())

				if !errors.Is(err, context.Canceled) {
					t.Fatalf("err = %v, want context.Canceled", err)
				}
				if !reflect.DeepEqual(result, capture.Result{}) {
					t.Fatalf("result = %+v, want the zero Result", result)
				}
				assertNothingWritten(t, r)
			})
		}
	}
}

func TestRun_ContextCancelledBetweenFiles_AbortsBeforeTheNextFile(t *testing.T) {
	// Catches: no check of the context between files, so that a cancelled capture goes on to the
	// end and ends as a finished one. The first file is read in full, the context is cancelled
	// while it is opened, and the second file must not be opened.
	rowA, contentA := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	rowB, contentB := storedSDL(2, "000002", "10:31:00.000", clock("11:00:00.000"))
	r := newRig(t, rowA, rowB)
	r.stock(rowA, contentA)
	r.stock(rowB, contentB)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.buffer.onOpen = func(string) { cancel() }

	_, err := capture.Run(ctx, r.deps, request())

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if opened := r.buffer.openedPaths(); len(opened) != 1 {
		t.Fatalf("buffer opened %v, want only the first file", opened)
	}
	assertNothingWritten(t, r)
}

func TestRun_ContextAlreadyCancelled_WritesNothing(t *testing.T) {
	// Catches: work done for a capture that was cancelled before it started.
	rowA, contentA := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	r := newRig(t, rowA)
	r.stock(rowA, contentA)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := capture.Run(ctx, r.deps, request())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	assertNothingWritten(t, r)
	if opened := r.buffer.openedPaths(); len(opened) != 0 {
		t.Fatalf("buffer opened %v", opened)
	}
}

func TestRun_PlannedSize_IsCheckedBeforeAnythingIsWritten_AtTheBoundary(t *testing.T) {
	// Catches: a planned size that is not checked up front, an off-by-one (limit - 1, limit), a
	// stored file counted twice when two rows point to the same path, a lost file that adds its
	// listed size (1000), and a fetched file counted with a wrong size. Worked out by hand:
	// planned = stored size of A once + listed size of N = lenA + lenN. The lost row adds nothing.
	_, contentA := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	contentN := headed("10:35:00.000", "record new")
	lenA, lenN := int64(len(contentA)), int64(len(contentN))
	build := func(t *testing.T) *rig {
		rowA, _ := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
		dup := rowA
		dup.ID, dup.Key.RemoteModified, dup.FirstSeenAt = 2, "mod-dup", clock("10:31:00.000")
		lost := fetchedPlain(4, "000008", nil, clock("10:36:00.000"))
		lost.Status, lost.Key.RemoteSize = state.StatusLost, 1000
		fetch := fetchedPlain(3, "000009", contentN, clock("10:40:00.000"))
		r := newRig(t, rowA, dup, lost, fetch)
		r.stock(rowA, contentA)
		r.remote.listings["n1|"+serviceCM] = []cucm.RemoteFile{{
			Name: fetch.Name, AbsolutePath: fetch.Key.RemotePath, ModifiedDate: fetch.Key.RemoteModified, Size: lenN,
		}}
		r.remote.content["n1|"+fetch.Key.RemotePath] = contentN
		return r
	}
	t.Run("one-byte-below-the-planned-size", func(t *testing.T) {
		r := build(t)
		r.deps.MaxBytes = lenA + lenN - 1
		result, err := run(t, r, request())
		if !errors.Is(err, capture.ErrTooLarge) {
			t.Fatalf("err = %v, want ErrTooLarge", err)
		}
		if !reflect.DeepEqual(result, capture.Result{}) {
			t.Fatalf("result = %+v", result)
		}
		assertNothingWritten(t, r)
		if opened := r.buffer.openedPaths(); len(opened) != 0 || len(r.remote.getCalls()) != 0 {
			t.Fatalf("files were read before the check: %v %v", opened, r.remote.getCalls())
		}
	})
	t.Run("exactly-the-planned-size", func(t *testing.T) {
		r := build(t)
		r.deps.MaxBytes = lenA + lenN
		result := mustRun(t, r, request())
		wantMissing := []capture.Missing{{Node: "n1", Service: serviceCM, Name: "SDL001_100_000008.txt", Reason: "lost"}}
		if result.Bytes != lenA+lenN || result.Copied != 2 || result.Fetched != 1 || !reflect.DeepEqual(result.Missing, wantMissing) {
			t.Fatalf("result = %+v, want %d bytes (the duplicate path adds nothing), 2 copied, 1 fetched", result, lenA+lenN)
		}
	})
}

func TestRun_WrittenSize_IsCheckedAfterEachFile_AtTheBoundary(t *testing.T) {
	// Catches: no check of the written size (the listed compressed size is far below the decoded
	// size), a check that looks at one file and not the running total, and an off-by-one at the
	// limit. Each file is n 'a' bytes, compressed to about 30 bytes, so the planned size is small
	// and only the written size can stop the run. Totals by hand: 600+400 = 1000 and 600.
	cases := []struct {
		name  string
		sizes []int
		limit int64
		ok    bool
	}{
		{"two-files-exactly-the-limit", []int{600, 400}, 1000, true},
		{"two-files-one-byte-above", []int{600, 400}, 999, false},
		{"one-file-exactly-the-limit", []int{600}, 600, true},
		{"one-file-one-byte-above", []int{600}, 599, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var rows []state.FileRecord
			r := newRig(t)
			for index, size := range c.sizes {
				row, packed := fetchedSDL(t, int64(index+1), fmt.Sprintf("00000%d", index+1), bytes.Repeat([]byte("a"), size), clock(fmt.Sprintf("10:3%d:00.000", index)))
				rows = append(rows, row)
				r.remote.offer(row, packed)
			}
			r.store.rows = rows
			r.deps.MaxBytes = c.limit
			result, err := run(t, r, request())
			if c.ok {
				if err != nil || result.Bytes != c.limit || result.Fetched != len(c.sizes) {
					t.Fatalf("result = %+v, err = %v, want %d bytes", result, err, c.limit)
				}
				return
			}
			if !errors.Is(err, capture.ErrTooLarge) || !reflect.DeepEqual(result, capture.Result{}) {
				t.Fatalf("result = %+v, err = %v, want ErrTooLarge", result, err)
			}
			assertNothingWritten(t, r)
		})
	}
}

func TestRun_ContentAboveMaxContentBytes_IsMissingAtTheBoundary(t *testing.T) {
	// Catches: the per-file content limit that is not passed to the store, or off by one. A file of
	// exactly the limit is stored; one byte above it is missing, not an abort (spool.ErrTooLarge).
	content := bytes.Repeat([]byte("a"), 1000)
	cases := []struct {
		name  string
		limit int64
		ok    bool
	}{{"exactly-the-limit", 1000, true}, {"one-byte-above", 999, false}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			row, packed := fetchedSDL(t, 1, "000001", content, clock("10:30:00.000"))
			r := newRig(t, row)
			r.remote.offer(row, packed)
			r.deps.MaxContentBytes = c.limit
			result := mustRun(t, r, request())
			if c.ok && (result.Fetched != 1 || result.Bytes != 1000 || len(result.Missing) != 0) {
				t.Fatalf("result = %+v, want the file stored", result)
			}
			if !c.ok && (result.Fetched != 0 || result.Bytes != 0 || len(result.Missing) != 1) {
				t.Fatalf("result = %+v, want the file missing", result)
			}
		})
	}
}

func TestRun_WhileRunning_OnlyAnUnfinishedFolderExists_AndAfterwardsOnlyTheFinishedOne(t *testing.T) {
	// Catches: a capture that is written straight into its final folder, so that a reader sees a
	// half-done capture with or without capture.json, and an unfinished folder that is not renamed.
	row, content := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	r := newRig(t, row)
	r.stock(row, content)
	var during []string
	var partialHasManifest bool
	r.buffer.onOpen = func(string) {
		during = entries(t, r.archive)
		_, err := os.Stat(filepath.Join(r.archive, ".partial-"+captureID, "capture.json"))
		partialHasManifest = err == nil
	}
	result := mustRun(t, r, request())
	if want := []string{".lock", ".partial-" + captureID}; !reflect.DeepEqual(during, want) {
		t.Fatalf("while running the archive holds %v, want %v", during, want)
	}
	if partialHasManifest {
		t.Fatal("capture.json exists before the capture is finished")
	}
	if got := entries(t, r.archive); !reflect.DeepEqual(got, []string{".lock", captureID}) {
		t.Fatalf("afterwards the archive holds %v", got)
	}
	if _, err := os.Stat(filepath.Join(result.Dir, "capture.json")); err != nil {
		t.Fatalf("capture.json: %v", err)
	}
}

func TestRun_CaptureOfTheSameSecondAndCluster_IsRefusedAndTheFirstStaysUntouched(t *testing.T) {
	// Catches: an overwrite or merge into an existing capture (same id), and an unfinished folder
	// left behind by the refusal.
	row, content := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	r := newRig(t, row)
	r.stock(row, content)
	existing := filepath.Join(r.archive, captureID)
	if err := os.MkdirAll(existing, 0o750); err != nil {
		t.Fatal(err)
	}
	keep := filepath.Join(existing, "keep.txt")
	if err := os.WriteFile(keep, []byte("mine"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := run(t, r, request())
	if err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("err = %v, want the refusal", err)
	}
	if got := entries(t, r.archive); !reflect.DeepEqual(got, []string{".lock", captureID}) {
		t.Fatalf("archive holds %v", got)
	}
	if got := entries(t, existing); !reflect.DeepEqual(got, []string{"keep.txt"}) {
		t.Fatalf("existing capture holds %v", got)
	}
}

func TestRun_InvalidRequest_IsRefusedBeforeAnythingIsCreated(t *testing.T) {
	// Catches: a request that is run, or that creates the archive or calls the store first. A
	// cluster or node name that could leave the folder ("../x", "a/b"), an empty or wrongly ordered
	// window and a missing archive folder are refused with ErrInvalidRequest.
	cases := []struct {
		name   string
		change func(d *capture.Deps, req *capture.Request)
	}{
		{"no-archive-dir", func(d *capture.Deps, _ *capture.Request) { d.ArchiveDir = "" }},
		{"empty-cluster", func(_ *capture.Deps, req *capture.Request) { req.Cluster = "" }},
		{"cluster-with-dots-and-slash", func(_ *capture.Deps, req *capture.Request) { req.Cluster = "../c1" }},
		{"cluster-with-slash", func(_ *capture.Deps, req *capture.Request) { req.Cluster = "a/b" }},
		{"cluster-starting-with-hyphen", func(_ *capture.Deps, req *capture.Request) { req.Cluster = "-c1" }},
		{"cluster-with-space", func(_ *capture.Deps, req *capture.Request) { req.Cluster = "c 1" }},
		{"node-with-slash", func(_ *capture.Deps, req *capture.Request) { req.Node = "../n1" }},
		{"node-with-space", func(_ *capture.Deps, req *capture.Request) { req.Node = "bad node" }},
		{"empty-window", func(_ *capture.Deps, req *capture.Request) { req.To = req.From }},
		{"window-reversed", func(_ *capture.Deps, req *capture.Request) { req.From, req.To = req.To, req.From }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t)
			req := request()
			c.change(&r.deps, &req)
			_, err := capture.Run(context.Background(), r.deps, req)
			if !errors.Is(err, capture.ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
			if r.store.calls != 0 {
				t.Fatal("the store was called")
			}
			if _, statErr := os.Stat(r.archive); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("the archive folder was created: %v", statErr)
			}
		})
	}
}

func TestRun_WindowOfOneNanosecond_IsValid(t *testing.T) {
	// Catches: a window check that is off by one (From.Before(To) must accept the smallest window).
	r := newRig(t)
	req := request()
	req.To = req.From.Add(time.Nanosecond)
	_, err := run(t, r, req)
	if !errors.Is(err, capture.ErrNothingToCapture) {
		t.Fatalf("err = %v, want ErrNothingToCapture (valid request, no rows)", err)
	}
}

func TestRun_NothingOverlapsTheWindow_WritesNothing(t *testing.T) {
	// Catches: an empty capture folder or manifest for an empty selection, and a wrong error. One
	// case has no rows at all, one has a file that ended 1 ms before the window.
	early, content := storedSDL(1, "000001", "08:00:00.000", clock("08:59:59.999"))
	cases := map[string][]state.FileRecord{"no-rows": nil, "ended-before-the-window": {early}}
	for name, rows := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, rows...)
			r.stock(early, content)
			result, err := run(t, r, request())
			if !errors.Is(err, capture.ErrNothingToCapture) {
				t.Fatalf("err = %v, want ErrNothingToCapture", err)
			}
			if !reflect.DeepEqual(result, capture.Result{}) {
				t.Fatalf("result = %+v", result)
			}
			assertNothingWritten(t, r)
		})
	}
}

func TestRun_StoreError_IsReturnedAndNothingIsWritten(t *testing.T) {
	// Catches: a database error that is swallowed or that leaves a folder.
	r := newRig(t)
	boom := errors.New("database is locked")
	r.store.err = boom
	_, err := run(t, r, request())
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the store error", err)
	}
	assertNothingWritten(t, r)
}

func TestRun_FileOutsideTheClassesOfACapture_IsNotCaptured(t *testing.T) {
	// Catches: Select not applied in Run, so that every row of the services is copied. The row is a
	// Tomcat-style file named like an SDL file, in the CallManager service list of the store.
	good, goodContent := storedSDL(1, "000001", "09:59:00.000", clock("10:30:00.000"))
	other, otherContent := storedSDL(2, "000002", "10:31:00.000", clock("11:00:00.000"))
	other.Name = "ccm000002.txt"
	r := newRig(t, good, other)
	r.stock(good, goodContent)
	r.stock(other, otherContent)
	result := mustRun(t, r, request())
	if result.Copied != 1 {
		t.Fatalf("result = %+v, want 1 copied", result)
	}
	if opened := r.buffer.openedPaths(); !reflect.DeepEqual(opened, []string{good.RelPath}) {
		t.Fatalf("buffer opened %v", opened)
	}
}
