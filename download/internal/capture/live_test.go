package capture_test

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// absorbedCallLog makes a real state with a call log that a live file sealed and returns the
// row that the capture reads for it, the bytes CUCM serves for the closed file, and the live path
// that holds the content. The state is real so that the row has the shape the store gives it: status
// pending, no stored path.
func absorbedCallLog(t *testing.T, content string) (state.FileRecord, []byte, string) {
	t.Helper()
	store, err := state.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ctx := context.Background()
	const (
		active = "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000001.txt.gzo"
		closed = "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000001.txt.gz"
		rel    = "live/c1/n1/CiscoCallManager/calllogs_00000001~g20261118T100000Z.txt"
	)
	packed := gz(t, []byte(content))
	seen := clock("10:30:00.000")
	if _, err := store.DiscoverLive(ctx, clusterName, "n1", serviceCM, []state.LiveListed{{RemotePath: active, Modified: "m1", Size: 10}}, false, seen, nil); err != nil {
		t.Fatal(err)
	}
	entry, _, err := store.LiveEntryFor(ctx, clusterName, "n1", active)
	if err != nil {
		t.Fatal(err)
	}
	err = store.CommitLive(ctx, state.LiveCommit{
		EntryID: entry.ID, Now: seen, Offset: int64(len(content)), PrefixSHA256: "h", Appended: int64(len(content)),
		NewGeneration: &state.LiveNewGeneration{RelPath: rel}, Seal: state.SealSuccessor,
		Closed: &state.DiscoveredFile{
			Key:     state.FileKey{Cluster: clusterName, Node: "n1", RemotePath: closed, RemoteModified: "mod-cl", RemoteSize: int64(len(packed))},
			Service: serviceCM, Name: "calllogs_00000001.txt.gz", Priority: 2,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := store.FilesFirstSeen(ctx, clusterName, "", []string{serviceCM}, windowFrom, windowTo)
	if err != nil || len(rows) != 1 {
		t.Fatalf("FilesFirstSeen = %+v, %v; want the one absorbed row", rows, err)
	}
	return rows[0], packed, rel
}

func TestRun_AbsorbedCallLog_IsFetchedAgainFromCUCMAndNotCopiedFromTheLiveFile(t *testing.T) {
	// A sealed call log whose closed file is not stored yet has a pending row, so the capture
	// fetches the closed file from CUCM, as it does for any closed file, and stores it decompressed
	// in logs/ of the capture. The live file that holds the same content is never read or copied.
	// Catches: a capture that copies from live/ (a growing file must not be captured), one that
	// reads the live path as a stored path, a row that is skipped, a capture folder that holds
	// live/, and a file that lands under another name or day. The capture is made at 2026-11-19, so
	// the day is 2026-11-19; the content has no file head, so the name has no stamp.
	content := "2026/11/18 10:00:00.000 |CC |one\n2026/11/18 10:01:00.000 |CC |two\n"
	row, packed, rel := absorbedCallLog(t, content)
	if row.Status != state.StatusPending || row.RelPath != "" || row.StoredSize != 0 {
		t.Fatalf("test bug: the row = %+v, want pending without a stored path", row)
	}
	r := newRig(t, row)
	r.remote.offer(row, packed)
	r.buffer.files[rel] = []byte("content of the live file, which must not be copied")

	result := mustRun(t, r, request())

	if result.Fetched != 1 || result.Copied != 0 || len(result.Missing) != 0 || result.Bytes != int64(len(content)) {
		t.Fatalf("result = %+v, want 1 fetched of %d bytes", result, len(content))
	}
	if got := r.buffer.openedPaths(); len(got) != 0 {
		t.Fatalf("the buffer was opened for %v, want no access at all", got)
	}
	if got := r.remote.getCalls(); !reflect.DeepEqual(got, []string{"n1|" + row.Key.RemotePath}) {
		t.Fatalf("GetOneFile calls = %v, want the closed file once", got)
	}
	paths, contents := tree(t, result.Dir)
	want := "logs/c1/n1/CiscoCallManager/2026-11-19/calllogs_00000001.txt"
	if !reflect.DeepEqual(paths, []string{"capture.json", want}) || contents[want] != content {
		t.Fatalf("capture holds %v with %q, want %s with the decoded content", paths, contents[want], want)
	}
	for _, folder := range []string{"live", ".tmp"} {
		if _, err := os.Stat(filepath.Join(result.Dir, folder)); !os.IsNotExist(err) {
			t.Errorf("the finished capture holds %s/ (%v)", folder, err)
		}
	}
}

func TestRun_AbsorbedCallLogNoLongerListedOnCUCM_IsMissingAndNeverTakenFromTheLiveFile(t *testing.T) {
	// The closed file is gone from CUCM. The live copy exists, but it is not a source (live
	// files are never captured). The file is reported missing with the reason "no longer on CUCM".
	// Catches: a silent fallback to live/.
	content := "2026/11/18 10:00:00.000 |CC |one\n"
	row, _, rel := absorbedCallLog(t, content)
	r := newRig(t, row)
	r.buffer.files[rel] = []byte(content)
	result := mustRun(t, r, request())
	if result.Fetched != 0 || result.Copied != 0 || len(result.Missing) != 1 || result.Missing[0].Reason != "no longer on CUCM" {
		t.Fatalf("result = %+v, want the file missing", result)
	}
	if got := r.buffer.openedPaths(); len(got) != 0 {
		t.Fatalf("the buffer was opened for %v", got)
	}
	paths, _ := tree(t, result.Dir)
	if !reflect.DeepEqual(paths, []string{"capture.json"}) {
		t.Fatalf("capture holds %v, want only the manifest", paths)
	}
}
