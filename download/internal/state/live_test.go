package state_test

import (
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// All data is synthetic. The live entries of these tests belong to cluster c1, node n1.
const (
	liveService = "Cisco CallManager"
	callLogPath = "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000001.txt.gzo"
	closedPath  = "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000001.txt.gz"
	genOne      = "live/c1/n1/CiscoCallManager/calllogs_00000001~g20261120T100000Z.txt"
	genTwo      = "live/c1/n1/CiscoCallManager/calllogs_00000001~g20261120T110000Z.txt"
	hashOfTaken = "9f2a1c0000000000000000000000000000000000000000000000000000000001" // a stand-in for a prefix hash
	emptyHash   = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)

var l0 = time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)

func listed(path, modified string, size int64) state.LiveListed {
	return state.LiveListed{RemotePath: path, Modified: modified, Size: size}
}

func discoverLive(t *testing.T, s *state.Store, full bool, now time.Time, files ...state.LiveListed) state.LiveDiscovery {
	t.Helper()
	result, err := s.DiscoverLive(ctx, "c1", "n1", liveService, files, full, now, nil)
	if err != nil {
		t.Fatalf("DiscoverLive: %v", err)
	}
	return result
}

func liveEntry(t *testing.T, s *state.Store, path string) state.LiveEntry {
	t.Helper()
	entry, found, err := s.LiveEntryFor(ctx, "c1", "n1", path)
	if err != nil || !found {
		t.Fatalf("LiveEntryFor(%s) = found %v, %v", path, found, err)
	}
	return entry
}

func commitLive(t *testing.T, s *state.Store, c state.LiveCommit) {
	t.Helper()
	if err := s.CommitLive(ctx, c); err != nil {
		t.Fatalf("CommitLive: %v", err)
	}
}

func dueIDs(t *testing.T, s *state.Store) []int64 {
	t.Helper()
	due, err := s.DueLive(ctx, "c1", "n1")
	if err != nil {
		t.Fatalf("DueLive: %v", err)
	}
	var ids []int64
	for _, entry := range due {
		ids = append(ids, entry.ID)
	}
	return ids
}

// firstSight takes an entry through its first fetch: a generation at rel with 6 bytes appended.
func firstSight(t *testing.T, s *state.Store, path, modified string, size int64, rel string, at time.Time) state.LiveEntry {
	t.Helper()
	discoverLive(t, s, false, at, listed(path, modified, size))
	entry := liveEntry(t, s, path)
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: at, Version: &state.LiveVersion{Modified: modified, Size: size, ContentSize: size},
		Offset: 6, PrefixSHA256: hashOfTaken, Fetched: true, FetchBytes: size,
		NewGeneration: &state.LiveNewGeneration{RelPath: rel, StartOffset: 0}, Appended: 6,
	})
	return liveEntry(t, s, path)
}

func TestDiscoverLive_NewPath_BecomesAnEntryOfWhichNothingWasTaken(t *testing.T) {
	// First sight: offset 0, the hash of no bytes, no generation, never fetched (-1), not seen
	// in a full listing. Catches: a wrong initial hash (the first prefix check would mismatch), a
	// fetched size of 0 that looks like "fetched an empty file", and a seen-full time from a regular
	// listing.
	s, _ := newStore(t)
	discoverLive(t, s, false, l0, listed(callLogPath, "m1", 100))
	got := liveEntry(t, s, callLogPath)
	want := state.LiveEntry{
		ID: got.ID, Cluster: "c1", Node: "n1", Service: liveService, RemotePath: callLogPath,
		ListedModified: "m1", ListedSize: 100, FetchedModified: "", FetchedSize: -1,
		PrefixSHA256: emptyHash, FirstSeenAt: l0,
	}
	if !reflect.DeepEqual(got, want) || got.ID == 0 {
		t.Fatalf("entry = %+v\nwant   %+v", got, want)
	}
	if state.EmptySHA256 != emptyHash {
		t.Fatalf("EmptySHA256 = %s, want the SHA-256 of no bytes", state.EmptySHA256)
	}
}

func TestDiscoverLive_FullListing_SetsLastSeenFullAndARegularListingDoesNot(t *testing.T) {
	// Catches: last_seen_full_at set by a window listing (the 14-day purge would keep entries that no
	// full listing shows), and not set by a full listing.
	s, _ := newStore(t)
	discoverLive(t, s, false, l0, listed(callLogPath, "m1", 100))
	if got := liveEntry(t, s, callLogPath).LastSeenFullAt; !got.IsZero() {
		t.Fatalf("LastSeenFullAt after a regular listing = %v, want unset", got)
	}
	discoverLive(t, s, true, l0.Add(time.Minute), listed(callLogPath, "m1", 100))
	if got := liveEntry(t, s, callLogPath).LastSeenFullAt; !got.Equal(l0.Add(time.Minute)) {
		t.Fatalf("LastSeenFullAt after a full listing = %v, want %v", got, l0.Add(time.Minute))
	}
	discoverLive(t, s, false, l0.Add(2*time.Minute), listed(callLogPath, "m2", 120))
	if got := liveEntry(t, s, callLogPath).LastSeenFullAt; !got.Equal(l0.Add(time.Minute)) {
		t.Fatalf("a regular listing moved LastSeenFullAt to %v", got)
	}
}

func TestDiscoverLive_KnownPath_UpdatesOnlyTheListedVersionAndKeepsWhatWasTaken(t *testing.T) {
	// Catches: an upsert that resets offset, hash, generation or the first-seen time, and one that
	// does not store the new listed version.
	s, _ := newStore(t)
	taken := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	discoverLive(t, s, false, l0.Add(time.Hour), listed(callLogPath, "m2", 130))
	got := liveEntry(t, s, callLogPath)
	taken.ListedModified, taken.ListedSize = "m2", 130
	if !reflect.DeepEqual(got, taken) {
		t.Fatalf("entry = %+v\nwant   %+v", got, taken)
	}
	if got.Offset != 6 || got.PrefixSHA256 != hashOfTaken || got.Generation == nil || !got.FirstSeenAt.Equal(l0) {
		t.Fatalf("the taken state changed: %+v", got)
	}
}

func TestDiscoverLive_PathMissingFromFullListings_VanishesAtTheSecondOneOnly(t *testing.T) {
	// missing_full_listings reaches 2 at the second consecutive full listing. n - 1, n, n + 1:
	// the first listing without the path counts 1 and reports nothing, the second reports the path
	// once, the third does not report it again. Catches: "vanished" at 1, at 3, reported again at
	// every listing, and a counter that is not written.
	s, _ := newStore(t)
	withNode(t, s)
	discoverLive(t, s, true, l0, listed(callLogPath, "m1", 100))
	other := "/var/log/active/cm/trace/ccm/calllogs/calllogs_00000002.txt.gzo"
	steps := []struct {
		name    string
		missing int
		want    []string
	}{{"first", 1, nil}, {"second", 2, []string{callLogPath}}, {"third", 3, nil}}
	for index, step := range steps {
		got := discoverLive(t, s, true, l0.Add(time.Duration(index+1)*time.Minute), listed(other, "m", 1))
		if !reflect.DeepEqual(got.Vanished, step.want) {
			t.Fatalf("%s listing: Vanished = %v, want %v", step.name, got.Vanished, step.want)
		}
		if entry := liveEntry(t, s, callLogPath); entry.MissingFullListings != step.missing {
			t.Fatalf("%s listing: MissingFullListings = %d, want %d", step.name, entry.MissingFullListings, step.missing)
		}
	}
	if got := nodeReport(t, s, "c1", "n1", l0).Live.Vanished; got != 1 {
		t.Fatalf("live_vanished counter = %d, want 1", got)
	}
}

func TestDiscoverLive_RegularListing_NeverCountsAPathAsMissing(t *testing.T) {
	// A window listing shows only files in its window. Catches: a missing count from a partial
	// listing, which would flag every file outside the window as vanished.
	s, _ := newStore(t)
	discoverLive(t, s, true, l0, listed(callLogPath, "m1", 100))
	for minute := 1; minute <= 3; minute++ {
		discoverLive(t, s, false, l0.Add(time.Duration(minute)*time.Minute))
	}
	if got := liveEntry(t, s, callLogPath).MissingFullListings; got != 0 {
		t.Fatalf("MissingFullListings = %d, want 0", got)
	}
}

func TestDiscoverLive_PathListedAgain_ResetsTheMissingCount(t *testing.T) {
	// If the path appears again, the counter resets. Catches: a counter that stays at 1 and
	// makes the next gap count as vanished at once.
	s, _ := newStore(t)
	discoverLive(t, s, true, l0, listed(callLogPath, "m1", 100))
	discoverLive(t, s, true, l0.Add(time.Minute))
	if got := liveEntry(t, s, callLogPath).MissingFullListings; got != 1 {
		t.Fatalf("MissingFullListings = %d, want 1", got)
	}
	discoverLive(t, s, true, l0.Add(2*time.Minute), listed(callLogPath, "m1", 100))
	if got := liveEntry(t, s, callLogPath).MissingFullListings; got != 0 {
		t.Fatalf("MissingFullListings after the path came back = %d, want 0", got)
	}
}

func TestDiscoverLive_SealedEntryAndOtherServiceOrNode_AreNotCountedMissing(t *testing.T) {
	// Only unsealed entries of the listed service and node can vanish. Catches: a sealed call log
	// (whose active file is gone for good) reported as vanished, and a listing of one service that
	// counts the entries of another.
	s, _ := newStore(t)
	sealed := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	commitLive(t, s, state.LiveCommit{
		EntryID: sealed.ID, Now: l0, Offset: 6, PrefixSHA256: hashOfTaken, Seal: state.SealSuccessor,
		Version: &state.LiveVersion{Modified: "m1", Size: 100, ContentSize: 100},
	})
	tomcat := "/var/log/active/tomcat/logs/catalina.out"
	if _, err := s.DiscoverLive(ctx, "c1", "n1", "Cisco Tomcat", []state.LiveListed{listed(tomcat, "t", 5)}, true, l0, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DiscoverLive(ctx, "c1", "n2", liveService, []state.LiveListed{listed(callLogPath, "x", 1)}, true, l0, nil); err != nil {
		t.Fatal(err)
	}
	for minute := 1; minute <= 3; minute++ {
		discoverLive(t, s, true, l0.Add(time.Duration(minute)*time.Minute))
	}
	if got := liveEntry(t, s, callLogPath).MissingFullListings; got != 0 {
		t.Fatalf("sealed entry: MissingFullListings = %d, want 0", got)
	}
	if got := liveEntry(t, s, tomcat).MissingFullListings; got != 0 {
		t.Fatalf("entry of another service: MissingFullListings = %d, want 0", got)
	}
	other, found, err := s.LiveEntryFor(ctx, "c1", "n2", callLogPath)
	if err != nil || !found || other.MissingFullListings != 0 {
		t.Fatalf("entry of another node = %+v, %v, %v; want missing count 0", other, found, err)
	}
}

func TestDueLive_FollowsTheListedAndTheFetchedVersion(t *testing.T) {
	// Due means the listed version differs from the fetched one, or nothing was fetched.
	// Catches: a never-fetched entry that is not due, an entry that stays due after its version was
	// taken, a change of the size alone or of the date alone that is overlooked, and a sealed entry
	// that is hidden (a reused name after a seal must be found).
	s, _ := newStore(t)
	discoverLive(t, s, false, l0, listed(callLogPath, "m1", 100))
	entry := liveEntry(t, s, callLogPath)
	if got := dueIDs(t, s); !reflect.DeepEqual(got, []int64{entry.ID}) {
		t.Fatalf("never fetched: due = %v, want [%d]", got, entry.ID)
	}
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: l0, Version: &state.LiveVersion{Modified: "m1", Size: 100, ContentSize: 100},
		Offset: 0, PrefixSHA256: emptyHash,
	})
	if got := dueIDs(t, s); len(got) != 0 {
		t.Fatalf("version taken: due = %v, want none", got)
	}
	discoverLive(t, s, false, l0, listed(callLogPath, "m1", 101))
	if got := dueIDs(t, s); !reflect.DeepEqual(got, []int64{entry.ID}) {
		t.Fatalf("other size: due = %v", got)
	}
	discoverLive(t, s, false, l0, listed(callLogPath, "m2", 100))
	if got := dueIDs(t, s); !reflect.DeepEqual(got, []int64{entry.ID}) {
		t.Fatalf("other date: due = %v", got)
	}
}

func TestDueLive_EntryThatNoFullListingShows_IsNotDue(t *testing.T) {
	// "DueLive excludes missing entries": while missing_full_listings > 0 the path is not fetched,
	// because a fetch would only fail with ErrFileGone. Catches: a filter that is dropped.
	s, _ := newStore(t)
	discoverLive(t, s, true, l0, listed(callLogPath, "m1", 100))
	if got := dueIDs(t, s); len(got) != 1 {
		t.Fatalf("listed entry: due = %v, want one", got)
	}
	discoverLive(t, s, true, l0.Add(time.Minute))
	if got := dueIDs(t, s); len(got) != 0 {
		t.Fatalf("entry missing from a full listing: due = %v, want none", got)
	}
	discoverLive(t, s, true, l0.Add(2*time.Minute), listed(callLogPath, "m1", 100))
	if got := dueIDs(t, s); len(got) != 1 {
		t.Fatalf("entry back in the listing: due = %v, want one", got)
	}
}

func TestDueLive_OrderAndScope_AreByIDAndByNode(t *testing.T) {
	// Catches: an unordered result, and entries of another node or cluster.
	s, _ := newStore(t)
	paths := []string{"/a/calllogs_3.gzo", "/a/calllogs_1.gzo", "/a/calllogs_2.gzo"}
	for _, path := range paths {
		discoverLive(t, s, false, l0, listed(path, "m", 1))
	}
	if _, err := s.DiscoverLive(ctx, "c1", "n2", liveService, []state.LiveListed{listed("/a/other.gzo", "m", 1)}, false, l0, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DiscoverLive(ctx, "c2", "n1", liveService, []state.LiveListed{listed("/a/third.gzo", "m", 1)}, false, l0, nil); err != nil {
		t.Fatal(err)
	}
	due, err := s.DueLive(ctx, "c1", "n1")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, entry := range due {
		got = append(got, entry.RemotePath)
	}
	if !reflect.DeepEqual(got, paths) {
		t.Fatalf("due = %v, want %v (insertion order)", got, paths)
	}
}

func TestCommitLive_FirstSight_StoresOffsetHashGenerationVersionAndCounters(t *testing.T) {
	// Worked by hand: a fetch of 100 listed bytes took 6 bytes into a first generation. Counters:
	// live_fetch 1 file with 100 bytes, live_append 1 with 6 bytes, live_generation 1, no mismatch.
	// Catches: a commit that loses one of the parts, counters that count the listed size as the
	// appended bytes, and a generation that does not become the current one.
	s, _ := newStore(t)
	withNode(t, s)
	got := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	gen := got.Generation
	if gen == nil || gen.RelPath != genOne || gen.StartOffset != 0 || gen.Size != 6 ||
		!gen.CreatedAt.Equal(l0) || !gen.LastAppendAt.Equal(l0) || !gen.ClosedAt.IsZero() || !gen.RemovedAt.IsZero() ||
		gen.CloseReason != "" || gen.RemoveReason != "" {
		t.Fatalf("generation = %+v", gen)
	}
	if got.Offset != 6 || got.PrefixSHA256 != hashOfTaken || got.FetchedModified != "m1" || got.FetchedSize != 100 ||
		got.ContentSize != 100 || !got.SealedAt.IsZero() || got.LastError != "" || !got.TooLargeAt.IsZero() {
		t.Fatalf("entry = %+v", got)
	}
	live := nodeReport(t, s, "c1", "n1", l0).Live
	if live.Fetches != 1 || live.FetchedBytes != 100 || live.AppendedBytes != 6 || live.GenerationsStarted != 1 || live.Mismatches != 0 {
		t.Fatalf("live counters = %+v, want fetches 1/100 B, appended 6 B, 1 generation, 0 mismatches", live)
	}
	if ids := dueIDs(t, s); len(ids) != 0 {
		t.Fatalf("due = %v, want none after the version was taken", ids)
	}
}

func TestCommitLive_AppendToTheCurrentGeneration_AddsToItsSizeAndMovesTheAppendTime(t *testing.T) {
	// Catches: a size that is replaced instead of added, an append time that is not moved, and a
	// second generation row for a plain append.
	s, _ := newStore(t)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	later := l0.Add(time.Minute)
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: later, Version: &state.LiveVersion{Modified: "m2", Size: 130, ContentSize: 130},
		Offset: 21, PrefixSHA256: "hash21", Fetched: true, FetchBytes: 130, Appended: 15,
	})
	got := liveEntry(t, s, callLogPath)
	if got.Generation.ID != entry.Generation.ID || got.Generation.Size != 21 || !got.Generation.LastAppendAt.Equal(later) ||
		!got.Generation.CreatedAt.Equal(l0) || got.Offset != 21 || got.PrefixSHA256 != "hash21" {
		t.Fatalf("after the append: entry = %+v generation = %+v", got, got.Generation)
	}
}

func TestCommitLive_NothingAppended_KeepsTheGenerationAndItsAppendTime(t *testing.T) {
	// A fetch of an unchanged file appends nothing. Catches: a last_append_at that moves without
	// bytes (the generation would never expire while the file is fetched), and an append counter that
	// counts an empty append.
	s, _ := newStore(t)
	withNode(t, s)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: l0.Add(time.Hour), Version: &state.LiveVersion{Modified: "m2", Size: 100, ContentSize: 100},
		Offset: 6, PrefixSHA256: hashOfTaken, Fetched: true, FetchBytes: 100,
	})
	got := liveEntry(t, s, callLogPath).Generation
	if got.Size != 6 || !got.LastAppendAt.Equal(l0) {
		t.Fatalf("generation = %+v, want size 6 and the old append time", got)
	}
	if live := nodeReport(t, s, "c1", "n1", l0).Live; live.Fetches != 2 || live.AppendedBytes != 6 {
		t.Fatalf("counters = %+v, want 2 fetches and 6 appended bytes in total", live)
	}
}

func TestCommitLive_CloseAndNewGeneration_ClosesTheOldWithItsReasonAndStartsTheNew(t *testing.T) {
	// A rewrite closes the current generation and starts a new one that receives the
	// bytes, and counts the mismatch. Catches: the appended bytes landing in the closed generation,
	// a missing close reason or time, a new generation that is not current, and a mismatch that is
	// not counted.
	s, _ := newStore(t)
	withNode(t, s)
	first := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	later := l0.Add(time.Hour)
	commitLive(t, s, state.LiveCommit{
		EntryID: first.ID, Now: later, Version: &state.LiveVersion{Modified: "m2", Size: 90, ContentSize: 90},
		Offset: 9, PrefixSHA256: "hash9", Fetched: true, FetchBytes: 90, CloseCurrent: state.CloseRewritten,
		NewGeneration: &state.LiveNewGeneration{RelPath: genTwo, StartOffset: 0}, Appended: 9, Mismatch: true,
	})
	got := liveEntry(t, s, callLogPath)
	if got.Generation.RelPath != genTwo || got.Generation.Size != 9 || got.Generation.StartOffset != 0 ||
		!got.Generation.CreatedAt.Equal(later) || got.Generation.ID == first.Generation.ID {
		t.Fatalf("current generation = %+v", got.Generation)
	}
	infos, err := s.LiveGenerations(ctx)
	if err != nil || len(infos) != 2 {
		t.Fatalf("LiveGenerations = %+v, %v; want 2", infos, err)
	}
	old := infos[0]
	if old.RelPath != genOne || old.Size != 6 || old.CloseReason != state.CloseRewritten || !old.ClosedAt.Equal(later) || old.Current {
		t.Fatalf("old generation = %+v, want closed as rewritten at %v and not current", old, later)
	}
	if live := nodeReport(t, s, "c1", "n1", l0).Live; live.Mismatches != 1 || live.GenerationsStarted != 2 {
		t.Fatalf("counters = %+v, want 1 mismatch and 2 generations started", live)
	}
}

func TestCommitLive_CloseOfAGenerationThatIsClosedAlready_KeepsTheFirstClose(t *testing.T) {
	// A sealed generation closed as "sealed"; a later unseal with a rewrite names it again. Catches:
	// a close reason or time that is overwritten (the sweep would then judge expiry by the wrong
	// last change).
	s, _ := newStore(t)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	sealedAt := l0.Add(time.Hour)
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: sealedAt, Offset: 6, PrefixSHA256: hashOfTaken, Seal: state.SealSuccessor,
		Version: &state.LiveVersion{Modified: "m1", Size: 100, ContentSize: 100},
	})
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: l0.Add(2 * time.Hour), Offset: 3, PrefixSHA256: "hash3", CloseCurrent: state.CloseRewritten,
		NewGeneration: &state.LiveNewGeneration{RelPath: genTwo}, Appended: 3, Unseal: true,
	})
	infos, err := s.LiveGenerations(ctx)
	if err != nil || len(infos) != 2 {
		t.Fatalf("LiveGenerations = %+v, %v", infos, err)
	}
	if infos[0].CloseReason != state.CloseSealed || !infos[0].ClosedAt.Equal(sealedAt) {
		t.Fatalf("first generation = %+v, want closed as sealed at %v", infos[0], sealedAt)
	}
}

func closedCallLog() state.DiscoveredFile {
	return state.DiscoveredFile{
		Key:     state.FileKey{Cluster: "c1", Node: "n1", RemotePath: closedPath, RemoteModified: "cm1", RemoteSize: 40},
		Service: liveService, Name: "calllogs_00000001.txt.gz", Priority: 2,
	}
}

func filesRow(t *testing.T, path, remotePath string) (status string, rel sql.NullString, stored sql.NullInt64, count int) {
	t.Helper()
	db := rawDB(t, path)
	if err := db.QueryRow(`SELECT COUNT(*) FROM files WHERE remote_path = ?`, remotePath).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count == 0 {
		return
	}
	err := db.QueryRow(`SELECT status, rel_path, stored_size FROM files WHERE remote_path = ?`,
		remotePath).Scan(&status, &rel, &stored)
	if err != nil {
		t.Fatal(err)
	}
	return
}

func TestCommitLive_SealWithClosedFile_InsertsOnePendingRowThatIsCountedOnce(t *testing.T) {
	// The closed version becomes a pending files row with no rel_path and no size, so that
	// the bulk lane fetches it. discoverFile inserts it, and file_counts counts it once. Catches: a
	// row that is not inserted, one that is inserted as ingested, and one that is counted twice.
	s, path := newStore(t)
	withNode(t, s)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	sealedAt := l0.Add(time.Hour)
	var closedNew bool
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: sealedAt, Version: &state.LiveVersion{Modified: "m1", Size: 100, ContentSize: 100},
		Offset: 11, PrefixSHA256: "hash11", Fetched: true, FetchBytes: 40, Appended: 6, Seal: state.SealSuccessor,
		Closed: ptr(closedCallLog()), ClosedNew: &closedNew,
	})
	status, rel, stored, count := filesRow(t, path, closedPath)
	if count != 1 || status != "pending" || rel.Valid || stored.Valid {
		t.Fatalf("row: count %d status %q rel %v stored %v, want one pending row without path and size", count, status, rel, stored)
	}
	if !closedNew {
		t.Fatal("ClosedNew = false for a version that had no row, want true")
	}
	// The seal facts: sealed at the commit time with the successor reason, offset 11,
	// and the generation closed as sealed with the 6 + 6 = 12 bytes that were appended.
	got := liveEntry(t, s, callLogPath)
	if !got.SealedAt.Equal(sealedAt) || got.SealReason != state.SealSuccessor || got.Offset != 11 {
		t.Fatalf("entry: sealed at %v reason %q offset %d, want %v, %q, 11", got.SealedAt, got.SealReason, got.Offset, sealedAt, state.SealSuccessor)
	}
	if g := got.Generation; g == nil || g.Size != 12 || g.CloseReason != state.CloseSealed || !g.ClosedAt.Equal(sealedAt) {
		t.Fatalf("generation = %+v, want size 12 closed as %q at %v", g, state.CloseSealed, sealedAt)
	}
	if node := nodeReport(t, s, "c1", "n1", l0); node.Ingested != (state.Counter{}) {
		t.Fatalf("ingested counter = %+v, want none", node.Ingested)
	}
	if report := cluster(t, s, "c1"); report.Pending != 1 || report.Ingested != 0 {
		t.Fatalf("cluster = %+v, want pending 1 and ingested 0", report)
	}
}

func ptr[T any](value T) *T { return &value }

func TestCommitLive_Seal_TakesTheFetchedVersionAsTheListedOne(t *testing.T) {
	// After a seal the entry is due again only when a later listing shows the active path
	// with another version. Catches: a sealed entry that stays due and is fetched at every listing,
	// and one that is not due when the name is reused.
	s, _ := newStore(t)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	discoverLive(t, s, false, l0, listed(callLogPath, "m1", 100))
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: l0, Offset: 6, PrefixSHA256: hashOfTaken, Seal: state.SealSuccessor,
		Version: &state.LiveVersion{Modified: "m1", Size: 100, ContentSize: 100},
	})
	if got := dueIDs(t, s); len(got) != 0 {
		t.Fatalf("sealed: due = %v, want none", got)
	}
	discoverLive(t, s, false, l0.Add(time.Minute), listed(callLogPath, "m9", 55))
	if got := dueIDs(t, s); !reflect.DeepEqual(got, []int64{entry.ID}) {
		t.Fatalf("reused name: due = %v, want the sealed entry", got)
	}
}

func TestCommitLive_SealAsMismatch_ClosesTheGenerationWithThatReasonAndInsertsNoRow(t *testing.T) {
	// A closed file that does not continue the live copy seals the entry as
	// successor_mismatch, counts a mismatch, and leaves the row to Discover. Catches: a "sealed"
	// close reason for a mismatch, a row inserted by the commit (the file would not be stored in
	// logs/), and an uncounted mismatch.
	s, path := newStore(t)
	withNode(t, s)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: l0.Add(time.Hour), Offset: 6, PrefixSHA256: hashOfTaken,
		Seal: state.SealSuccessorMismatch, Mismatch: true,
	})
	got := liveEntry(t, s, callLogPath)
	if got.SealReason != state.SealSuccessorMismatch || got.SealedAt.IsZero() || got.Generation.CloseReason != state.SealSuccessorMismatch {
		t.Fatalf("entry = %+v generation = %+v", got, got.Generation)
	}
	if _, _, _, count := filesRow(t, path, closedPath); count != 0 {
		t.Fatalf("%d rows for the closed file, want none", count)
	}
	if live := nodeReport(t, s, "c1", "n1", l0).Live; live.Mismatches != 1 {
		t.Fatalf("mismatches = %d, want 1", live.Mismatches)
	}
}

func TestCommitLive_ClosedFileThatDiscoverRejects_RollsBackTheWholeCommit(t *testing.T) {
	// "On error nothing is changed". The closed file has a rename prefix that does not
	// fit its path, so discoverFile fails after the seal was written. Catches: an offset, a generation, a seal or a counter that stays after
	// the failed commit.
	s, path := newStore(t)
	withNode(t, s)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	before := liveEntry(t, s, callLogPath)
	err := s.CommitLive(ctx, state.LiveCommit{
		EntryID: entry.ID, Now: l0.Add(time.Hour), Offset: 11, PrefixSHA256: "hash11", Fetched: true, FetchBytes: 40, Appended: 5,
		CloseCurrent: state.CloseRewritten, NewGeneration: &state.LiveNewGeneration{RelPath: genTwo},
		Seal: state.SealSuccessor, Closed: ptr(withBadRenamePrefix(closedCallLog())),
	})
	if err == nil {
		t.Fatal("CommitLive succeeded although discoverFile rejects the closed file")
	}
	if after := liveEntry(t, s, callLogPath); !reflect.DeepEqual(after, before) {
		t.Fatalf("entry changed by a failed commit:\n got %+v\nwant %+v", after, before)
	}
	if infos, _ := s.LiveGenerations(ctx); len(infos) != 1 {
		t.Fatalf("%d generations, want 1", len(infos))
	}
	if live := nodeReport(t, s, "c1", "n1", l0).Live; live.Fetches != 1 || live.AppendedBytes != 6 {
		t.Fatalf("counters = %+v, want the counters of the first commit only", live)
	}
	if status, _, _, count := filesRow(t, path, closedPath); count != 0 {
		t.Fatalf("closed row: count %d status %q, want no row", count, status)
	}
}

func withBadRenamePrefix(file state.DiscoveredFile) state.DiscoveredFile {
	file.RenamePrefix = "/not/the/path."
	return file
}

func TestCommitLive_UnknownEntry_ReturnsErrNotFoundAndChangesNothing(t *testing.T) {
	// Catches: a commit for an unknown id that succeeds or moves a counter.
	s, _ := newStore(t)
	withNode(t, s)
	err := s.CommitLive(ctx, state.LiveCommit{EntryID: 4711, Now: l0, Offset: 0, PrefixSHA256: emptyHash, Fetched: true, FetchBytes: 5})
	if !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
	if live := nodeReport(t, s, "c1", "n1", l0).Live; live.Fetches != 0 {
		t.Fatalf("a counter moved for an unknown entry: %+v", live)
	}
}

func TestCommitLive_Unseal_MakesTheEntryOpenAgain(t *testing.T) {
	// Decision 3: a reused name after a seal is mirrored again. Catches: an unseal that clears the
	// time but not the reason, or neither.
	s, _ := newStore(t)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: l0, Offset: 6, PrefixSHA256: hashOfTaken, Seal: state.SealSuccessor,
		Version: &state.LiveVersion{Modified: "m1", Size: 100, ContentSize: 100},
	})
	if got := liveEntry(t, s, callLogPath); got.SealedAt.IsZero() || got.SealReason != state.SealSuccessor {
		t.Fatalf("not sealed: %+v", got)
	}
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: l0.Add(time.Hour), Offset: 3, PrefixSHA256: "hash3", Unseal: true,
		CloseCurrent: state.CloseRewritten, NewGeneration: &state.LiveNewGeneration{RelPath: genTwo}, Appended: 3,
	})
	got := liveEntry(t, s, callLogPath)
	if !got.SealedAt.IsZero() || got.SealReason != "" || got.Generation.RelPath != genTwo || got.Offset != 3 {
		t.Fatalf("entry = %+v, want it open on the second generation", got)
	}
}

func TestCommitLive_TooLargeAndError_AreSetAndClearedByTheNextCommit(t *testing.T) {
	// Catches: too_large_at and last_error that stay after a good refresh (cleared when the
	// entry is rewritten), and a commit that does not store them.
	s, _ := newStore(t)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: l0.Add(time.Hour), Offset: 6, PrefixSHA256: hashOfTaken, TooLarge: true,
		Error: errors.New("file content too large"),
	})
	got := liveEntry(t, s, callLogPath)
	if !got.TooLargeAt.Equal(l0.Add(time.Hour)) || got.LastError != "file content too large" || !got.LastErrorAt.Equal(l0.Add(time.Hour)) {
		t.Fatalf("entry = %+v", got)
	}
	commitLive(t, s, state.LiveCommit{EntryID: entry.ID, Now: l0.Add(2 * time.Hour), Offset: 6, PrefixSHA256: hashOfTaken})
	got = liveEntry(t, s, callLogPath)
	if !got.TooLargeAt.IsZero() || got.LastError != "" || !got.LastErrorAt.IsZero() {
		t.Fatalf("entry after a good commit = %+v, want the flags cleared", got)
	}
}

func TestCommitLive_WithoutVersion_LeavesTheFetchedVersionAlone(t *testing.T) {
	// "Version nil leaves the fetched version untouched": a mismatch seal must not claim that a
	// version was fetched. Catches: COALESCE that is dropped.
	s, _ := newStore(t)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	commitLive(t, s, state.LiveCommit{EntryID: entry.ID, Now: l0, Offset: 6, PrefixSHA256: hashOfTaken})
	got := liveEntry(t, s, callLogPath)
	if got.FetchedModified != "m1" || got.FetchedSize != 100 || got.ContentSize != 100 {
		t.Fatalf("fetched version = %q/%d/%d, want m1/100/100", got.FetchedModified, got.FetchedSize, got.ContentSize)
	}
}

func TestRecordLiveError_KeepsTheVersionDueAndCutsAtFiveHundredBytes(t *testing.T) {
	// The error is recorded without changing the fetched version, so the next listing tries
	// again. 500 bytes are kept, at a rune boundary: 499 ASCII bytes plus a 2-byte rune is cut to 499.
	// Catches: a version that counts as taken, an error text that is not cut, and half a rune.
	s, _ := newStore(t)
	discoverLive(t, s, false, l0, listed(callLogPath, "m1", 100))
	entry := liveEntry(t, s, callLogPath)
	cause := errors.New(strings.Repeat("x", 499) + "é" + "tail")
	if err := s.RecordLiveError(ctx, entry.ID, cause, l0.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	got := liveEntry(t, s, callLogPath)
	if got.LastError != strings.Repeat("x", 499) || !got.LastErrorAt.Equal(l0.Add(time.Minute)) {
		t.Fatalf("LastError has %d bytes, at %v", len(got.LastError), got.LastErrorAt)
	}
	if got.FetchedSize != -1 || len(dueIDs(t, s)) != 1 {
		t.Fatalf("the version counts as taken after an error: %+v", got)
	}
	long := errors.New(strings.Repeat("y", 800))
	if err := s.RecordLiveError(ctx, entry.ID, long, l0); err != nil {
		t.Fatal(err)
	}
	if got := liveEntry(t, s, callLogPath); len(got.LastError) != 500 {
		t.Fatalf("LastError has %d bytes, want 500", len(got.LastError))
	}
}

func TestSettleLive_SealedEntry_TakesTheFetchedVersionAsTheListedOne(t *testing.T) {
	// A reused active path that vanished again: the entry must not be due or fetched at every
	// listing (settleGone). Catches: an entry that stays due, and one that is settled although it is
	// not sealed (its listed version would be lost).
	s, _ := newStore(t)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: l0, Offset: 6, PrefixSHA256: hashOfTaken, Seal: state.SealSuccessor,
		Version: &state.LiveVersion{Modified: "m1", Size: 100, ContentSize: 100},
	})
	discoverLive(t, s, false, l0, listed(callLogPath, "m9", 55))
	if err := s.SettleLive(ctx, entry.ID); err != nil {
		t.Fatal(err)
	}
	got := liveEntry(t, s, callLogPath)
	if got.ListedModified != "m1" || got.ListedSize != 100 || len(dueIDs(t, s)) != 0 {
		t.Fatalf("entry = %+v, due %v; want the listed version back to m1/100 and not due", got, dueIDs(t, s))
	}
}

func TestSettleLive_EntryThatIsNotSealed_ChangesNothing(t *testing.T) {
	// Catches: a settle of an open entry that loses its listed version (the new version would never be fetched).
	s, _ := newStore(t)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	discoverLive(t, s, false, l0, listed(callLogPath, "m9", 55))
	if err := s.SettleLive(ctx, entry.ID); err != nil {
		t.Fatal(err)
	}
	if got := liveEntry(t, s, callLogPath); got.ListedModified != "m9" || got.ListedSize != 55 || len(dueIDs(t, s)) != 1 {
		t.Fatalf("entry = %+v, want the listed version m9/55 and still due", got)
	}
}

func TestLiveGenerations_ListsOnlyGenerationsOnDiskWithTheirEntryAndFlags(t *testing.T) {
	// Catches: removed generations in the list (the sweep would remove them again), a wrong current
	// flag, a wrong sealed flag, and a wrong order.
	s, _ := newStore(t)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: l0.Add(time.Hour), Offset: 3, PrefixSHA256: "h3", CloseCurrent: state.CloseRewritten,
		NewGeneration: &state.LiveNewGeneration{RelPath: genTwo}, Appended: 3,
	})
	infos, err := s.LiveGenerations(ctx)
	if err != nil || len(infos) != 2 {
		t.Fatalf("LiveGenerations = %+v, %v", infos, err)
	}
	if infos[0].RelPath != genOne || infos[0].Current || infos[0].Sealed || infos[0].Cluster != "c1" || infos[0].Node != "n1" ||
		infos[0].RemotePath != callLogPath || infos[0].LiveID != entry.ID {
		t.Fatalf("first = %+v", infos[0])
	}
	if infos[1].RelPath != genTwo || !infos[1].Current || infos[1].Size != 3 {
		t.Fatalf("second = %+v", infos[1])
	}
	if err := s.MarkLiveRemoved(ctx, infos[0].ID, "superseded", l0.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	infos, err = s.LiveGenerations(ctx)
	if err != nil || len(infos) != 1 || infos[0].RelPath != genTwo {
		t.Fatalf("after a removal: %+v, %v; want only the second generation", infos, err)
	}
}

func TestMarkLiveRemoved_RecordsTimeAndReasonAndCountsOnce(t *testing.T) {
	// Catches: a removal that is counted twice (the sweep retries), a wrong reason, and an unknown
	// id that is accepted.
	s, _ := newStore(t)
	withNode(t, s)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	at := l0.Add(25 * time.Hour)
	for range 2 {
		if err := s.MarkLiveRemoved(ctx, entry.Generation.ID, "idle", at); err != nil {
			t.Fatalf("MarkLiveRemoved: %v", err)
		}
	}
	got := liveEntry(t, s, callLogPath).Generation
	if !got.RemovedAt.Equal(at) || got.RemoveReason != "idle" {
		t.Fatalf("generation = %+v", got)
	}
	if live := nodeReport(t, s, "c1", "n1", at).Live; live.Removed != 1 {
		t.Fatalf("live_removed = %d, want 1", live.Removed)
	}
	if err := s.MarkLiveRemoved(ctx, 9999, "idle", at); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("unknown id: err = %v, want ErrNotFound", err)
	}
}

func TestRecordLiveCounter_AddsToTheNamedCounterOfTheNode(t *testing.T) {
	// Catches: a counter that is not added, or added to the wrong node or name.
	s, _ := newStore(t)
	withNode(t, s)
	for range 2 {
		if err := s.RecordLiveCounter(ctx, "c1", "n1", state.CounterLiveOrphan, 1, 0); err != nil {
			t.Fatal(err)
		}
	}
	if got := nodeReport(t, s, "c1", "n1", l0).Live.Orphans; got != 2 {
		t.Fatalf("orphans = %d, want 2", got)
	}
}

// removedGeneration returns an entry whose only generation was removed at removedAt.
func removedGeneration(t *testing.T, s *state.Store, path string, seen, removedAt time.Time) state.LiveEntry {
	t.Helper()
	entry := firstSight(t, s, path, "m1", 100, strings.Replace(genOne, "calllogs_00000001", filepath.Base(path), 1), seen)
	if err := s.MarkLiveRemoved(ctx, entry.Generation.ID, "idle", removedAt); err != nil {
		t.Fatal(err)
	}
	return liveEntry(t, s, path)
}

func TestPurgeLive_PurgeGuard_NeverDeletesTheGenerationAnEntryStillNames(t *testing.T) {
	// Decision 4: a removed generation that live_files.current_generation names stays, however old,
	// because the refresh would otherwise take the entry for one without a generation (and Decide
	// would start a generation under another reason). The entry is kept alive by full listings. A
	// removed generation that nothing names IS purged. Catches: the dropped guard.
	s, path := newStore(t)
	entry := firstSight(t, s, callLogPath, "m1", 100, genOne, l0)
	commitLive(t, s, state.LiveCommit{
		EntryID: entry.ID, Now: l0.Add(time.Hour), Offset: 3, PrefixSHA256: "h3", CloseCurrent: state.CloseRewritten,
		NewGeneration: &state.LiveNewGeneration{RelPath: genTwo}, Appended: 3,
	})
	infos, _ := s.LiveGenerations(ctx)
	for _, info := range infos {
		if err := s.MarkLiveRemoved(ctx, info.ID, "idle", l0.Add(2*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	now := l0.Add(60 * 24 * time.Hour)
	discoverLive(t, s, true, now, listed(callLogPath, "m1", 100))
	purged, err := s.PurgeLive(ctx, now.Add(-14*24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if purged != 1 {
		t.Fatalf("purged = %d, want 1 (the generation that nothing names)", purged)
	}
	got := liveEntry(t, s, callLogPath)
	if got.Generation == nil || got.Generation.RelPath != genTwo || got.Generation.RemovedAt.IsZero() {
		t.Fatalf("generation of the entry = %+v, want the removed second generation to stay", got.Generation)
	}
	var rows int
	if err := rawDB(t, path).QueryRow(`SELECT COUNT(*) FROM live_generations`).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("%d generation rows, %v; want 1", rows, err)
	}
}

func TestPurgeLive_CutoffIsExclusiveForRemovedGenerations(t *testing.T) {
	// n - 1, n, n + 1 milliseconds around the cutoff. Catches: an inclusive cutoff. Each generation
	// is superseded (not current), so the guard does not apply.
	s, _ := newStore(t)
	cutoff := l0.Add(48 * time.Hour)
	for index, removed := range []time.Time{cutoff.Add(-time.Millisecond), cutoff, cutoff.Add(time.Millisecond)} {
		path := callLogPath + string(rune('a'+index))
		entry := firstSight(t, s, path, "m1", 100, strings.Replace(genOne, "calllogs_00000001", "x"+string(rune('a'+index)), 1), l0)
		commitLive(t, s, state.LiveCommit{
			EntryID: entry.ID, Now: l0.Add(time.Hour), Offset: 3, PrefixSHA256: "h3", CloseCurrent: state.CloseRewritten,
			NewGeneration: &state.LiveNewGeneration{RelPath: strings.Replace(genTwo, "calllogs_00000001", "x"+string(rune('a'+index)), 1)}, Appended: 3,
		})
		discoverLive(t, s, true, cutoff.Add(time.Hour), listed(path, "m1", 100))
		if err := s.MarkLiveRemoved(ctx, entry.Generation.ID, "superseded", removed); err != nil {
			t.Fatal(err)
		}
	}
	purged, err := s.PurgeLive(ctx, cutoff)
	if err != nil || purged != 1 {
		t.Fatalf("PurgeLive = %d, %v; want 1 (only the generation removed before the cutoff)", purged, err)
	}
}

func TestPurgeLive_Entry_GoesWhenNoFullListingShowedItSinceTheCutoffAndNoGenerationIsOnDisk(t *testing.T) {
	// A live_files row is purged when no full listing showed its path for 14 days and none
	// of its generations is still on disk, with its generations. Four entries, all first seen long
	// ago: A has a generation on disk (kept), B is seen in a recent full listing (kept), C has
	// neither (purged with its removed generation), D was never seen in a full listing and is old
	// (purged). Catches: an entry that is purged under a file on disk, one that is purged although it
	// is listed, and generations that are left behind.
	s, path := newStore(t)
	cutoff := l0.Add(30 * 24 * time.Hour)
	onDisk := firstSight(t, s, "/a/A.gzo", "m", 100, "live/c1/n1/CiscoCallManager/A~g20261120T100000Z", l0)
	_ = onDisk
	removedGeneration(t, s, "/a/B.gzo", l0, l0.Add(time.Hour))
	discoverLive(t, s, true, cutoff.Add(time.Hour), listed("/a/B.gzo", "m", 100))
	removedGeneration(t, s, "/a/C.gzo", l0, l0.Add(time.Hour))
	discoverLive(t, s, false, l0, listed("/a/D.gzo", "m", 1))
	purged, err := s.PurgeLive(ctx, cutoff)
	if err != nil {
		t.Fatal(err)
	}
	// C's generation and C itself, D itself: 3 rows.
	if purged != 3 {
		t.Fatalf("purged = %d, want 3", purged)
	}
	for path, wantFound := range map[string]bool{"/a/A.gzo": true, "/a/B.gzo": true, "/a/C.gzo": false, "/a/D.gzo": false} {
		if _, found, err := s.LiveEntryFor(ctx, "c1", "n1", path); err != nil || found != wantFound {
			t.Errorf("entry %s: found %v, %v; want found %v", path, found, err, wantFound)
		}
	}
	var rows int
	if err := rawDB(t, path).QueryRow(`SELECT COUNT(*) FROM live_generations`).Scan(&rows); err != nil || rows != 2 {
		t.Fatalf("%d generation rows, %v; want 2 (A's and B's)", rows, err)
	}
}

func TestRouteSuccessor_Routes_KnownAbsorbOrClosed(t *testing.T) {
	// A row of the exact version is known and beats an open entry. An unsealed entry of the
	// active path absorbs. Everything else is closed. Catches: an absorb for a sealed entry (the
	// closed file would be read twice, then be dropped), an absorb for an entry of another node, a
	// path match that ignores the node, and "known" that is not preferred.
	s, _ := newStore(t)
	key := state.FileKey{Cluster: "c1", Node: "n1", RemotePath: closedPath, RemoteModified: "cm1", RemoteSize: 40}
	route := func(key state.FileKey, active string) state.Route {
		t.Helper()
		got, err := s.RouteSuccessor(ctx, key, active, false, l0)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := route(key, callLogPath); got != state.RouteClosed {
		t.Fatalf("no entry: route = %q, want closed", got)
	}
	discoverLive(t, s, false, l0, listed(callLogPath, "m1", 100))
	if got := route(key, callLogPath); got != state.RouteAbsorb {
		t.Fatalf("open entry: route = %q, want absorb", got)
	}
	if got := route(key, callLogPath+"x"); got != state.RouteClosed {
		t.Fatalf("other active path: route = %q, want closed", got)
	}
	otherNode := key
	otherNode.Node = "n2"
	if got := route(otherNode, callLogPath); got != state.RouteClosed {
		t.Fatalf("entry of another node: route = %q, want closed", got)
	}
	mustDiscover(t, s, key, false, l0)
	if got := route(key, callLogPath); got != state.RouteKnown {
		t.Fatalf("row of the version exists: route = %q, want known", got)
	}
	entry := liveEntry(t, s, callLogPath)
	commitLive(t, s, state.LiveCommit{EntryID: entry.ID, Now: l0, Offset: 0, PrefixSHA256: emptyHash, Seal: state.SealSuccessorMismatch})
	other := key
	other.RemoteModified = "cm2"
	if got := route(other, callLogPath); got != state.RouteClosed {
		t.Fatalf("sealed entry: route = %q, want closed", got)
	}
}

func TestRouteSuccessor_KnownRowInAFullListing_IsSeenButNotInARegularListing(t *testing.T) {
	// In a full listing a known row counts as seen exactly as Discover does. Catches: a known
	// row whose last_seen_full_at is not set (the purge would delete it while CUCM lists the file),
	// and one that is set by a regular listing.
	s, path := newStore(t)
	key := state.FileKey{Cluster: "c1", Node: "n1", RemotePath: closedPath, RemoteModified: "cm1", RemoteSize: 40}
	mustDiscover(t, s, key, false, l0)
	seenAt := func() sql.NullInt64 {
		var seen sql.NullInt64
		if err := rawDB(t, path).QueryRow(`SELECT last_seen_full_at FROM files WHERE remote_path = ?`, closedPath).Scan(&seen); err != nil {
			t.Fatal(err)
		}
		return seen
	}
	if _, err := s.RouteSuccessor(ctx, key, callLogPath, false, l0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if got := seenAt(); got.Valid {
		t.Fatalf("a regular listing set last_seen_full_at to %v", got)
	}
	if _, err := s.RouteSuccessor(ctx, key, callLogPath, true, l0.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if got := seenAt(); !got.Valid || got.Int64 != l0.Add(2*time.Hour).UnixMilli() {
		t.Fatalf("last_seen_full_at = %v, want %d", got, l0.Add(2*time.Hour).UnixMilli())
	}
}
