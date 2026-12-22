package state_test

import (
	"errors"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	vosPrefix   = "/var/log/active/audit/vos/vos-audit.log."
	vosModified = "d1"
	vosSize     = 100
)

var errDownload = errors.New("download failed")

func vosKey(number string) state.FileKey {
	return keyOf(vosPrefix+number, vosModified, vosSize)
}

// renamedFile is a numbered rotated file as Plan reports it.
func renamedFile(key state.FileKey) state.DiscoveredFile {
	return state.DiscoveredFile{Key: key, Service: "Cisco Audit Logs", Name: "n", Priority: 2, RenamePrefix: vosPrefix}
}

func discoverRenamed(t *testing.T, s *state.Store, key state.FileKey, full bool, now time.Time) state.DiscoverResult {
	t.Helper()
	result, err := s.Discover(ctx, []state.DiscoveredFile{renamedFile(key)}, full, now)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	return result
}

// rowsOf counts the rows of a remote path, whatever the version.
func rowsOf(t *testing.T, dbPath, remotePath string) int {
	t.Helper()
	var count int
	if err := rawDB(t, dbPath).QueryRow(`SELECT COUNT(*) FROM files WHERE remote_path = ?`, remotePath).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func totalRows(t *testing.T, dbPath string) int {
	t.Helper()
	var count int
	if err := rawDB(t, dbPath).QueryRow(`SELECT COUNT(*) FROM files`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

// onlyStoredID returns the ID of the one row that is stored or evicting.
func onlyStoredID(t *testing.T, s *state.Store) int64 {
	t.Helper()
	page, err := s.StoredPage(ctx, 0, 10)
	if err != nil || len(page) != 1 {
		t.Fatalf("StoredPage = %+v, %v", page, err)
	}
	return page[0].ID
}

// familyRowIn puts the row of vos-audit.log.1 into the given status.
func familyRowIn(t *testing.T, s *state.Store, status string) {
	t.Helper()
	key := vosKey("1")
	switch status {
	case "pending":
		mustDiscover(t, s, key, false, t0)
	case "failed":
		mustDiscover(t, s, key, false, t0)
		if _, err := s.MarkFailed(ctx, key, errDownload, t0); err != nil {
			t.Fatal(err)
		}
	case "lost":
		mustDiscover(t, s, key, false, t0)
		if err := s.MarkLost(ctx, key, "gone", t0); err != nil {
			t.Fatal(err)
		}
	case "stored":
		mustStore(t, s, key, 90, t0)
	case "ingested":
		mustStore(t, s, key, 90, t0)
		if err := s.MarkIngested(ctx, onlyStoredID(t, s), t0); err != nil {
			t.Fatal(err)
		}
	case "evicting":
		mustStore(t, s, key, 90, t0)
		if err := s.MarkEvicting(ctx, onlyStoredID(t, s), state.EvictMaxAge); err != nil {
			t.Fatal(err)
		}
	case "evicted":
		mustStore(t, s, key, 90, t0)
		id := onlyStoredID(t, s)
		if err := s.MarkEvicting(ctx, id, state.EvictMaxAge); err != nil {
			t.Fatal(err)
		}
		if err := s.MarkEvicted(ctx, id, t0); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unknown status %s", status)
	}
}

// ingestedRow stores a version and marks it ingested at t0. It must run while no other row is stored.
func ingestedRow(t *testing.T, s *state.Store, key state.FileKey) {
	t.Helper()
	mustStore(t, s, key, 90, t0)
	if err := s.MarkIngested(ctx, onlyStoredID(t, s), t0); err != nil {
		t.Fatal(err)
	}
}

func TestDiscover_RenamedFile_IsSkippedWhenTheFamilyRowHoldsObtainedContent(t *testing.T) {
	// Catches: a renamed vos-audit.log.N that is recorded and fetched again, and a family
	// check that ignores one of the four statuses that mean "content obtained".
	for _, status := range []string{"stored", "ingested", "evicting", "evicted"} {
		t.Run(status, func(t *testing.T) {
			s, path := newStore(t)
			familyRowIn(t, s, status)
			got := discoverRenamed(t, s, vosKey("2"), false, t0.Add(time.Hour))
			if want := (state.DiscoverResult{Renamed: 1}); got != want {
				t.Fatalf("result = %+v, want %+v", got, want)
			}
			if n := rowsOf(t, path, vosPrefix+"2"); n != 0 {
				t.Fatalf("the renamed file has %d rows, want 0", n)
			}
			if len(tasks(t, s, t0.Add(time.Hour))) != 0 {
				t.Fatal("the renamed file is due for a download")
			}
		})
	}
}

func TestDiscover_RenamedFile_IsRecordedWhenTheFamilyRowIsStillOpenOrLost(t *testing.T) {
	// Catches: an open or lost row that counts as known content, so that the content is
	// never fetched after an outage or a lost download.
	for _, status := range []string{"pending", "failed", "lost"} {
		t.Run(status, func(t *testing.T) {
			s, path := newStore(t)
			familyRowIn(t, s, status)
			got := discoverRenamed(t, s, vosKey("2"), false, t0.Add(time.Hour))
			if want := (state.DiscoverResult{New: 1}); got != want {
				t.Fatalf("result = %+v, want %+v", got, want)
			}
			if n := rowsOf(t, path, vosPrefix+"2"); n != 1 {
				t.Fatalf("the file has %d rows, want 1", n)
			}
		})
	}
}

func TestDiscover_FirstStartWithSeveralNumberedFiles_RecordsEachOnce(t *testing.T) {
	// Catches: a family check that lets one new file of a batch hide its siblings: none of
	// them holds obtained content yet, so all three are recorded.
	s, path := newStore(t)
	batch := []state.DiscoveredFile{renamedFile(vosKey("1")), renamedFile(vosKey("2")), renamedFile(vosKey("3"))}
	got, err := s.Discover(ctx, batch, true, t0)
	if err != nil {
		t.Fatal(err)
	}
	if want := (state.DiscoverResult{New: 3}); got != want {
		t.Fatalf("result = %+v, want %+v", got, want)
	}
	if n := totalRows(t, path); n != 3 {
		t.Fatalf("%d rows, want 3", n)
	}
}

func TestDiscover_RenamedFile_IsRecordedWhenSizeOrDateDiffer(t *testing.T) {
	// Catches: a family match on the path alone: another size or modifiedDate is other content.
	cases := []struct {
		name string
		key  state.FileKey
	}{
		{"other-size", keyOf(vosPrefix+"2", vosModified, vosSize+1)},
		{"other-date", keyOf(vosPrefix+"2", "d2", vosSize)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, _ := newStore(t)
			familyRowIn(t, s, "stored")
			got := discoverRenamed(t, s, c.key, false, t0.Add(time.Hour))
			if want := (state.DiscoverResult{New: 1}); got != want {
				t.Fatalf("result = %+v, want %+v", got, want)
			}
		})
	}
}

func TestDiscover_RenamedFile_IgnoresRowsOutsideTheFamily(t *testing.T) {
	// Catches: a path range that is too wide: a stored row of the same content under another
	// folder, another base, a longer base, a sub path, another node or another cluster is no
	// family, so the listed file is recorded.
	cases := []struct {
		name string
		row  state.FileKey
	}{
		{"other-folder", keyOf("/var/log/active/audit/other/vos-audit.log.1", vosModified, vosSize)},
		{"other-base", keyOf("/var/log/active/audit/vos/other.log.1", vosModified, vosSize)},
		{"base-with-suffix-before-number", keyOf(vosPrefix+"bak.2", vosModified, vosSize)},
		{"digit-without-dot", keyOf("/var/log/active/audit/vos/vos-audit.log2", vosModified, vosSize)},
		{"digits-then-sub-path", keyOf(vosPrefix+"1/x", vosModified, vosSize)},
		{"letters-after-digits", keyOf(vosPrefix+"1a", vosModified, vosSize)},
		{"the-active-file-itself", keyOf("/var/log/active/audit/vos/vos-audit.log", vosModified, vosSize)},
		{"other-node", state.FileKey{Cluster: "c1", Node: "n2", RemotePath: vosPrefix + "1", RemoteModified: vosModified, RemoteSize: vosSize}},
		{"other-cluster", state.FileKey{Cluster: "c2", Node: "n1", RemotePath: vosPrefix + "1", RemoteModified: vosModified, RemoteSize: vosSize}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, path := newStore(t)
			mustStore(t, s, c.row, 90, t0)
			got := discoverRenamed(t, s, vosKey("2"), false, t0.Add(time.Hour))
			if want := (state.DiscoverResult{New: 1}); got != want {
				t.Fatalf("result = %+v, want %+v", got, want)
			}
			if n := rowsOf(t, path, vosPrefix+"2"); n != 1 {
				t.Fatalf("the file has %d rows, want 1", n)
			}
		})
	}
}

func TestDiscover_RenamedFile_MatchesAFamilyRowOfAnyNumber(t *testing.T) {
	// Catches: a family match that needs the old number to be one lower, or one digit: a node
	// that was down for several rotations shows a file under a number far from the old one.
	s, _ := newStore(t)
	mustStore(t, s, vosKey("57"), 90, t0)
	got := discoverRenamed(t, s, vosKey("3"), false, t0.Add(time.Hour))
	if want := (state.DiscoverResult{Renamed: 1}); got != want {
		t.Fatalf("result = %+v, want %+v", got, want)
	}
}

func TestDiscover_FileWithoutRenamePrefix_IsNeverTreatedAsRenamed(t *testing.T) {
	// Catches: a family check on files that are not numbered rotated files: without a
	// prefix the same content under another path is a new version.
	s, _ := newStore(t)
	mustStore(t, s, vosKey("1"), 90, t0)
	got := mustDiscover(t, s, vosKey("2"), false, t0.Add(time.Hour))
	if want := (state.DiscoverResult{New: 1}); got != want {
		t.Fatalf("result = %+v, want %+v", got, want)
	}
}

func TestDiscover_ExistingKeyWithRenamePrefix_KeepsTodaysBehaviour(t *testing.T) {
	// Catches: a known key that counts as renamed or as new. Here .2 is pending, then the same
	// content is stored as .1, and .2 is listed again: the key exists, so nothing is counted and
	// the row stays pending.
	s, path := newStore(t)
	if got := discoverRenamed(t, s, vosKey("2"), false, t0); got != (state.DiscoverResult{New: 1}) {
		t.Fatalf("first result = %+v", got)
	}
	mustStore(t, s, vosKey("1"), 90, t0)
	got := discoverRenamed(t, s, vosKey("2"), false, t0.Add(time.Hour))
	if got != (state.DiscoverResult{}) {
		t.Fatalf("result = %+v, want zero", got)
	}
	if n := rowsOf(t, path, vosPrefix+"2"); n != 1 {
		t.Fatalf("%d rows, want 1", n)
	}
	if got := cluster(t, s, "c1"); got.Pending != 1 || got.Stored != 1 {
		t.Fatalf("pending=%d stored=%d, want 1 and 1", got.Pending, got.Stored)
	}
}

func TestDiscover_RenamedFile_DoesNotSupersedeAnOpenVersionOfTheNewPath(t *testing.T) {
	// Catches: a skipped file that still runs the supersede step (nothing is superseded).
	// vos-audit.log.2 has an open older version; the new version is skipped as renamed, so the
	// older one stays open.
	s, _ := newStore(t)
	mustDiscover(t, s, keyOf(vosPrefix+"2", "d0", 50), false, t0)
	mustStore(t, s, vosKey("1"), 90, t0)
	got := discoverRenamed(t, s, vosKey("2"), false, t0.Add(time.Hour))
	if want := (state.DiscoverResult{Renamed: 1}); got != want {
		t.Fatalf("result = %+v, want %+v", got, want)
	}
	if got := cluster(t, s, "c1"); got.Pending != 1 || got.Lost != 0 {
		t.Fatalf("pending=%d lost=%d, want 1 and 0", got.Pending, got.Lost)
	}
}

func TestDiscover_RenamedFile_FullListingKeepsTheFamilyRowsFromBeingPurged(t *testing.T) {
	// Catches: a skipped file that does not refresh last_seen_full_at of the known content
	// the purge deletes the row while CUCM still lists the file, and the content is
	// fetched again. Two rows hold the same content here; both must stay.
	s, _ := newStore(t)
	ingestedRow(t, s, vosKey("1"))
	ingestedRow(t, s, vosKey("5"))
	got := discoverRenamed(t, s, vosKey("2"), true, t0.Add(2*time.Hour))
	if want := (state.DiscoverResult{Renamed: 1}); got != want {
		t.Fatalf("result = %+v, want %+v", got, want)
	}
	purged, err := s.PurgeRows(ctx, t0.Add(time.Hour))
	if err != nil || purged != 0 {
		t.Fatalf("PurgeRows = %d, %v, want 0 rows purged", purged, err)
	}
}

func TestDiscover_RenamedFile_RegularListingDoesNotRefreshTheFamilyRow(t *testing.T) {
	// Catches: a regular (windowed) listing that sets last_seen_full_at: only a complete listing
	// proves that CUCM still holds the file.
	s, _ := newStore(t)
	ingestedRow(t, s, vosKey("1"))
	discoverRenamed(t, s, vosKey("2"), false, t0.Add(2*time.Hour))
	purged, err := s.PurgeRows(ctx, t0.Add(time.Hour))
	if err != nil || purged != 1 {
		t.Fatalf("PurgeRows = %d, %v, want 1 row purged", purged, err)
	}
}

func TestDiscover_RenamedFile_FullListingDoesNotRefreshRowsOfOtherContent(t *testing.T) {
	// Catches: a refresh that touches every row of the prefix instead of the rows of the content.
	s, _ := newStore(t)
	ingestedRow(t, s, vosKey("1"))
	ingestedRow(t, s, keyOf(vosPrefix+"9", "d9", 7))
	discoverRenamed(t, s, vosKey("2"), true, t0.Add(2*time.Hour))
	purged, err := s.PurgeRows(ctx, t0.Add(time.Hour))
	if err != nil || purged != 1 {
		t.Fatalf("PurgeRows = %d, %v, want only the row of the other content purged", purged, err)
	}
}

func TestDiscover_BadRenamePrefix_IsAnErrorAndChangesNothing(t *testing.T) {
	// Catches: a prefix that does not fit its path being used for a range query (a programming
	// error must surface), and a half-applied batch: the good file before the bad one must
	// not stay in the store.
	cases := []struct {
		name   string
		path   string
		prefix string
	}{
		{"not-a-prefix", vosPrefix + "2", "/other/vos-audit.log."},
		{"no-trailing-dot", vosPrefix + "2", "/var/log/active/audit/vos/vos-audit.log"},
		{"letters-after-prefix", vosPrefix + "2x", vosPrefix},
		{"nothing-after-prefix", vosPrefix, vosPrefix},
		{"more-than-the-number", vosPrefix + "bak.2", vosPrefix},
		{"path-is-shorter", "/a", vosPrefix},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, path := newStore(t)
			good := discoverFile(keyOf("/a/good.gz", "m", 1))
			bad := state.DiscoveredFile{Key: keyOf(c.path, vosModified, vosSize), Service: "S", Name: "n", Priority: 1, RenamePrefix: c.prefix}
			got, err := s.Discover(ctx, []state.DiscoveredFile{good, bad}, true, t0)
			if err == nil {
				t.Fatalf("no error, result %+v", got)
			}
			if n := totalRows(t, path); n != 0 {
				t.Fatalf("%d rows after the failed call, want 0", n)
			}
		})
	}
}

func TestDiscover_SeveralFilesInOneCall_GiveTheResultOfOneCallPerFile(t *testing.T) {
	// Catches: statements prepared once per transaction that carry state from one file to the next,
	// so a batch counts New, Superseded or Renamed differently from single calls.
	seed := func(t *testing.T) *state.Store {
		s, _ := newStore(t)
		mustDiscover(t, s, keyOf("/a/x.gz", "m1", 1), false, t0)
		mustStore(t, s, vosKey("1"), vosSize, t0)
		return s
	}
	batch := []state.DiscoveredFile{
		discoverFile(keyOf("/a/x.gz", "m2", 2)),  // new, supersedes the pending m1
		renamedFile(vosKey("2")),                 // renamed: vos.1 holds the same content
		discoverFile(keyOf("/b/new.gz", "m", 3)), // new, supersedes nothing
	}
	want := state.DiscoverResult{New: 2, Superseded: 1, Renamed: 1}

	got, err := seed(t).Discover(ctx, batch, true, t0.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("one call: %+v, want %+v", got, want)
	}

	single := seed(t)
	var sum state.DiscoverResult
	for _, file := range batch {
		result, err := single.Discover(ctx, []state.DiscoveredFile{file}, true, t0.Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		sum.New += result.New
		sum.Superseded += result.Superseded
		sum.Renamed += result.Renamed
	}
	if sum != want {
		t.Fatalf("one call per file: %+v, want %+v", sum, want)
	}
}
