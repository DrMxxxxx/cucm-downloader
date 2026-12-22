package retention_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/retention"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// EvictOldest records the intent of a chunk of files with one commit (MarkEvictingAll),
// then deletes them one by one. The set of files, the freed bytes and the order (evicting,
// delete, evicted) stay as they were. All data is synthetic.

// recordingStore wraps the store. It records the chunks that MarkEvictingAll got and the order of
// the events, and it can fail the call or change a row just before it.
type recordingStore struct {
	*state.Store
	events       *[]string
	chunks       [][]int64
	failAll      error
	beforeMark   func(ids []int64)
	afterEvicted func()
}

func (r *recordingStore) MarkEvictingAll(c context.Context, ids []int64, reason string) ([]error, error) {
	r.chunks = append(r.chunks, slices.Clone(ids))
	*r.events = append(*r.events, fmt.Sprintf("mark %d", len(ids)))
	if r.failAll != nil {
		return nil, r.failAll
	}
	if r.beforeMark != nil {
		r.beforeMark(ids)
	}
	return r.Store.MarkEvictingAll(c, ids, reason)
}

func (r *recordingStore) MarkEvicted(c context.Context, id int64, now time.Time) error {
	*r.events = append(*r.events, fmt.Sprintf("evicted %d", id))
	err := r.Store.MarkEvicted(c, id, now)
	if r.afterEvicted != nil {
		r.afterEvicted()
	}
	return err
}

// recordingFiles wraps the spool. At every Remove it checks that all rows of the file are evicting
// with the reason of the emergency brake already, which is the order evicting, delete, evicted.
type recordingFiles struct {
	*faultFiles
	t      *testing.T
	store  *state.Store
	events *[]string
}

func (r *recordingFiles) Remove(rel string) error {
	r.t.Helper()
	*r.events = append(*r.events, "remove "+rel)
	page, err := r.store.StoredPage(ctx, 0, 1000)
	if err != nil {
		r.t.Fatal(err)
	}
	seen := false
	for _, file := range page {
		if file.RelPath == rel {
			seen = true
			if file.EvictReason != state.EvictBufferFull {
				r.t.Errorf("%s is removed while its row has the evict reason %q: the intent must be recorded first", rel, file.EvictReason)
			}
		}
	}
	if !seen {
		r.t.Errorf("%s is removed while no stored or evicting row holds it", rel)
	}
	return r.faultFiles.Remove(rel)
}

// recordingSweeper returns a sweeper on the recording wrappers of an environment.
func recordingSweeper(t *testing.T, e *env) (*retention.Sweeper, *recordingStore, *[]string) {
	t.Helper()
	events := &[]string{}
	store := &recordingStore{Store: e.store, events: events}
	files := &recordingFiles{faultFiles: e.ffiles, t: t, store: e.store, events: events}
	return retention.NewSweeper(store, files, e.ages, slog.New(slog.NewTextHandler(io.Discard, nil))), store, events
}

// content returns a text of exactly size bytes that starts with the name, so that two files of one
// name have one content and two names never do.
func content(size int, name string) string {
	return name + strings.Repeat("x", size-len(name))
}

func TestEvictOldest_ChunkChoice_TakesTheFilesThatTheOldLoopWouldHaveTakenInOneCommit(t *testing.T) {
	// Five files of 100 bytes, oldest first. A chunk holds the files whose predecessors free less than
	// the bytes still needed. Expected by hand (before-sums 0, 100, 200, 300, 400):
	//   need 1:   f1 only,        one commit of 1 file
	//   need 100: f1 only (f2 has 100 before it, which is not less than 100)
	//   need 101: f1, f2          one commit of 2
	//   need 250: f1, f2, f3      one commit of 3 (frees 300)
	//   need 500: all five        one commit of 5 (the files before f5 free 400 < 500)
	//   need 600: all five        one commit of 5, then nothing is left
	// Catches: a chunk that is one file too long (data is deleted that the old loop would have kept), one
	// too short (a second commit where one is enough), a commit per file, and a loop that goes on after
	// the need is met.
	cases := []struct {
		need      uint64
		wantChunk int
	}{{1, 1}, {100, 1}, {101, 2}, {250, 3}, {500, 5}, {600, 5}}
	for _, c := range cases {
		t.Run(fmt.Sprintf("need-%d", c.need), func(t *testing.T) {
			e := newEnv(t)
			var files []stored
			for i := range 5 {
				name := fmt.Sprintf("f%d", i+1)
				files = append(files, e.put("c1", name+".txt", "m", content(100, name), t0.Add(time.Duration(i)*time.Minute)))
			}
			sweeper, store, _ := recordingSweeper(t, e)
			result, err := sweeper.EvictOldest(ctx, t0.Add(time.Hour), c.need)
			if err != nil || result != (retention.Result{Evicted: c.wantChunk}) {
				t.Fatalf("result = %+v, %v; want %d evicted", result, err, c.wantChunk)
			}
			if len(store.chunks) != 1 || len(store.chunks[0]) != c.wantChunk {
				t.Fatalf("MarkEvictingAll calls = %v, want one call with %d ids", store.chunks, c.wantChunk)
			}
			for index, f := range files {
				if want := index >= c.wantChunk; e.exists(f.rel) != want {
					t.Errorf("file %d exists = %v, want %v", index+1, e.exists(f.rel), want)
				}
			}
			if got := e.counts("c1"); got.Evicted != int64(c.wantChunk) || got.Stored != int64(5-c.wantChunk) || got.Ingested != 0 {
				t.Errorf("rows: evicted %d, stored %d, ingested %d; want %d, %d, 0", got.Evicted, got.Stored, got.Ingested, c.wantChunk, 5-c.wantChunk)
			}
		})
	}
}

func TestEvictOldest_MixedSizes_StopsAtTheSameFileAsTheOldLoop(t *testing.T) {
	// Sizes 10, 10, 100, 5 and a need of 15. Expected by hand: f1 frees 10 (< 15), f2 frees 20 (>= 15),
	// so f1 and f2 are evicted and f3 and f4 stay. The chunk is f1 and f2 because the sum before f3
	// is 20, which is not less than 15. Catches: a chunk that includes the file after the one that
	// reaches the need, and a size that is counted as 0 or as a running maximum.
	e := newEnv(t)
	sizes := []int{10, 10, 100, 5}
	var files []stored
	for i, size := range sizes {
		name := fmt.Sprintf("m%d", i+1)
		files = append(files, e.put("c1", name+".txt", "m", content(size, name), t0.Add(time.Duration(i)*time.Minute)))
	}
	sweeper, store, _ := recordingSweeper(t, e)
	result, err := sweeper.EvictOldest(ctx, t0.Add(time.Hour), 15)
	if err != nil || result != (retention.Result{Evicted: 2}) {
		t.Fatalf("result = %+v, %v", result, err)
	}
	if len(store.chunks) != 1 || len(store.chunks[0]) != 2 {
		t.Fatalf("chunks = %v, want one chunk of 2", store.chunks)
	}
	for index, want := range []bool{false, false, true, true} {
		if e.exists(files[index].rel) != want {
			t.Errorf("file %d exists = %v, want %v", index+1, e.exists(files[index].rel), want)
		}
	}
}

func TestEvictOldest_SharedFile_NeedsASecondChunkBecauseTheFirstRowFreesNothing(t *testing.T) {
	// Rows A and B share one file of 100 bytes, C is another file of 100 bytes, need 100. Expected by
	// hand: chunk 1 is A alone (B has 100 before it, not less than 100). A shares its file with B,
	// so it frees 0 and the need is still 100. Chunk 2 is B alone (C has 100 before it). B is the last
	// row of the file, it frees 100, and the eviction ends. C stays. Catches: one chunk for all three
	// rows (C would be deleted), and a shared file that is deleted before its last row.
	e := newEnv(t)
	a := e.put("c1", "shared.txt", "m1", content(100, "shared"), t0)
	e.put("c1", "shared.txt", "m2", content(100, "shared"), t0.Add(time.Minute))
	c := e.put("c1", "other.txt", "m1", content(100, "other"), t0.Add(2*time.Minute))
	sweeper, store, events := recordingSweeper(t, e)
	result, err := sweeper.EvictOldest(ctx, t0.Add(time.Hour), 100)
	if err != nil || result != (retention.Result{Evicted: 2}) {
		t.Fatalf("result = %+v, %v; want A and B evicted", result, err)
	}
	if len(store.chunks) != 2 || len(store.chunks[0]) != 1 || len(store.chunks[1]) != 1 {
		t.Fatalf("chunks = %v, want two chunks of one row", store.chunks)
	}
	if e.exists(a.rel) {
		t.Error("the shared file survived its last row")
	}
	if !e.exists(c.rel) {
		t.Error("the third file was deleted although the shared file freed enough")
	}
	// The first row frees nothing and does not touch the file, so the only remove is the last row's.
	removes := 0
	for _, event := range *events {
		if strings.HasPrefix(event, "remove ") {
			removes++
		}
	}
	if removes != 1 {
		t.Errorf("events = %v, want exactly one remove", *events)
	}
	if got := e.ended("c1"); got != (finished{Stored: 1, Evicted: 2}) {
		t.Errorf("ended = %+v, want 1 stored and 2 evicted", got)
	}
}

func TestEvictOldest_OrderOfEachFile_IsEvictingThenDeleteThenEvicted(t *testing.T) {
	// Three files, need 250: one chunk of three. Expected event order by hand: one commit for the three
	// rows, and then per file in age order a delete followed by the row's final status. The recording
	// file wrapper also checks, at every delete, that the row of the file is evicting with the reason
	// buffer_full. Catches: a delete before the intent is recorded (a crash would leave a stored row
	// for a gone file, which the next sweep counts as read), the commit after the deletes, evicted
	// written before the delete, and the order of the files changed within the chunk.
	e := newEnv(t)
	var files []stored
	for i := range 3 {
		name := fmt.Sprintf("o%d", i+1)
		files = append(files, e.put("c1", name+".txt", "m", content(100, name), t0.Add(time.Duration(i)*time.Minute)))
	}
	sweeper, store, events := recordingSweeper(t, e)
	if _, err := sweeper.EvictOldest(ctx, t0.Add(time.Hour), 250); err != nil {
		t.Fatal(err)
	}
	ids := store.chunks[0]
	want := []string{
		"mark 3",
		"remove " + files[0].rel, fmt.Sprintf("evicted %d", ids[0]),
		"remove " + files[1].rel, fmt.Sprintf("evicted %d", ids[1]),
		"remove " + files[2].rel, fmt.Sprintf("evicted %d", ids[2]),
	}
	if !slices.Equal(*events, want) {
		t.Fatalf("events:\n got %v\nwant %v", *events, want)
	}
	if !(ids[0] < ids[1] && ids[1] < ids[2]) {
		t.Fatalf("ids in the chunk = %v, want oldest first", ids)
	}
}

func TestEvictOldest_CommitOfTheChunkFails_NothingIsDeletedAndEveryFileOfTheChunkIsCounted(t *testing.T) {
	// MarkEvictingAll fails as a whole (need 150 of files with 100 bytes). Expected by hand: chunk 1 is
	// f1 and f2 (before-sums 0 and 100 are below 150) and fails, so nothing is freed and the loop goes on
	// with f3 as chunk 2, which fails too, as the old loop tried every file while nothing was freed.
	// Failed is 3, Evicted 0, the error wraps ErrSweepIncomplete, all files and stored rows stay, and
	// two commits were tried. Catches: a delete without a recorded intent, a failure that is counted
	// once for the chunk or not at all, an error that is lost, and a loop that gives up after the
	// first failed chunk.
	e := newEnv(t)
	var files []stored
	for i := range 3 {
		name := fmt.Sprintf("p%d", i+1)
		files = append(files, e.put("c1", name+".txt", "m", content(100, name), t0.Add(time.Duration(i)*time.Minute)))
	}
	sweeper, store, events := recordingSweeper(t, e)
	store.failAll = errors.New("synthetic commit failure")
	result, err := sweeper.EvictOldest(ctx, t0.Add(time.Hour), 150)
	if !errors.Is(err, retention.ErrSweepIncomplete) || result != (retention.Result{Failed: 3}) {
		t.Fatalf("result = %+v, %v; want Failed 3 and ErrSweepIncomplete", result, err)
	}
	for _, f := range files {
		if !e.exists(f.rel) {
			t.Errorf("%s was deleted without a recorded intent", f.rel)
		}
	}
	if got := e.ended("c1"); got != (finished{Stored: 3}) {
		t.Errorf("ended = %+v, want 3 stored", got)
	}
	if slices.ContainsFunc(*events, func(s string) bool { return strings.HasPrefix(s, "remove") }) {
		t.Errorf("events = %v, want no delete", *events)
	}
	if len(store.chunks) != 2 || len(store.chunks[0]) != 2 || len(store.chunks[1]) != 1 {
		t.Errorf("commits tried = %v, want a chunk of 2 and a chunk of 1", store.chunks)
	}
}

func TestEvictOldest_RowThatIsNoLongerStoredWhenTheChunkIsCommitted_FailsAloneAndItsFileStays(t *testing.T) {
	// Between the listing and the commit, the Agent read file 2 and a sweep marked its row ingested.
	// Chunk of three (need 250). Expected by hand: file 1 and file 3 are evicted and deleted, file 2 is
	// counted as failed and is not deleted (its row is ingested, not ours to delete), Evicted 2,
	// Failed 1. Catches: one refused row that stops the chunk, a file that is deleted although its
	// row did not become evicting, and a failure that is not counted.
	e := newEnv(t)
	var files []stored
	for i := range 3 {
		name := fmt.Sprintf("q%d", i+1)
		files = append(files, e.put("c1", name+".txt", "m", content(100, name), t0.Add(time.Duration(i)*time.Minute)))
	}
	sweeper, store, _ := recordingSweeper(t, e)
	store.beforeMark = func(ids []int64) {
		if err := e.store.MarkIngested(ctx, ids[1], t0); err != nil {
			t.Fatal(err)
		}
	}
	result, err := sweeper.EvictOldest(ctx, t0.Add(time.Hour), 250)
	if !errors.Is(err, retention.ErrSweepIncomplete) || result.Evicted != 2 || result.Failed != 1 {
		t.Fatalf("result = %+v, %v; want Evicted 2, Failed 1", result, err)
	}
	for index, want := range []bool{false, true, false} {
		if e.exists(files[index].rel) != want {
			t.Errorf("file %d exists = %v, want %v", index+1, e.exists(files[index].rel), want)
		}
	}
	if got := e.ended("c1"); got != (finished{Evicted: 2, Ingested: 1}) {
		t.Errorf("ended = %+v, want 2 evicted and 1 ingested", got)
	}
}

func TestEvictOldest_ContextCancelledBetweenChunks_ReturnsTheCountsSoFarAndLeavesTheRest(t *testing.T) {
	// A and B share a file, C is another. Need 100: chunk 1 is A, which frees nothing, so a second
	// chunk would follow. The context is cancelled right after the row of chunk 1 is evicted. Expected by hand:
	// A is evicted (Evicted 1), the error is context.Canceled and carries no ErrSweepIncomplete, B and
	// C stay stored and their files stay. Catches: a check of the context only before the first
	// chunk (the eviction would go on after a shutdown), and counts that are lost on cancellation.
	e := newEnv(t)
	e.put("c1", "shared.txt", "m1", content(100, "shared"), t0)
	b := e.put("c1", "shared.txt", "m2", content(100, "shared"), t0.Add(time.Minute))
	c := e.put("c1", "other.txt", "m1", content(100, "other"), t0.Add(2*time.Minute))
	sweeper, store, _ := recordingSweeper(t, e)
	cancellable, cancel := context.WithCancel(ctx)
	defer cancel()
	store.afterEvicted = cancel
	result, err := sweeper.EvictOldest(cancellable, t0.Add(time.Hour), 100)
	if !errors.Is(err, context.Canceled) || errors.Is(err, retention.ErrSweepIncomplete) {
		t.Fatalf("error = %v, want context.Canceled only", err)
	}
	if result.Evicted != 1 || result.Failed != 0 {
		t.Fatalf("result = %+v, want Evicted 1", result)
	}
	if !e.exists(b.rel) || !e.exists(c.rel) {
		t.Error("a file was deleted after the cancellation")
	}
	if got := e.ended("c1"); got != (finished{Stored: 2, Evicted: 1}) {
		t.Errorf("ended = %+v, want 2 stored and 1 evicted", got)
	}
}

// ---------------------------------------------------------------------------------------------
// The same set and the same freed bytes as before, on random data.

// oldEvictOldest is EvictOldest as it was before the chunked commit, written against the store and
// the spool: one MarkEvicting per file, in age order, stopping when enough is freed.
func oldEvictOldest(t *testing.T, e *env, now time.Time, need uint64) retention.Result {
	t.Helper()
	var result retention.Result
	batch, err := e.store.OldestStored(ctx, 1000)
	if err != nil {
		t.Fatal(err)
	}
	var freed uint64
	for _, file := range batch {
		if freed >= need {
			break
		}
		if err := e.store.MarkEvicting(ctx, file.ID, state.EvictBufferFull); err != nil {
			result.Failed++
			continue
		}
		references, err := e.store.OtherStoredRefs(ctx, file.RelPath, file.ID)
		if err != nil {
			t.Fatal(err)
		}
		var gained uint64
		if references == 0 {
			if err := e.spool.Remove(file.RelPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			gained = uint64(file.Size)
		}
		if err := e.store.MarkEvicted(ctx, file.ID, now); err != nil {
			t.Fatal(err)
		}
		result.Evicted++
		freed += gained
	}
	return result
}

// scene is a random buffer: files of random size, some of them shared by two or three rows, some
// already removed by the Agent. The same seed builds the same buffer in two environments. It
// returns the environment and the sum of the sizes of all rows.
func scene(t *testing.T, seed uint64) (*env, uint64) {
	t.Helper()
	e := newEnv(t)
	rng := rand.New(rand.NewPCG(seed, 119))
	count := 1 + rng.IntN(12)
	var total uint64
	var stems []string
	var sizes []int
	for i := range count {
		var stem string
		var size int
		if len(stems) > 0 && rng.IntN(3) == 0 {
			pick := rng.IntN(len(stems))
			stem, size = stems[pick], sizes[pick]
		} else {
			stem = fmt.Sprintf("r%d", i)
			size = len(stem) + rng.IntN(60)
			stems, sizes = append(stems, stem), append(sizes, size)
		}
		total += uint64(size)
		f := e.put("c1", stem+".txt", fmt.Sprintf("m%d", i), content(size, stem), t0.Add(time.Duration(i)*time.Minute))
		if rng.IntN(7) == 0 {
			// The Agent read this file already: it is gone while its row is still stored.
			if err := os.Remove(filepath.Join(e.root, f.rel)); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
		}
	}
	return e, total
}

// snapshot is what must be equal after the eviction: the status and reason of each row, the counts
// and the files that exist.
func snapshot(t *testing.T, e *env) string {
	t.Helper()
	var lines []string
	page, err := e.store.StoredPage(ctx, 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range page {
		lines = append(lines, fmt.Sprintf("%s %s reason=%q exists=%v", file.Key.RemotePath, file.Key.RemoteModified, file.EvictReason, e.exists(file.RelPath)))
	}
	counts := e.counts("c1")
	lines = append(lines, fmt.Sprintf("stored=%d evicting=%d evicted=%d ingested=%d", counts.Stored, counts.Evicting, counts.Evicted, counts.Ingested))
	var files []string
	err = filepath.WalkDir(e.root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !entry.IsDir() && !strings.Contains(path, ".tmp") {
			rel, relErr := filepath.Rel(e.root, path)
			if relErr != nil {
				return relErr
			}
			files = append(files, filepath.ToSlash(rel))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(files)
	return strings.Join(lines, "\n") + "\nfiles: " + strings.Join(files, ",")
}

func TestEvictOldest_RandomBuffersAndNeeds_EvictTheSameSetAndFreeTheSameBytesAsTheOldLoop(t *testing.T) {
	// 60 fixed seeds. Each builds the same buffer twice (random sizes, shared files, files the Agent
	// removed already), evicts with the new code in one and with the copy of the old loop in the other,
	// for a need from 0 to a bit above the total. Everything must be equal: the Result, the status of
	// every row, and the files on disk. Catches: any difference in which files are chosen (a chunk
	// one file too long or short, a shared file or a vanished file counted differently) and in what
	// remains. The seeds run in parallel because each one builds its own two environments.
	for seed := uint64(1); seed <= 60; seed++ {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			t.Parallel()
			fresh, total := scene(t, seed)
			oracle, _ := scene(t, seed)
			rng := rand.New(rand.NewPCG(seed, 7))
			need := uint64(rng.IntN(int(total) + 20))
			now := t0.Add(time.Hour)
			got, err := fresh.sweeper.EvictOldest(ctx, now, need)
			if err != nil {
				t.Fatalf("EvictOldest: %v", err)
			}
			want := oldEvictOldest(t, oracle, now, need)
			if got != want {
				t.Fatalf("need %d of %d: Result = %+v, old loop %+v", need, total, got, want)
			}
			if a, b := snapshot(t, fresh), snapshot(t, oracle); a != b {
				t.Fatalf("need %d of %d: state differs\n--- new ---\n%s\n--- old loop ---\n%s", need, total, a, b)
			}
		})
	}
}
