package supervisor_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/diskguard"
	"github.com/drmxxxxx/cucm-downloader/download/internal/retention"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
	"github.com/drmxxxxx/cucm-downloader/download/internal/supervisor"
)

// Thresholds of the integration tests, in bytes: warn below 2000, pause below 1000.
const (
	warnBelow  = 2000
	pauseBelow = 1000
)

// world is the real stack: SQLite store, spool, guard and sweeper, with a scripted free-space
// reading and a passed-in clock.
type world struct {
	t       *testing.T
	data    string
	store   *state.Store
	spool   *spool.Spool
	guard   *diskguard.Guard
	free    atomic.Uint64
	service *supervisor.Service
}

func newWorld(t *testing.T, emergencyEvict bool) *world {
	t.Helper()
	dir := t.TempDir()
	store, err := state.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	data := filepath.Join(dir, "data")
	if err := os.Mkdir(data, 0o755); err != nil {
		t.Fatal(err)
	}
	files, err := spool.New(data)
	if err != nil {
		t.Fatal(err)
	}
	w := &world{t: t, data: data, store: store, spool: files}
	w.free.Store(100000)
	guard := diskguard.New(func() (uint64, error) { return w.free.Load(), nil },
		diskguard.Thresholds{WarnBelow: warnBelow, PauseBelow: pauseBelow}, store, log)
	ages := config.MaxAges{Default: 7 * 24 * time.Hour}
	w.guard = guard
	w.service = supervisor.New(supervisor.Deps{
		Store: store, Guard: guard, Sweeper: retention.NewSweeper(store, files, ages, log),
		EmergencyEvict: emergencyEvict, PauseBelow: pauseBelow, Now: func() time.Time { return t0 }, Log: log,
	})
	// The first step of a fresh installation creates the volume marker. It runs an hour before
	// t0, so that the next step is due for a sweep again.
	if err := w.service.Step(ctx, t0.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	return w
}

func (w *world) put(name, content string, at time.Time) string {
	w.t.Helper()
	ref := spool.FileRef{Cluster: "c1", Node: "n1", Service: "S", Name: name, Day: at}
	options := spool.PutOptions{Encoding: spool.EncodingPlain, ExpectedSourceSize: -1, MaxContentBytes: 1 << 20}
	result, err := w.spool.Put(ref, strings.NewReader(content), options)
	if err != nil {
		w.t.Fatal(err)
	}
	key := state.FileKey{Cluster: "c1", Node: "n1", RemotePath: "/" + name, RemoteModified: "m", RemoteSize: int64(len(content))}
	file := state.DiscoveredFile{Key: key, Service: "S", Name: name, Priority: 1}
	if _, err := w.store.Discover(ctx, []state.DiscoveredFile{file}, false, at); err != nil {
		w.t.Fatal(err)
	}
	info := state.StoredInfo{RelPath: result.RelPath, SHA256: result.SHA256, Size: result.Size}
	if err := w.store.MarkStored(ctx, key, info, at); err != nil {
		w.t.Fatal(err)
	}
	return result.RelPath
}

func (w *world) exists(rel string) bool {
	_, err := os.Stat(filepath.Join(w.data, rel))
	return err == nil
}

func (w *world) report() state.Report {
	w.t.Helper()
	report, err := w.store.Report(ctx, t0)
	if err != nil {
		w.t.Fatal(err)
	}
	return report
}

func (w *world) cluster() state.ClusterReport {
	w.t.Helper()
	for _, c := range w.report().Clusters {
		if c.Cluster == "c1" {
			return c
		}
	}
	return state.ClusterReport{}
}

func TestIntegration_LowDiskPausesAndWorkResumesByItself(t *testing.T) {
	// Catches: a pause that needs a restart to end, a pause that is not visible in status, and
	// warn pausing the downloads. Boundary: pause below 1000 means 999 pauses and 1000 does not.
	w := newWorld(t, false)
	steps := []struct {
		free   uint64
		level  string
		paused bool
	}{
		{999, "pause", true},
		{1000, "warn", false},
		{500, "pause", true},
		{50000, "ok", false},
	}
	for index, step := range steps {
		w.free.Store(step.free)
		now := t0.Add(time.Duration(index) * 30 * time.Second)
		if err := w.service.Step(ctx, now); err != nil {
			t.Fatal(err)
		}
		disk := w.report().Disk
		if disk.Level != step.level || disk.FreeBytes != step.free || w.guard.Paused() != step.paused {
			t.Fatalf("free %d: level=%q free=%d paused=%v", step.free, disk.Level, disk.FreeBytes, w.guard.Paused())
		}
	}
}

func TestIntegration_BrakeOffByDefault_UnreadFileSurvivesALowDisk(t *testing.T) {
	// Catches: an unread file being deleted because the disk is low although emergency_evict is
	// false: only the maximum age may delete it.
	w := newWorld(t, false)
	rel := w.put("a.txt", "unread", t0)
	w.free.Store(1)
	for _, offset := range []time.Duration{0, 30 * time.Second, time.Hour, 6 * 24 * time.Hour} {
		if err := w.service.Step(ctx, t0.Add(offset)); err != nil {
			t.Fatal(err)
		}
	}
	if !w.exists(rel) {
		t.Fatal("the unread file was deleted on a low disk")
	}
	if c := w.cluster(); c.Stored != 1 || c.Evicted != 0 || c.Evicting != 0 || c.Ingested != 0 {
		t.Fatalf("cluster = %+v", c)
	}
	if !w.guard.Paused() {
		t.Fatal("downloads are not paused on a 1-byte disk")
	}
}

func TestIntegration_MaxAgeStillDeletesUnreadFileWhileTheDiskIsFine(t *testing.T) {
	// Catches: the maximum age not being enforced by the loop (the only other deletion path).
	w := newWorld(t, false)
	rel := w.put("a.txt", "unread", t0)
	if err := w.service.Step(ctx, t0.Add(7*24*time.Hour+time.Second)); err != nil {
		t.Fatal(err)
	}
	if w.exists(rel) {
		t.Fatal("the file past its maximum age is still there")
	}
	c := w.cluster()
	if c.Evicted != 1 || c.Ingested != 0 {
		t.Fatalf("cluster = %+v", c)
	}
	if got := w.report().Sweep.Evicted; got != 1 {
		t.Fatalf("status shows %d evictions, want 1", got)
	}
}

func TestIntegration_BrakeOn_EvictsOldestFirstUntilEnoughSpaceIsFreed(t *testing.T) {
	// Catches: the wrong files going first, evicting too much or too little, and evictions that
	// are not counted in status. Free space 800, pause level 1000: the target is 1100, so 300
	// bytes are needed. Files of 200 bytes: two are enough (400 >= 300), one is not (200 < 300).
	w := newWorld(t, true)
	two := strings.Repeat("x", 199)
	oldest := w.put("1.txt", two+"1", t0.Add(-3*time.Hour))
	middle := w.put("2.txt", two+"2", t0.Add(-2*time.Hour))
	newest := w.put("3.txt", two+"3", t0.Add(-time.Hour))
	w.free.Store(800)
	if err := w.service.Step(ctx, t0); err != nil {
		t.Fatal(err)
	}
	if w.exists(oldest) || w.exists(middle) || !w.exists(newest) {
		t.Fatalf("exists: oldest=%v middle=%v newest=%v, want false false true",
			w.exists(oldest), w.exists(middle), w.exists(newest))
	}
	c := w.cluster()
	if c.Evicted != 2 || c.Stored != 1 || c.Ingested != 0 {
		t.Fatalf("cluster = %+v", c)
	}
	if got := w.report().Sweep.Evicted; got != 2 {
		t.Fatalf("status shows %d evictions, want 2", got)
	}
}

func TestIntegration_VolumeUnverified_PausesWithVisibleReasonKeepsRunningAndResumesAfterRepair(t *testing.T) {
	// Catches: an unverified volume that does not pause downloads, a reason missing in status, a
	// row booked as ingested because the volume looks empty, a process that gives up, and a
	// hold that stays after the operator wrote the marker back.
	w := newWorld(t, false)
	marker := filepath.Join(w.data, ".volume-id")
	original, err := os.ReadFile(marker)
	if err != nil || len(original) == 0 {
		t.Fatalf("marker = %q, %v", original, err)
	}
	rel := w.put("a.txt", "unread", t0)
	// The volume is replaced by an empty one: no marker, no files.
	for _, path := range []string{marker, filepath.Join(w.data, rel)} {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}

	err = w.service.Step(ctx, t0)
	if !errors.Is(err, retention.ErrVolumeUnverified) {
		t.Fatalf("Step err = %v, want ErrVolumeUnverified", err)
	}
	disk := w.report().Disk
	if !w.guard.Paused() || disk.Level != "pause" || !strings.Contains(disk.Error, "volume marker is missing") {
		t.Fatalf("paused=%v disk=%+v", w.guard.Paused(), disk)
	}
	if c := w.cluster(); c.Stored != 1 || c.Ingested != 0 {
		t.Fatalf("cluster = %+v, want the row untouched", c)
	}
	if got := w.report().Sweep.Error; !strings.Contains(got, "volume") {
		t.Fatalf("sweep error = %q", got)
	}

	// The operator writes the recorded id back; the next step sweeps at once and releases.
	recorded, _ := w.store.VolumeID(ctx)
	if err := os.WriteFile(marker, []byte(recorded), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := w.service.Step(ctx, t0.Add(30*time.Second)); err != nil {
		t.Fatal(err)
	}
	disk = w.report().Disk
	if w.guard.Paused() || disk.Level != "ok" || disk.Error != "" {
		t.Fatalf("after repair: paused=%v disk=%+v", w.guard.Paused(), disk)
	}
	// The file was never there after the repair, so the row now counts as read: that is the
	// documented outcome of clearing the volume by hand with an intact marker.
	if c := w.cluster(); c.Ingested != 1 {
		t.Fatalf("cluster = %+v", c)
	}
}

func TestIntegration_VolumeUnverifiedAndDiskLowWithBrakeOn_EvictsNothing(t *testing.T) {
	// Catches: the emergency brake deleting files on a volume that cannot be shown to be the
	// right one.
	w := newWorld(t, true)
	rel := w.put("a.txt", "unread", t0)
	if err := os.WriteFile(filepath.Join(w.data, ".volume-id"), []byte("foreign"), 0o640); err != nil {
		t.Fatal(err)
	}
	w.free.Store(1)
	err := w.service.Step(ctx, t0)
	if !errors.Is(err, retention.ErrVolumeUnverified) {
		t.Fatalf("err = %v", err)
	}
	if !w.exists(rel) {
		t.Fatal("a file was deleted on an unverified volume")
	}
	if c := w.cluster(); c.Stored != 1 || c.Evicted != 0 || c.Evicting != 0 {
		t.Fatalf("cluster = %+v", c)
	}
}
