package retention_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/retention"
)

func (e *env) markerPath() string { return filepath.Join(e.root, ".volume-id") }

func (e *env) marker() string {
	e.t.Helper()
	data, err := os.ReadFile(e.markerPath())
	if os.IsNotExist(err) {
		return ""
	}
	if err != nil {
		e.t.Fatal(err)
	}
	return string(data)
}

func (e *env) recordedID() string {
	e.t.Helper()
	id, err := e.store.VolumeID(ctx)
	if err != nil {
		e.t.Fatal(err)
	}
	return id
}

func TestVolume_FreshInstall_CreatesMarkerAndRecordsItWithoutError(t *testing.T) {
	// Catches: a fresh installation being blocked (the service would never start working), a
	// marker that is not written, and an id that is not recorded in the database.
	e := newEnvUnverified(t)
	if got := e.marker(); got != "" {
		t.Fatalf("setup: marker = %q", got)
	}
	if result, err := e.sweeper.Sweep(ctx, t0); err != nil || result != (retention.Result{}) {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if e.marker() == "" || e.marker() != e.recordedID() {
		t.Fatalf("marker=%q recorded=%q, want equal and not empty", e.marker(), e.recordedID())
	}
}

func TestVolume_MarkerMatchesDatabase_SweepsNormally(t *testing.T) {
	// Catches: a verified volume being refused, and the marker being rewritten on every sweep.
	e := newEnv(t)
	before := e.marker()
	f := e.put("c1", "a.txt", "m1", "content", t0)
	if err := os.Remove(filepath.Join(e.root, f.rel)); err != nil {
		t.Fatal(err)
	}
	if got := e.sweep(t0.Add(time.Hour)); got.Ingested != 1 {
		t.Fatalf("result = %+v", got)
	}
	if e.marker() != before {
		t.Fatalf("marker changed from %q to %q", before, e.marker())
	}
}

func TestVolume_MarkerMissingWithOnlyFinishedRows_IsAdoptedAgain(t *testing.T) {
	// Catches: an unnecessary hold when nothing can be lost (only ingested rows), and an
	// adopted volume whose marker is not written back.
	e := newEnv(t)
	f := e.put("c1", "a.txt", "m1", "content", t0)
	if err := os.Remove(filepath.Join(e.root, f.rel)); err != nil {
		t.Fatal(err)
	}
	e.sweep(t0.Add(time.Hour)) // the row becomes ingested
	oldID := e.marker()
	if err := os.Remove(e.markerPath()); err != nil {
		t.Fatal(err)
	}
	e.sweep(t0.Add(2 * time.Hour))
	if e.marker() == "" || e.marker() != e.recordedID() || e.marker() == oldID {
		t.Fatalf("marker=%q recorded=%q old=%q, want a new id recorded in both places",
			e.marker(), e.recordedID(), oldID)
	}
}

func TestVolume_Unverified_NothingSweptOrEvictedAndNoMarkerWritten(t *testing.T) {
	// Catches: the volume check being skipped, a missing or foreign marker making every stored
	// row look read by the Agent (data loss in the books), an expired file being evicted on an
	// unverified volume, the marker being replaced (which would hide the problem), and a
	// verification failure that is not ErrVolumeUnverified. Each case has one stored row that is
	// also past its maximum age.
	cases := []struct {
		name     string
		prepare  func(e *env, rel string)
		wantMark string // marker after the sweep, "" for missing; "<dir>" for a directory
	}{
		{
			"empty-volume-with-stored-rows",
			func(e *env, rel string) {
				must(t, os.Remove(filepath.Join(e.root, rel)))
				must(t, os.Remove(e.markerPath()))
			},
			"",
		},
		{
			"different-marker",
			func(e *env, _ string) { must(t, os.WriteFile(e.markerPath(), []byte("another-volume"), 0o640)) },
			"another-volume",
		},
		{
			"database-has-no-id-but-marker-exists",
			func(e *env, _ string) { must(t, e.store.SetVolumeID(ctx, "")) },
			"keep",
		},
		{
			"marker-read-error",
			func(e *env, _ string) {
				must(t, os.Remove(e.markerPath()))
				must(t, os.Mkdir(e.markerPath(), 0o700))
			},
			"<dir>",
		},
		{
			"database-read-error",
			func(e *env, _ string) { e.fstore.volumeIDErr = errors.New("database is locked") },
			"keep",
		},
	}
	for _, c := range cases {
		for _, operation := range []string{"sweep", "evict"} {
			t.Run(c.name+"/"+operation, func(t *testing.T) {
				e := newEnv(t)
				original := e.marker()
				f := e.put("c1", "a.txt", "m1", "content", t0)
				c.prepare(e, f.rel)
				fileBefore := e.exists(f.rel)
				now := t0.Add(week + time.Hour) // past the maximum age

				var result retention.Result
				var err error
				if operation == "sweep" {
					result, err = e.sweeper.Sweep(ctx, now)
				} else {
					result, err = e.sweeper.EvictOldest(ctx, now, 1<<40)
				}
				if !errors.Is(err, retention.ErrVolumeUnverified) {
					t.Fatalf("err = %v, want ErrVolumeUnverified", err)
				}
				if result != (retention.Result{}) {
					t.Fatalf("result = %+v, want nothing done", result)
				}
				if got, want := e.ended("c1"), (finished{Stored: 1}); got != want {
					t.Fatalf("ended = %+v, want the row still stored: %+v", got, want)
				}
				if e.exists(f.rel) != fileBefore {
					t.Fatalf("file existence changed from %v", fileBefore)
				}
				switch c.wantMark {
				case "<dir>":
					if info, statErr := os.Stat(e.markerPath()); statErr != nil || !info.IsDir() {
						t.Fatalf("the marker directory was replaced: %v", statErr)
					}
				case "keep":
					if e.marker() != original {
						t.Fatalf("marker changed to %q", e.marker())
					}
				default:
					if e.marker() != c.wantMark {
						t.Fatalf("marker = %q, want %q", e.marker(), c.wantMark)
					}
				}
			})
		}
	}
}

func TestVolume_UnreadableMarkerOnFreshInstall_IsStillUnverified(t *testing.T) {
	// Catches: an unchecked volume counting as verified just because no row exists yet.
	e := newEnvUnverified(t)
	must(t, os.Mkdir(e.markerPath(), 0o700))
	if _, err := e.sweeper.Sweep(ctx, t0); !errors.Is(err, retention.ErrVolumeUnverified) {
		t.Fatalf("err = %v, want ErrVolumeUnverified", err)
	}
	if e.recordedID() != "" {
		t.Fatalf("an id was recorded: %q", e.recordedID())
	}
}

func TestVolume_ErrorText_NamesTheProblemAndTheRecovery(t *testing.T) {
	// Catches: a hold that tells the operator nothing (the reason is shown in status).
	e := newEnv(t)
	e.put("c1", "a.txt", "m1", "content", t0)
	recorded := e.recordedID()
	must(t, os.Remove(e.markerPath()))
	_, err := e.sweeper.Sweep(ctx, t0.Add(time.Hour))
	if err == nil {
		t.Fatal("no error")
	}
	text := err.Error()
	for _, want := range []string{"marker is missing", "Downloads are paused", "Recovery", recorded, ".volume-id"} {
		if !strings.Contains(text, want) {
			t.Errorf("error text lacks %q: %s", want, text)
		}
	}
}

func TestVolume_MarkerRepairedByOperator_SweepResumesAndEvicts(t *testing.T) {
	// Catches: a hold that never lifts after the documented repair, or a repaired volume being
	// swept differently from a normal one.
	e := newEnv(t)
	f := e.put("c1", "a.txt", "m1", "content", t0)
	recorded := e.recordedID()
	must(t, os.WriteFile(e.markerPath(), []byte("wrong"), 0o640))
	now := t0.Add(week + time.Hour)
	if _, err := e.sweeper.Sweep(ctx, now); !errors.Is(err, retention.ErrVolumeUnverified) {
		t.Fatalf("err = %v", err)
	}
	must(t, os.WriteFile(e.markerPath(), []byte(recorded+"\n"), 0o640))
	got := e.sweep(now.Add(time.Minute))
	if got.Evicted != 1 || e.exists(f.rel) {
		t.Fatalf("result = %+v, file exists = %v", got, e.exists(f.rel))
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
