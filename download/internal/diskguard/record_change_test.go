package diskguard_test

import (
	"errors"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/diskguard"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// Check records the disk state only if it differs from the state recorded last. The
// recorder double keeps every call, including the ones that failed, so len(rec.statuses) is the
// number of writes that reached the database layer.

func recordedCount(rec *recorder) int {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return len(rec.statuses)
}

func TestGuard_SameReadingAndSameTime_RecordsOnceAndStillReturnsTheLevel(t *testing.T) {
	// Three checks with the same now and the same free space. Expected by hand: one record of the exact
	// state (level ok, 1000 bytes, since t0, checked t0, no error), and every call still returns
	// LevelOK and no error. Catches: a write for every call (the cost of one write per call), a skipped
	// first write, a changed return value for a skipped call, and a recorded state that is wrong.
	guard, _, rec := newGuard(1000)
	for call := 1; call <= 3; call++ {
		level, err := guard.Check(ctx, t0)
		if level != diskguard.LevelOK || err != nil {
			t.Fatalf("call %d: level=%q err=%v", call, level, err)
		}
	}
	if got := recordedCount(rec); got != 1 {
		t.Fatalf("%d records, want 1", got)
	}
	want := state.DiskStatus{Level: "ok", FreeBytes: 1000, Since: t0, CheckedAt: t0}
	if got := rec.last(t); got != want {
		t.Fatalf("recorded %+v, want %+v", got, want)
	}
}

func TestGuard_ChangeOfAnyFieldOfTheStatus_IsRecorded(t *testing.T) {
	// Each case starts from the state "ok, 1000 bytes, no error" checked at t0 and changes one thing
	// for the second check. Expected by hand: the second check writes in every case (two records).
	// Catches: a comparison that leaves out a field: the free bytes within one level, the check time,
	// the level, the error text of a failed reading, or the reason of a hold.
	cases := []struct {
		name   string
		change func(g *diskguard.Guard, d *disk) time.Time
	}{
		{"free-bytes-within-the-same-level", func(_ *diskguard.Guard, d *disk) time.Time { d.set(999, nil); return t0 }},
		{"check-time", func(_ *diskguard.Guard, _ *disk) time.Time { return t0.Add(time.Millisecond) }},
		{"level-ok-to-warn", func(_ *diskguard.Guard, d *disk) time.Time { d.set(400, nil); return t0 }},
		{"level-ok-to-pause", func(_ *diskguard.Guard, d *disk) time.Time { d.set(10, nil); return t0 }},
		{"read-error-appears", func(_ *diskguard.Guard, d *disk) time.Time { d.set(0, errors.New("a")); return t0 }},
		{"hold-appears", func(g *diskguard.Guard, _ *disk) time.Time { g.Hold("volume"); return t0 }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			guard, reading, rec := newGuard(1000)
			if _, err := guard.Check(ctx, t0); err != nil {
				t.Fatal(err)
			}
			now := c.change(guard, reading)
			_, _ = guard.Check(ctx, now)
			if got := recordedCount(rec); got != 2 {
				t.Fatalf("%d records, want 2: the change was not recorded", got)
			}
		})
	}
}

func TestGuard_ReadErrorWithAnotherText_IsRecordedAndTheSameTextIsNot(t *testing.T) {
	// Same now, three failed readings: "a", "a", "b". Expected by hand: records for "a" and "b" only
	// (two), and the error is returned on every call, also when the write is skipped. Catches: an
	// error text that is not part of the comparison, and a read error that is swallowed when the
	// state equals the recorded one.
	guard, reading, rec := newGuard(1000)
	for _, text := range []string{"a", "a", "b"} {
		reading.set(0, errors.New(text))
		level, err := guard.Check(ctx, t0)
		if level != diskguard.LevelPause || err == nil {
			t.Fatalf("reading %q: level=%q err=%v; want pause and the read error", text, level, err)
		}
	}
	if got := recordedCount(rec); got != 2 {
		t.Fatalf("%d records, want 2", got)
	}
	if got := rec.last(t); got.Error != "diskguard: read free space: b" {
		t.Fatalf("last record has error %q", got.Error)
	}
}

func TestGuard_HoldSetAndReleasedAtTheSameTime_RecordsEachChangeOnce(t *testing.T) {
	// Same now throughout: check ok, hold "v" and check twice, release and check twice. Expected by hand:
	// 3 records (ok, pause because of the hold, ok again). The hold is not repeated, and the release
	// writes although the check time did not move, because the level and the error text changed.
	// Catches: a hold that is written at every check, and a release that is suppressed because the
	// time is the same.
	guard, _, rec := newGuard(1000)
	step := func(hold string, wantLevel diskguard.Level) {
		t.Helper()
		guard.Hold(hold)
		if level, err := guard.Check(ctx, t0); level != wantLevel || err != nil {
			t.Fatalf("hold %q: level=%q err=%v, want %q", hold, level, err, wantLevel)
		}
	}
	step("", diskguard.LevelOK)
	step("v", diskguard.LevelPause)
	step("v", diskguard.LevelPause)
	step("", diskguard.LevelOK)
	step("", diskguard.LevelOK)
	if got := recordedCount(rec); got != 3 {
		t.Fatalf("%d records, want 3", got)
	}
	if got := rec.last(t); got.Level != "ok" || got.Error != "" {
		t.Fatalf("last record %+v, want ok without an error", got)
	}
}

func TestGuard_FailedRecord_IsReturnedAndTheNextCheckWritesAgainEvenWithTheSameState(t *testing.T) {
	// The recorder fails for the first two checks, with the same now and reading, and then works.
	// Expected by hand: checks 1 and 2 each try to write (2 records of attempts) and return the
	// error, check 3 succeeds and returns nil, check 4 finds the state recorded and writes nothing.
	// 3 writes in all. Catches: a failure that is remembered as recorded (the status would never
	// reach the database), a database error that is swallowed, and a retry that does not happen.
	guard, _, rec := newGuard(1000)
	rec.err = errors.New("database locked")
	for call := 1; call <= 2; call++ {
		level, err := guard.Check(ctx, t0)
		if !errors.Is(err, rec.err) || level != diskguard.LevelOK {
			t.Fatalf("call %d: level=%q err=%v, want ok and the database error", call, level, err)
		}
	}
	rec.mu.Lock()
	rec.err = nil
	rec.mu.Unlock()
	if level, err := guard.Check(ctx, t0); err != nil || level != diskguard.LevelOK {
		t.Fatalf("call 3: level=%q err=%v", level, err)
	}
	if level, err := guard.Check(ctx, t0); err != nil || level != diskguard.LevelOK {
		t.Fatalf("call 4: level=%q err=%v", level, err)
	}
	if got := recordedCount(rec); got != 3 {
		t.Fatalf("%d writes, want 3", got)
	}
}

func TestGuard_ReadErrorAndRecordFailureTogether_BothAreReturned(t *testing.T) {
	// Catches: a record failure that replaces the read error or the other way round.
	guard, reading, rec := newGuard(1000)
	broken := errors.New("statfs failed")
	reading.set(0, broken)
	rec.err = errors.New("database locked")
	_, err := guard.Check(ctx, t0)
	if !errors.Is(err, broken) || !errors.Is(err, rec.err) {
		t.Fatalf("err = %v, want both the read error and the database error", err)
	}
}

func TestGuard_SinceOfTheRecordedState_FollowsTheLevelNotTheCheck(t *testing.T) {
	// ok at t0, ok at t0+1m (a record because the time moved), warn at t0+2m. Expected by hand: the
	// records have Since t0, t0, t0+2m. Catches: a skipped write that loses the Since of the level, and a
	// comparison that makes Since drift with the time of the check.
	guard, reading, rec := newGuard(1000)
	checks := []struct {
		at   time.Time
		free uint64
	}{{t0, 1000}, {t0.Add(time.Minute), 1000}, {t0.Add(2 * time.Minute), 300}}
	for _, c := range checks {
		reading.set(c.free, nil)
		if _, err := guard.Check(ctx, c.at); err != nil {
			t.Fatal(err)
		}
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	wantSince := []time.Time{t0, t0, t0.Add(2 * time.Minute)}
	if len(rec.statuses) != 3 {
		t.Fatalf("%d records, want 3", len(rec.statuses))
	}
	for i, status := range rec.statuses {
		if !status.Since.Equal(wantSince[i]) {
			t.Errorf("record %d: Since = %v, want %v", i+1, status.Since, wantSince[i])
		}
	}
}
