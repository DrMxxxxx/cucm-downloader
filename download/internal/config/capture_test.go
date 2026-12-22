package config_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

// captureYAML is baseYAML (data_dir /data, state_dir /state) with the given extra top-level lines.
func captureYAML(extra string) string {
	return extra + "\n" + baseYAML
}

func TestLoad_CaptureKeysAbsent_CaptureIsOffWithTheDefaultLimits(t *testing.T) {
	// Catches: a capture that is on by default (a folder invented), and a wrong default: 168 h
	// (7 days) maximum age and 10 GB, which is 10 * 1_000_000_000 bytes.
	cfg := mustLoad(t, baseYAML)
	want := config.Capture{ArchiveDir: "", MaxAge: 168 * time.Hour, MaxBytes: 10_000_000_000}
	if cfg.Capture != want {
		t.Fatalf("Capture = %+v, want %+v", cfg.Capture, want)
	}
}

func TestLoad_CaptureKeysSet_AreReadWithUnitsConverted(t *testing.T) {
	// Catches: a key that is not read, a maximum age in the wrong unit, and gigabytes converted
	// with 1024 instead of 10^9 (as every other size of the configuration is).
	cfg := mustLoad(t, captureYAML("archive_dir: /archive\ncapture_max_age: 48h\ncapture_max_gb: 3"))
	want := config.Capture{ArchiveDir: "/archive", MaxAge: 48 * time.Hour, MaxBytes: 3_000_000_000}
	if cfg.Capture != want {
		t.Fatalf("Capture = %+v, want %+v", cfg.Capture, want)
	}
}

func TestLoad_ArchiveDir_MustBeApartFromDataDirAndStateDir(t *testing.T) {
	// Catches: an archive inside the buffer (the Agent's paths or the retention could reach it, or
	// the retention could delete it), inside the state directory, the same folder, or above either
	// one (the data directory would then lie inside the archive and the cleanup could delete it); a
	// path that only looks different (".." segments, a trailing slash); a relative path; and a
	// folder whose name only starts like the other ("/data2" is not inside "/data").
	cases := []struct {
		name    string
		archive string
		ok      bool
	}{
		{"inside-data-dir", "/data/archive", false},
		{"deep-inside-data-dir", "/data/a/b/c", false},
		{"data-dir-itself", "/data", false},
		{"data-dir-with-trailing-slash", "/data/", false},
		{"data-dir-through-dotdot", "/archive/../data", false},
		{"above-data-dir", "/", false},
		{"inside-state-dir", "/state/archive", false},
		{"state-dir-itself", "/state", false},
		{"state-dir-through-dotdot", "/x/../state/y", false},
		{"relative", "archive", false},
		{"relative-dot", ".", false},
		{"sibling-with-the-same-prefix-as-data", "/data2", true},
		{"sibling-with-the-same-prefix-as-state", "/state-archive", true},
		{"unrelated-folder", "/var/lib/cucm-archive", true},
		{"unclean-but-outside", "/var/lib/../lib/cucm-archive/", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := load(t, captureYAML("archive_dir: "+c.archive))
			if c.ok {
				if err != nil {
					t.Fatalf("Load: %v", err)
				}
				return
			}
			if !errors.Is(err, config.ErrInvalidConfig) || !strings.Contains(err.Error(), "archive_dir") {
				t.Fatalf("err = %v, want ErrInvalidConfig naming archive_dir", err)
			}
		})
	}
}

func TestLoad_ArchiveDirAboveBothDirectories_NamesBothInTheError(t *testing.T) {
	// Catches: a check against only one of the two directories. "/" holds both, so both are named.
	_, err := load(t, captureYAML("archive_dir: /"))
	if err == nil || strings.Count(err.Error(), "must not be, contain or lie inside") != 2 ||
		!strings.Contains(err.Error(), "data_dir") || !strings.Contains(err.Error(), "state_dir") {
		t.Fatalf("err = %v, want one problem for data_dir and one for state_dir", err)
	}
}

func TestLoad_CaptureMaxAge_MustBePositive(t *testing.T) {
	// Catches: a zero or negative maximum age (the cleanup would delete every capture at once), also
	// when the capture is off, and an explicit 0 that is silently replaced by the default.
	cases := []struct {
		name  string
		value string
		ok    bool
	}{
		{"one-nanosecond", "1ns", true},
		{"one-second", "1s", true},
		{"zero", "0s", false},
		{"negative", "-1h", false},
	}
	for _, c := range cases {
		for _, withArchive := range []bool{false, true} {
			name := c.name + "-capture-off"
			extra := "capture_max_age: " + c.value
			if withArchive {
				name, extra = c.name+"-capture-on", extra+"\narchive_dir: /archive"
			}
			t.Run(name, func(t *testing.T) {
				cfg, err := load(t, captureYAML(extra))
				if c.ok {
					if err != nil {
						t.Fatalf("Load: %v", err)
					}
					if cfg.Capture.MaxAge <= 0 || cfg.Capture.MaxAge > time.Second {
						t.Fatalf("MaxAge = %v", cfg.Capture.MaxAge)
					}
					return
				}
				if !errors.Is(err, config.ErrInvalidConfig) || !strings.Contains(err.Error(), "capture_max_age: must be positive") {
					t.Fatalf("err = %v, want capture_max_age: must be positive", err)
				}
			})
		}
	}
}

func TestLoad_CaptureMaxGB_BoundaryValues(t *testing.T) {
	// Catches: a limit of 0 or below that is accepted or replaced by the default, an off-by-one at
	// 1, and a value so large that the conversion to bytes overflows int64. The largest value is
	// floor(9223372036854775807 / 10^9) = 9223372036, which gives 9_223_372_036_000_000_000 bytes.
	cases := []struct {
		name    string
		value   string
		want    int64
		message string
	}{
		{"minus-one", "-1", 0, "capture_max_gb: must be at least 1"},
		{"zero", "0", 0, "capture_max_gb: must be at least 1"},
		{"one", "1", 1_000_000_000, ""},
		{"largest", "9223372036", 9_223_372_036_000_000_000, ""},
		{"largest-plus-one", "9223372037", 0, "capture_max_gb: must be at most 9223372036"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg, err := load(t, captureYAML("capture_max_gb: "+c.value))
			if c.message == "" {
				if err != nil || cfg.Capture.MaxBytes != c.want {
					t.Fatalf("MaxBytes = %d, err = %v, want %d", cfg.Capture.MaxBytes, err, c.want)
				}
				return
			}
			if !errors.Is(err, config.ErrInvalidConfig) || !strings.Contains(err.Error(), c.message) {
				t.Fatalf("err = %v, want %q", err, c.message)
			}
		})
	}
}

func TestLoad_ArchiveDirEmpty_IsNotChecked(t *testing.T) {
	// Catches: a folder check on an empty value, which would refuse every configuration without a
	// capture ("" is not absolute).
	cfg := mustLoad(t, captureYAML(`archive_dir: ""`))
	if cfg.Capture.ArchiveDir != "" {
		t.Fatalf("ArchiveDir = %q", cfg.Capture.ArchiveDir)
	}
}
