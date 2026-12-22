package config_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

const overlapMessage = "state_dir: must not be, contain or lie inside data_dir"

// withDirs replaces the two directories of baseYAML.
func withDirs(dataDir, stateDir string) string {
	return strings.Replace(baseYAML, "data_dir: /data\nstate_dir: /state\n", "data_dir: "+dataDir+"\nstate_dir: "+stateDir+"\n", 1)
}

func withListInterval(value string) string {
	return strings.Replace(baseYAML, "list_interval: 60s", "list_interval: "+value, 1)
}

func withReconcileInterval(value string) string {
	return strings.Replace(baseYAML, "publisher: cucm1.example.test", "publisher: cucm1.example.test\n    reconcile_interval: "+value, 1)
}

func TestLoad_ListIntervalAroundTheMinimum_RejectsOnlyBelowTenSeconds(t *testing.T) {
	// Catches: a bound moved by one (9s accepted, 10s rejected), a bound written with > instead of
	// >=, and a limit that is off by a nanosecond. Limit n = 10s: n-1ns, n and n+1ns.
	cases := []struct {
		name  string
		value string
		ok    bool
		want  time.Duration
	}{
		{"9s", "9s", false, 0},
		{"one-ns-below", "9999999999ns", false, 0},
		{"10s", "10s", true, 10 * time.Second},
		{"one-ns-above", "10000000001ns", true, 10*time.Second + 1},
		{"15ms-typo", "15ms", false, 0},
		{"zero", "0s", false, 0},
		{"negative", "-1s", false, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg, err := load(t, withListInterval(c.value))
			if c.ok {
				if err != nil {
					t.Fatalf("Load: %v", err)
				}
				if got := cfg.Clusters[0].Services[0].ListInterval; got != c.want {
					t.Fatalf("ListInterval = %v, want %v", got, c.want)
				}
				return
			}
			want := "invalid configuration: clusters[0].services[0].list_interval: must be at least 10s"
			if !errors.Is(err, config.ErrInvalidConfig) || err.Error() != want {
				t.Fatalf("err = %v, want %q", err, want)
			}
		})
	}
}

func TestLoad_ReconcileIntervalAroundTheMinimum_RejectsOnlyBelowSixtySeconds(t *testing.T) {
	// Catches: a bound moved by one, the old "must be positive" check kept (59s accepted), the
	// listing bound (10s) used here by mistake, and a limit that is off by a nanosecond.
	cases := []struct {
		name  string
		value string
		ok    bool
		want  time.Duration
	}{
		{"10s-is-the-listing-bound", "10s", false, 0},
		{"59s", "59s", false, 0},
		{"one-ns-below", "59999999999ns", false, 0},
		{"60s", "60s", true, 60 * time.Second},
		{"one-ns-above", "60000000001ns", true, 60*time.Second + 1},
		{"zero", "0s", false, 0},
		{"negative", "-1s", false, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg, err := load(t, withReconcileInterval(c.value))
			if c.ok {
				if err != nil {
					t.Fatalf("Load: %v", err)
				}
				if got := cfg.Clusters[0].ReconcileInterval; got != c.want {
					t.Fatalf("ReconcileInterval = %v, want %v", got, c.want)
				}
				return
			}
			want := "invalid configuration: clusters[0].reconcile_interval: must be at least 60s"
			if !errors.Is(err, config.ErrInvalidConfig) || err.Error() != want {
				t.Fatalf("err = %v, want %q", err, want)
			}
		})
	}
}

func TestLoad_IntervalsNotSet_AcceptTheDefaults(t *testing.T) {
	// Catches: a new bound above a default, which would reject the minimal configuration.
	if _, err := load(t, baseYAML); err != nil {
		t.Fatalf("Load: %v", err)
	}
}

func TestLoad_DataAndStateDirsOverlapping_AreRejected(t *testing.T) {
	// Catches: a state_dir that equals, contains or lies inside the data_dir (the retention of the
	// buffer could reach the state or the lock file), a check that works in one direction only, and
	// a path that is compared as text without cleaning.
	cases := []struct{ name, data, state string }{
		{"equal", "/srv/x", "/srv/x"},
		{"equal-with-trailing-slash", "/srv/x/", "/srv/x"},
		{"state-inside-data", "/srv/data", "/srv/data/state"},
		{"data-inside-state", "/srv/state/data", "/srv/state"},
		{"dot-dot-hides-the-overlap", "/srv/data", "/srv/other/../data/state"},
		{"root-contains-everything", "/", "/state"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := load(t, withDirs(c.data, c.state))
			if !errors.Is(err, config.ErrInvalidConfig) {
				t.Fatalf("err = %v, want ErrInvalidConfig", err)
			}
			if want := "invalid configuration: " + overlapMessage; err.Error() != want {
				t.Fatalf("err = %q, want %q", err.Error(), want)
			}
		})
	}
}

func TestLoad_DataAndStateDirsApart_AreAccepted(t *testing.T) {
	// Catches: a prefix test on the text (/data and /data2 are siblings, not nested), and a check
	// that rejects every pair below a common parent.
	cases := []struct{ name, data, state string }{
		{"siblings", "/srv/data", "/srv/state"},
		{"sibling-with-prefix-name", "/data", "/data2"},
		{"sibling-with-prefix-name-reversed", "/data2", "/data"},
		{"common-parent", "/srv/x/data", "/srv/x/state"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := mustLoad(t, withDirs(c.data, c.state))
			if cfg.DataDir != c.data || cfg.StateDir != c.state {
				t.Fatalf("dirs = %q, %q, want %q, %q", cfg.DataDir, cfg.StateDir, c.data, c.state)
			}
		})
	}
}

func TestLoad_RelativeDirs_ReportOnlyTheAbsolutePathProblem(t *testing.T) {
	// Catches: the overlap check running on relative paths (equal text "data" and "data" would
	// report a second, misleading error) instead of leaving them to the absolute-path check.
	_, err := load(t, withDirs("data", "data"))
	if !errors.Is(err, config.ErrInvalidConfig) {
		t.Fatalf("err = %v, want ErrInvalidConfig", err)
	}
	if strings.Contains(err.Error(), overlapMessage) {
		t.Fatalf("err = %q, it must not report an overlap for relative paths", err.Error())
	}
	for _, field := range []string{"data_dir: must be an absolute path", "state_dir: must be an absolute path"} {
		if !strings.Contains(err.Error(), field) {
			t.Fatalf("err = %q, want it to contain %q", err.Error(), field)
		}
	}
}
