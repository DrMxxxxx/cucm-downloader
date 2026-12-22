package config_test

import (
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

func TestMaxAgesFor_KnownUnknownAndNil(t *testing.T) {
	// Catches: the default returned for a known cluster, a missing fallback for an unknown one, and
	// a panic on a nil map.
	ages := config.MaxAges{Default: time.Hour, PerCluster: map[string]time.Duration{"a": time.Minute}}
	if got := ages.For("a"); got != time.Minute {
		t.Fatalf("known = %v", got)
	}
	if got := ages.For("b"); got != time.Hour {
		t.Fatalf("unknown = %v", got)
	}
	if got := (config.MaxAges{Default: 2 * time.Hour}).For("a"); got != 2*time.Hour {
		t.Fatalf("nil map = %v", got)
	}
}

func TestConfigMaxAges_LoadedClusters_PerClusterValuesAndDefaults(t *testing.T) {
	// Catches: the two ages swapped, an explicit value replaced by the default, and wrong fallback
	// values (30 minutes buffer, 24 hours live).
	cfg := mustLoad(t, `data_dir: /data
state_dir: /state
clusters:
  - name: cucm1
    publisher: cucm1.example.test
    buffer_max_age: 45m
    live_max_age: 6h
    services:
      - name: SDL
        list_interval: 60s
        priority: 1
  - name: cucm2
    publisher: cucm2.example.test
    services:
      - name: SDL
        list_interval: 60s
        priority: 1
`)
	buffer, live := cfg.BufferMaxAges(), cfg.LiveMaxAges()
	checks := []struct {
		what      string
		got, want time.Duration
	}{
		{"buffer cucm1", buffer.For("cucm1"), 45 * time.Minute},
		{"buffer cucm2", buffer.For("cucm2"), 30 * time.Minute},
		{"buffer removed", buffer.For("gone"), 30 * time.Minute},
		{"live cucm1", live.For("cucm1"), 6 * time.Hour},
		{"live cucm2", live.For("cucm2"), 24 * time.Hour},
		{"live removed", live.For("gone"), 24 * time.Hour},
	}
	for _, check := range checks {
		if check.got != check.want {
			t.Errorf("%s = %v, want %v", check.what, check.got, check.want)
		}
	}
}
