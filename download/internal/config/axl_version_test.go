package config_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

func TestLoad_AXLVersionKey_IsRejectedAsUnknownAndTheErrorNamesTheKey(t *testing.T) {
	// Catches: an old config file that still carries axl_version and is accepted silently (the
	// key is removed, so the operator must learn that it has no effect), an error that names the
	// wrong field path, and one that repeats the value of the key. The value 15.0 is the one the
	// old files carried.
	cases := map[string]string{
		"quoted-value":   "\n    axl_version: \"15.0\"",
		"unquoted-value": "\n    axl_version: 15.0",
		"empty-value":    "\n    axl_version: \"\"",
	}
	for name, extra := range cases {
		t.Run(name, func(t *testing.T) {
			yaml := strings.Replace(baseYAML, "publisher: cucm1.example.test", "publisher: cucm1.example.test"+extra, 1)
			_, err := load(t, yaml)
			if !errors.Is(err, config.ErrInvalidConfig) {
				t.Fatalf("err = %v, want ErrInvalidConfig", err)
			}
			if !strings.Contains(err.Error(), "clusters[0].axl_version: unknown key") {
				t.Fatalf("err = %q, want it to name clusters[0].axl_version as an unknown key", err.Error())
			}
			if strings.Contains(err.Error(), "15.0") {
				t.Fatalf("the error repeats the value of the key: %q", err.Error())
			}
		})
	}
}

func TestLoad_ClusterWithoutAXLVersion_IsAccepted(t *testing.T) {
	// Catches: a validation that still requires axl_version (the key is gone), so that no new
	// config file could load.
	cfg := mustLoad(t, baseYAML)
	if len(cfg.Clusters) != 1 || cfg.Clusters[0].Publisher != "cucm1.example.test" {
		t.Fatalf("clusters = %+v", cfg.Clusters)
	}
}
