package config_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

// withLiveAge puts a live_max_age line into the cluster of baseYAML.
func withLiveAge(value string) string {
	return strings.Replace(baseYAML, `publisher: cucm1.example.test`, "publisher: cucm1.example.test\n    live_max_age: "+value, 1)
}

// withLiveInclude puts a live_include list into the service of baseYAML.
func withLiveInclude(patterns string) string {
	return strings.Replace(baseYAML, "priority: 1", "priority: 1\n        live_include: "+patterns, 1)
}

func TestLoad_LiveMaxAgeNotSet_DefaultsTo24Hours(t *testing.T) {
	// The default is 24 hours, independent of buffer_max_age. Catches: a default that is the
	// buffer age (30 minutes), a zero (every live file would expire at once), and a constant that
	// differs from the default that Load applies.
	cfg := mustLoad(t, baseYAML)
	if got := cfg.Clusters[0].LiveMaxAge; got != 24*time.Hour {
		t.Fatalf("LiveMaxAge = %v, want 24h", got)
	}
	if got := cfg.LiveMaxAges().For("gone"); got != 24*time.Hour {
		t.Fatalf("LiveMaxAges().For(gone) = %v, want 24h", got)
	}
}

func TestLoad_LiveMaxAge_IsPerClusterAndIndependentOfTheBufferAge(t *testing.T) {
	// Catches: a value that applies to all clusters, a default that leaks into a cluster that sets
	// the key, and live_max_age that is mixed up with buffer_max_age.
	yaml := withLiveAge("36h") + `  - name: cucm2
    publisher: other.example.test
    buffer_max_age: 5m
    live_max_age: 90m
    services:
      - name: SDL
        list_interval: 60s
        priority: 1
  - name: cucm3
    publisher: third.example.test
    services:
      - name: SDL
        list_interval: 60s
        priority: 1
`
	cfg := mustLoad(t, yaml)
	got := []time.Duration{cfg.Clusters[0].LiveMaxAge, cfg.Clusters[1].LiveMaxAge, cfg.Clusters[2].LiveMaxAge}
	want := []time.Duration{36 * time.Hour, 90 * time.Minute, 24 * time.Hour}
	if got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("LiveMaxAge per cluster = %v, want %v", got, want)
	}
	if cfg.Clusters[1].BufferMaxAge != 5*time.Minute || cfg.Clusters[0].BufferMaxAge != 30*time.Minute {
		t.Fatalf("BufferMaxAge = %v and %v, want 30m and 5m", cfg.Clusters[0].BufferMaxAge, cfg.Clusters[1].BufferMaxAge)
	}
}

func TestLoad_LiveMaxAgeOfOneNanosecond_IsTheSmallestAcceptedValue(t *testing.T) {
	// n: 1ns is positive. Catches: a check "at least a second" or ">= 1m" that nobody specified.
	if got := mustLoad(t, withLiveAge("1ns")).Clusters[0].LiveMaxAge; got != time.Nanosecond {
		t.Fatalf("LiveMaxAge = %v, want 1ns", got)
	}
}

func TestLoad_InvalidLiveMaxAge_IsRejectedByFieldPath(t *testing.T) {
	// A positive duration is required (rejected otherwise). Catches: a zero or negative value
	// that is accepted (the sweep would remove every live file at once), a bare number, text, and an
	// error that names no field.
	cases := []struct {
		name  string
		value string
		want  string
	}{
		{"zero", "0s", "clusters[0].live_max_age: must be positive"},
		{"negative", "-1h", "clusters[0].live_max_age: must be positive"},
		{"negative-nanosecond", "-1ns", "clusters[0].live_max_age: must be positive"},
		{"without-unit", "24", "clusters[0].live_max_age: must be a duration such as 60s"},
		{"text", "forever", "clusters[0].live_max_age: must be a duration such as 60s"},
		{"secret-looking-text", secret, "clusters[0].live_max_age: must be a duration such as 60s"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := load(t, withLiveAge(c.value))
			if !errors.Is(err, config.ErrInvalidConfig) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want ErrInvalidConfig containing %q", err, c.want)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("the error repeats a value from the file: %q", err.Error())
			}
		})
	}
}

func TestLoad_LiveIncludeThatSelectsSDLFiles_IsRejected(t *testing.T) {
	// A pattern that matches an SDL sample name, closed, plain or active, or that starts with
	// "sdl", would put SDL files into the live mode. Catches: a guard that checks the closed samples
	// only (the active .gzo sample), one that is case-sensitive on the prefix, one that looks at the
	// pattern text only (a wildcard matches), and one that is missing.
	cases := []struct {
		name    string
		pattern string
	}{
		{"prefix", `"SDL*"`},
		{"prefix-lower-case", `"sdl*"`},
		{"prefix-mixed-case", `"Sdl*"`},
		{"everything", `"*"`},
		{"closed-name", `"SDL001_100_000001.txt.gz"`},
		{"active-name", `"SDL001_100_000001.txt.gzo"`},
		{"active-suffix-wildcard", `"*.gzo"`},
		{"closed-suffix-wildcard", `"*.gz"`},
		{"plain-suffix-wildcard", `"*.txt"`},
		{"question-mark", `"?DL*"`},
		{"character-class", `"[sS][dD][lL]*"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := load(t, withLiveInclude("["+c.pattern+"]"))
			if !errors.Is(err, config.ErrInvalidConfig) || !strings.Contains(err.Error(), "live_include[") ||
				!strings.Contains(err.Error(), "must not select SDL files") {
				t.Fatalf("err = %v, want ErrInvalidConfig with 'must not select SDL files'", err)
			}
		})
	}
}

func TestLoad_LiveIncludeSecondPattern_IsNamedByItsIndex(t *testing.T) {
	// Catches: an error that names index 0 for a problem in index 1.
	_, err := load(t, withLiveInclude(`["calllogs_*", "SDL*"]`))
	if !errors.Is(err, config.ErrInvalidConfig) || !strings.Contains(err.Error(), "clusters[0].services[0].live_include[1]: must not select SDL files") {
		t.Fatalf("err = %v", err)
	}
}

func TestLoad_LiveIncludeForCallLogsAndCatalina_IsAccepted(t *testing.T) {
	// The patterns of the sample configuration. Catches: a guard that is too wide and rejects the
	// whole point of the feature, including "calllogs_*" (which also matches the closed .gz, a
	// runtime rule of Classify, not a Load rejection).
	cases := [][]string{{"calllogs_*"}, {"catalina.out"}, {"calllogs_*.gzo"}, {"*.out"}, {"calllogs_*", "catalina.out"}, {"c*"}}
	for _, patterns := range cases {
		t.Run(strings.Join(patterns, ","), func(t *testing.T) {
			quoted := make([]string, len(patterns))
			for index, pattern := range patterns {
				quoted[index] = `"` + pattern + `"`
			}
			cfg := mustLoad(t, withLiveInclude("["+strings.Join(quoted, ", ")+"]"))
			if got := cfg.Clusters[0].Services[0].LiveInclude; strings.Join(got, ",") != strings.Join(patterns, ",") {
				t.Fatalf("LiveInclude = %v, want %v", got, patterns)
			}
		})
	}
}

func TestLoad_SDLExcludeRulesAfterTheChange_StayAsTheyWere(t *testing.T) {
	// The exclude guard shares code with the new one. Catches: a regression where "*.gzo" no longer
	// passes as an exclude, or where an exclude that matches the closed SDL sample is accepted.
	if _, err := load(t, strings.Replace(baseYAML, "priority: 1", "priority: 1\n        exclude: [\"*.gzo\"]", 1)); err != nil {
		t.Fatalf("exclude *.gzo: %v", err)
	}
	_, err := load(t, strings.Replace(baseYAML, "priority: 1", "priority: 1\n        exclude: [\"*.gz\"]", 1))
	if !errors.Is(err, config.ErrInvalidConfig) || !strings.Contains(err.Error(), "must not exclude SDL files") {
		t.Fatalf("exclude *.gz: err = %v", err)
	}
}

func TestIsSDLFamily_AnyNameStartingWithSDLInAnyCaseAndAnySuffix(t *testing.T) {
	// Decision 6. Catches: a family check that is IsSDLName (which lets .gzo through), one that is
	// case-sensitive, and one that matches in the middle of a name.
	cases := map[string]bool{
		"SDL001_100_000001.txt.gz":  true,
		"SDL001_100_000001.txt":     true,
		"SDL001_100_000001.txt.gzo": true,
		"sdl001.txt":                true,
		"Sdl":                       true,
		"sdl":                       true,
		"SDLfoo":                    true,
		"SD":                        false,
		"xSDL001":                   false,
		" SDL001":                   false,
		"calllogs_00000001.txt.gzo": false,
		"catalina.out":              false,
		"":                          false,
	}
	for name, want := range cases {
		if got := config.IsSDLFamily(name); got != want {
			t.Errorf("IsSDLFamily(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestIsSDLName_KeepsItsMeaningAndStillLetsTheActiveFileThrough(t *testing.T) {
	// Excludes still use IsSDLName (decision 6). Catches: the old function that was changed into the
	// new one.
	cases := map[string]bool{
		"SDL001_100_000001.txt.gz":  true,
		"sdl001.txt":                true,
		"SDL001_100_000001.txt.gzo": false,
		"SDL*.gzo":                  false,
		"calllogs_1.txt.gz":         false,
	}
	for name, want := range cases {
		if got := config.IsSDLName(name); got != want {
			t.Errorf("IsSDLName(%q) = %v, want %v", name, got, want)
		}
	}
}
