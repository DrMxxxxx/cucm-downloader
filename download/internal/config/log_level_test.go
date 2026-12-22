package config_test

import (
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

const logLevelError = "invalid configuration: log_level: must be debug, info, warn or error"

func TestLoad_LogLevelWord_MapsToTheSlogLevel(t *testing.T) {
	// Catches: a word mapped to the wrong level (warn and error swapped), and a word that is
	// missing from the table. The expected numbers are the slog levels: -4, 0, 4 and 8.
	cases := []struct {
		word string
		want slog.Level
	}{
		{"debug", slog.Level(-4)},
		{"info", slog.Level(0)},
		{"warn", slog.Level(4)},
		{"error", slog.Level(8)},
	}
	for _, c := range cases {
		t.Run(c.word, func(t *testing.T) {
			cfg := mustLoad(t, baseYAML+"log_level: "+c.word+"\n")
			if cfg.LogLevel != c.want {
				t.Fatalf("LogLevel = %d, want %d", cfg.LogLevel, c.want)
			}
		})
	}
}

func TestLoad_LogLevelAbsent_DefaultsToInfo(t *testing.T) {
	// Catches: a missing default (nil pointer) and a default other than info.
	cfg := mustLoad(t, baseYAML)
	if cfg.LogLevel != slog.LevelInfo {
		t.Fatalf("LogLevel = %d, want %d (info)", cfg.LogLevel, slog.LevelInfo)
	}
}

func TestLoad_LogLevelNull_BehavesLikeAnAbsentKey(t *testing.T) {
	// Catches: a null log_level that is rejected or read as a level. The other defaulted keys with a
	// pointer to a duration treat null as absent (buffer_max_age is the comparison); integer keys
	// reject null with "must be a whole number", which a text key never does.
	for _, spelling := range []string{"log_level:\n", "log_level: null\n", "log_level: ~\n"} {
		t.Run(strings.TrimSpace(spelling), func(t *testing.T) {
			cfg := mustLoad(t, baseYAML+spelling)
			if cfg.LogLevel != slog.LevelInfo {
				t.Fatalf("LogLevel = %d, want %d (info)", cfg.LogLevel, slog.LevelInfo)
			}
		})
	}
	absent := mustLoad(t, baseYAML)
	null := mustLoad(t, strings.Replace(baseYAML, "publisher: cucm1.example.test", "publisher: cucm1.example.test\n    buffer_max_age:", 1))
	if null.Clusters[0].BufferMaxAge != absent.Clusters[0].BufferMaxAge {
		t.Fatalf("null buffer_max_age = %v, absent = %v: null is not treated like absent",
			null.Clusters[0].BufferMaxAge, absent.Clusters[0].BufferMaxAge)
	}
}

func TestLoad_LogLevelOtherSpelling_IsRejectedAtTheBoundary(t *testing.T) {
	// Catches: slog.Level.UnmarshalText being used (it takes DEBUG, Info and INFO+2), an empty
	// string treated as the default, and a lenient trim of blanks. The task allows exactly the four
	// lower-case words.
	cases := []struct{ name, line string }{
		{"empty-string", `log_level: ""`},
		{"upper-case", "log_level: DEBUG"},
		{"capitalised", "log_level: Info"},
		{"upper-warn", "log_level: WARN"},
		{"verbose", "log_level: verbose"},
		{"warning", "log_level: warning"},
		{"offset", `log_level: "INFO+2"`},
		{"lower-offset", `log_level: "info+2"`},
		{"trailing-blank", `log_level: "info "`},
		{"leading-blank", `log_level: " info"`},
		{"number", "log_level: 4"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := load(t, baseYAML+c.line+"\n")
			if !errors.Is(err, config.ErrInvalidConfig) {
				t.Fatalf("err = %v, want ErrInvalidConfig", err)
			}
			if err.Error() != logLevelError {
				t.Fatalf("err = %q, want %q", err.Error(), logLevelError)
			}
		})
	}
}

func TestLoad_LogLevelRejected_NeverEchoesTheValue(t *testing.T) {
	// Catches: an error text that repeats the value of the file (the file may hold a mistyped secret).
	_, err := load(t, baseYAML+"log_level: "+secret+"\n")
	if err == nil || err.Error() != logLevelError {
		t.Fatalf("err = %v, want %q", err, logLevelError)
	}
}

func TestLoad_LiveReaderConfirmedStillSet_IsAnUnknownKey(t *testing.T) {
	// Catches: the removed key being accepted again or ignored silently, and an error that does not
	// name the path. The path format is the one of the other unknown keys (retention_days).
	for _, value := range []string{"true", "false"} {
		t.Run(value, func(t *testing.T) {
			yaml := strings.Replace(baseYAML, "publisher: cucm1.example.test",
				"publisher: cucm1.example.test\n    live_reader_confirmed: "+value, 1)
			_, err := load(t, yaml)
			if !errors.Is(err, config.ErrInvalidConfig) {
				t.Fatalf("err = %v, want ErrInvalidConfig", err)
			}
			want := "invalid configuration: clusters[0].live_reader_confirmed: unknown key"
			if err.Error() != want {
				t.Fatalf("err = %q, want %q", err.Error(), want)
			}
		})
	}
}
