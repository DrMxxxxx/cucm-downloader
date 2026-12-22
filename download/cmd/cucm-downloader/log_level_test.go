package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

// loggedMessages logs one record at every level and returns the messages that reached the output.
func loggedMessages(t *testing.T, level slog.Level) []string {
	t.Helper()
	var out bytes.Buffer
	log := newLogger(&out, level)
	log.Debug("d")
	log.Info("i")
	log.Warn("w")
	log.Error("e")
	var messages []string
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if line == "" {
			continue
		}
		var record struct {
			Msg   string `json:"msg"`
			Level string `json:"level"`
		}
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line is not JSON: %v\n%s", err, line)
		}
		messages = append(messages, record.Level+":"+record.Msg)
	}
	return messages
}

func TestNewLogger_Level_FiltersBelowAndKeepsFromTheLevelUp(t *testing.T) {
	// Catches: a logger that ignores the level (the old nil options show Info and up at every
	// level), a Debug record shown above debug, an Info record kept at warn, and a Warn record lost
	// at warn. Worked by hand: a record is kept when its level is at or above the logger level.
	cases := []struct {
		name  string
		level slog.Level
		want  []string
	}{
		{"debug-keeps-all", slog.LevelDebug, []string{"DEBUG:d", "INFO:i", "WARN:w", "ERROR:e"}},
		{"info-drops-debug", slog.LevelInfo, []string{"INFO:i", "WARN:w", "ERROR:e"}},
		{"warn-drops-info", slog.LevelWarn, []string{"WARN:w", "ERROR:e"}},
		{"error-keeps-error-only", slog.LevelError, []string{"ERROR:e"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := loggedMessages(t, c.level)
			if strings.Join(got, ",") != strings.Join(c.want, ",") {
				t.Fatalf("records = %v, want %v", got, c.want)
			}
		})
	}
}

func TestRun_Usage_MarksCaptureAsExperimental(t *testing.T) {
	// Catches: the usage text that presents capture as a finished command. The line that describes
	// capture must carry the word, and no other line may.
	code, _, stderr := execute()
	if code != exitUsage {
		t.Fatalf("code = %d, want %d", code, exitUsage)
	}
	if !strings.Contains(stderr, "\n       capture (experimental) needs --from <time> --to <time>") {
		t.Fatalf("the usage text does not mark capture as experimental:\n%s", stderr)
	}
	if strings.Count(stderr, "experimental") != 1 {
		t.Fatalf("\"experimental\" must appear once, for capture only:\n%s", stderr)
	}
}
