package logcapture_test

import (
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/logcapture"
)

func TestWithGroup_Called_PanicsWithTheUnsupportedText(t *testing.T) {
	// Catches: a handler that silently flattens a group, so that a test asserts on attributes whose
	// group name is lost.
	logger := logcapture.New().Logger()
	defer func() {
		got := recover()
		if got != "logcapture: groups are not supported" {
			t.Fatalf("panic value = %v, want %q", got, "logcapture: groups are not supported")
		}
	}()
	logger.WithGroup("g")
	t.Fatal("WithGroup returned without a panic")
}
