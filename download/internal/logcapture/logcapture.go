// Package logcapture is a slog handler for tests. It keeps every record in memory, so that a test
// can assert on messages and attributes. It is test support and holds no production logic.
package logcapture

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// Record is one captured log record with its attributes flattened to a map. Attributes added with
// With are included.
type Record struct {
	Time  time.Time
	Level slog.Level
	Msg   string
	Attrs map[string]any
}

// Capture collects records from every logger derived from Logger.
type Capture struct {
	mu      sync.Mutex
	records []Record
}

// New returns an empty capture.
func New() *Capture { return &Capture{} }

// Logger returns a logger that writes into the capture at every level.
func (c *Capture) Logger() *slog.Logger { return slog.New(&handler{capture: c}) }

// Records returns a copy of all records in order.
func (c *Capture) Records() []Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Record(nil), c.records...)
}

// Find returns the records with the given message.
func (c *Capture) Find(msg string) []Record {
	var found []Record
	for _, record := range c.Records() {
		if record.Msg == msg {
			found = append(found, record)
		}
	}
	return found
}

// AtLevel returns the records of one level.
func (c *Capture) AtLevel(level slog.Level) []Record {
	var found []Record
	for _, record := range c.Records() {
		if record.Level == level {
			found = append(found, record)
		}
	}
	return found
}

type handler struct {
	capture *Capture
	attrs   []slog.Attr
}

func (h *handler) Enabled(context.Context, slog.Level) bool { return true }

func (h *handler) Handle(_ context.Context, r slog.Record) error {
	record := Record{Time: r.Time, Level: r.Level, Msg: r.Message, Attrs: map[string]any{}}
	for _, attr := range h.attrs {
		record.Attrs[attr.Key] = attr.Value.Resolve().Any()
	}
	r.Attrs(func(attr slog.Attr) bool {
		record.Attrs[attr.Key] = attr.Value.Resolve().Any()
		return true
	})
	h.capture.mu.Lock()
	defer h.capture.mu.Unlock()
	h.capture.records = append(h.capture.records, record)
	return nil
}

func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	merged := append(append([]slog.Attr(nil), h.attrs...), attrs...)
	return &handler{capture: h.capture, attrs: merged}
}

// WithGroup panics: the records keep their attributes flat, and a group would be dropped without a
// word. A test that needs groups has to extend this handler first.
func (h *handler) WithGroup(string) slog.Handler { panic("logcapture: groups are not supported") }
