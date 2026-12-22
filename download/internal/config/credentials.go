package config

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
)

const redacted = "[redacted]"

// Credentials holds the CUCM login of one cluster. Every way of printing or serialising it
// yields a redacted placeholder, so a stray log statement cannot leak the password.
type Credentials struct {
	username string
	password string
}

// Username returns the login name.
func (c Credentials) Username() string { return c.username }

// Password returns the password.
func (c Credentials) Password() string { return c.password }

// String returns the redacted placeholder.
func (Credentials) String() string { return redacted }

// GoString returns the redacted placeholder.
func (Credentials) GoString() string { return redacted }

// Format writes the redacted placeholder for every verb, so that even %x and %+v print nothing
// of the fields.
func (Credentials) Format(state fmt.State, _ rune) {
	// fmt.Formatter has no error result, and a failing writer is already reported by fmt.
	_, _ = io.WriteString(state, redacted)
}

// MarshalJSON returns the redacted placeholder as a JSON string.
func (Credentials) MarshalJSON() ([]byte, error) { return json.Marshal(redacted) }

// MarshalText returns the redacted placeholder.
func (Credentials) MarshalText() ([]byte, error) { return []byte(redacted), nil }

// LogValue returns the redacted placeholder for log/slog.
func (Credentials) LogValue() slog.Value { return slog.StringValue(redacted) }
