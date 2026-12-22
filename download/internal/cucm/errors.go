package cucm

import (
	"errors"
	"fmt"
)

// The errors of the package. Every error a Client returns wraps one of them, except a cancelled
// context, which is returned as the context's own error. Use errors.Is.
var (
	// ErrAuth reports a rejected login or a missing right (role) of the CUCM user.
	ErrAuth = errors.New("cucm: access rejected")
	// ErrThrottled reports HTTP 503 or a throttling SOAP fault.
	ErrThrottled = errors.New("cucm: throttled")
	// ErrUnavailable reports a network failure, a timeout, a stalled transfer, or a node whose
	// services are not ready yet, such as HTTP 404 without a SOAP fault while the node starts.
	ErrUnavailable = errors.New("cucm: unavailable")
	// ErrFileGone reports that the file no longer exists on the node.
	ErrFileGone = errors.New("cucm: file gone")
	// ErrTooLarge reports a response above its size limit.
	ErrTooLarge = errors.New("cucm: response too large")
	// ErrProtocol reports a response that does not match what is expected.
	ErrProtocol = errors.New("cucm: unexpected response")
)

// failCause is fail for a detail that is an error: the text is the same, but errors.Is and
// errors.As reach the cause as well as kind. Use it for parse, envelope and charset causes only. A
// network error must not use it, since a request timeout must not look like the caller's own
// context.DeadlineExceeded.
func failCause(kind error, operation string, cause error) error {
	return fmt.Errorf("%w: %s: %w", kind, operation, cause)
}

// fail wraps kind with the operation and a detail. The detail must not hold credentials.
func fail(kind error, operation, detail string) error {
	return fmt.Errorf("%w: %s: %s", kind, operation, detail)
}
