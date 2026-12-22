// Package errkind classifies the errors of the download path, so that every consumer sorts an
// error the same way.
package errkind

import (
	"errors"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

// Kind is the class of an error.
type Kind int

// The kinds, in the order Of checks them.
const (
	// Auth: CUCM rejected the credentials.
	Auth Kind = iota
	// NodeFault: the node throttles or is unavailable.
	NodeFault
	// BufferUnwritable: the local buffer cannot be written.
	BufferUnwritable
	// FileGone: the file no longer exists on the node.
	FileGone
	// TooLarge: the file or its content exceeds the size limit.
	TooLarge
	// Corrupt: the source file is corrupt.
	Corrupt
	// SizeMismatch: the size of the source differs from the one announced.
	SizeMismatch
	// InvalidName: the file reference is not valid.
	InvalidName
	// Protocol: CUCM answered in an unexpected way.
	Protocol
	// Other: anything else, including nil.
	Other
)

// Of returns the kind of err. When err wraps several sentinels, the first kind in declaration
// order wins, so an authentication failure outranks everything else. A nil err gives Other.
// The kinds are mutually exclusive for every error the download path produces; the order only
// decides for an error that wraps several sentinels, which no current code does.
func Of(err error) Kind {
	switch {
	case errors.Is(err, cucm.ErrAuth):
		return Auth
	case errors.Is(err, cucm.ErrThrottled), errors.Is(err, cucm.ErrUnavailable):
		return NodeFault
	case errors.Is(err, spool.ErrNotWritable):
		return BufferUnwritable
	case errors.Is(err, cucm.ErrFileGone):
		return FileGone
	case errors.Is(err, cucm.ErrTooLarge), errors.Is(err, spool.ErrTooLarge):
		return TooLarge
	case errors.Is(err, spool.ErrCorrupt):
		return Corrupt
	case errors.Is(err, spool.ErrSizeMismatch):
		return SizeMismatch
	case errors.Is(err, spool.ErrInvalidName):
		return InvalidName
	case errors.Is(err, cucm.ErrProtocol):
		return Protocol
	default:
		return Other
	}
}

// BelongsToFile reports whether err is a fault of one file, so that the other files of the node
// can still be fetched. It is true for FileGone, TooLarge, Corrupt, SizeMismatch, InvalidName and
// Protocol.
func BelongsToFile(err error) bool {
	switch Of(err) {
	case FileGone, TooLarge, Corrupt, SizeMismatch, InvalidName, Protocol:
		return true
	default:
		return false
	}
}
