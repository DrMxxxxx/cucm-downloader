//go:build !linux

package spool

import (
	"errors"
	"fmt"
)

// FreeBytes is not available off Linux.
//
// It always returns an error that wraps errors.ErrUnsupported.
func (s *Spool) FreeBytes() (uint64, error) {
	return 0, fmt.Errorf("spool: free bytes of %s: %w", s.root, errors.ErrUnsupported)
}
