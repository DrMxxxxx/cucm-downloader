package retention

import (
	"context"
	"errors"
	"fmt"
)

// ErrVolumeUnverified reports that the data volume cannot be shown to be the one the state
// database belongs to. Without this proof an empty volume would make every stored row look read by
// the Agent, so the caller must neither sweep nor evict and must pause downloads.
var ErrVolumeUnverified = errors.New("data volume not verified")

// verifyVolume compares the marker file on the volume with the identity in the state database.
//
// Without a match, a database that holds stored files is a mismatch. Otherwise nothing can be lost,
// so the marker is created if it is missing and recorded in the database. That covers a fresh
// installation.
//
// It returns an error wrapping ErrVolumeUnverified on a mismatch and also if the check itself
// fails, because an unchecked volume is not a verified one.
func (s *Sweeper) verifyVolume(ctx context.Context) error {
	onVolume, err := s.files.ReadVolumeID()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrVolumeUnverified, err)
	}
	recorded, err := s.store.VolumeID(ctx)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrVolumeUnverified, err)
	}
	if onVolume != "" && onVolume == recorded {
		return nil
	}
	holds, err := s.store.HoldsFiles(ctx)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrVolumeUnverified, err)
	}
	if holds {
		return fmt.Errorf("%w: the database expects files, but the volume marker is %s. "+
			"Downloads are paused and nothing is swept or evicted. Recovery: %s",
			ErrVolumeUnverified, describeMarker(onVolume), recovery(recorded))
	}
	return s.adoptVolume(ctx, onVolume)
}

func recovery(recorded string) string {
	const replaced = "if the volume was replaced or emptied on purpose, stop the service, " +
		"delete the state database and start again"
	if recorded == "" {
		return replaced
	}
	return fmt.Sprintf("if this is the original volume, write the id %q into the file .volume-id "+
		"in the data directory; %s", recorded, replaced)
}

// adoptVolume records the identity of a volume that holds nothing of this database yet. It creates
// the marker first if the volume has none.
func (s *Sweeper) adoptVolume(ctx context.Context, onVolume string) error {
	if onVolume == "" {
		created, err := s.files.CreateVolumeID()
		if err != nil {
			return fmt.Errorf("%w: %w", ErrVolumeUnverified, err)
		}
		onVolume = created
	}
	if err := s.store.SetVolumeID(ctx, onVolume); err != nil {
		return fmt.Errorf("%w: %w", ErrVolumeUnverified, err)
	}
	return nil
}

func describeMarker(onVolume string) string {
	if onVolume == "" {
		return "missing"
	}
	return fmt.Sprintf("different (%q)", onVolume)
}
