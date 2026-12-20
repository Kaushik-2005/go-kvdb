package storage

import (
	"errors"

	"go-kvdb/internal/storage/wal"
)

// ReplicatedOptions supplies trusted expected identities, explicit local
// limits, and one borrowed budget shared by all storage components.
type ReplicatedOptions struct {
	DatabaseID [16]byte
	NodeID     uint64
	Writer     wal.RaftWriterOptions
}

func validateReplicatedOptions(opts ReplicatedOptions) error {
	if opts.DatabaseID == ([16]byte{}) || opts.NodeID == 0 {
		return ErrInvalidOptions
	}

	// Mirror the consuming writer's representability requirements without
	// reserving its buffers before journal scanning has finished.
	w := opts.Writer
	maxInt := uint64(^uint(0) >> 1)
	if w.Budget == nil ||
		w.SegmentTarget < wal.MinRaftSegmentTarget ||
		w.SegmentTarget > uint64(1<<63-1) ||
		w.MaxSegments == 0 || w.MaxSegments > maxInt ||
		w.MaxJournalBytes < wal.RaftFileHeaderSize ||
		w.MaxLogicalEntries == 0 || w.MaxLogicalEntries > maxInt/8 ||
		w.MaxDirectoryEntries == 0 || w.MaxDirectoryEntries > maxInt ||
		w.MaxTemporaryArtifacts == 0 {
		return errors.Join(ErrInvalidOptions, wal.ErrInvalidRaftWriterOptions)
	}
	return nil
}
