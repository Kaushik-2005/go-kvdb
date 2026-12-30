package storage

import (
	"errors"

	"go-kvdb/internal/storage/snapshot"
	"go-kvdb/internal/storage/wal"
)

// ReplicatedSnapshotOptions explicitly enables snapshot recovery. Expected
// identity and membership come from trusted configuration, not snapshot files.
// The caller must not mutate configuration during a constructor call.
type ReplicatedSnapshotOptions struct {
	// EnableCompaction opts into checkpoint generations and InstallSnapshot
	// staging artifacts. Disabled readers reject the new namespace.
	EnableCompaction      bool
	ProfileID             uint32
	Members               [3]uint64
	MaxPublishedSnapshots uint64
}

// ReplicatedOptions supplies trusted expected identities, explicit local
// limits, and one borrowed budget shared by all storage components.
type ReplicatedOptions struct {
	DatabaseID [16]byte
	NodeID     uint64
	Writer     wal.RaftWriterOptions

	// Snapshots nil preserves legacy recovery and rejects snapshot artifacts.
	Snapshots *ReplicatedSnapshotOptions
}

func copyReplicatedOptions(opts ReplicatedOptions) ReplicatedOptions {
	if opts.Snapshots != nil {
		copied := *opts.Snapshots
		opts.Snapshots = &copied
	}
	return opts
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
	if configured := opts.Snapshots; configured != nil {
		if configured.EnableCompaction && (configured.MaxPublishedSnapshots < 2 || w.MaxTemporaryArtifacts < 2) {
			return ErrInvalidOptions
		}
		if configured.MaxPublishedSnapshots == 0 || configured.MaxPublishedSnapshots > maxInt {
			return ErrInvalidOptions
		}
		var header [snapshot.HeaderSize]byte
		if _, err := snapshot.EncodeHeader(header[:], snapshot.Header{
			DatabaseID: opts.DatabaseID, ProfileID: configured.ProfileID,
			Members: configured.Members, LastIncludedIndex: 1, LastIncludedTerm: 1,
			BodyLength: snapshot.StateMetadataSize,
		}); err != nil {
			return errors.Join(ErrInvalidOptions, err)
		}
		localFound := false
		for _, member := range configured.Members {
			localFound = localFound || member == opts.NodeID
		}
		if !localFound {
			return ErrInvalidOptions
		}
	}
	return nil
}
