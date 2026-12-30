package storage

import (
	"context"
	"errors"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/snapshot"
)

// PublishSnapshot synchronously publishes a pinned, immutable state-machine
// snapshot. The caller must serialize this method with every other storage
// operation.
//
// The caller establishes that index is applied and that term is the confirmed
// journal term at that index. Storage checks the durable hard-state term but
// does not establish application or commitment.
//
// Publication preserves every existing snapshot and journal segment. It does
// not authorize compaction or activate a snapshot.
//
// Once publication is delegated, any error disables this storage instance.
// This conservative policy covers temporary artifacts, uncertain publication
// and handle-close failures. Recovery requires a new storage instance.
//
// Neither source nor the borrowed budget is closed by this method.
func (s *ReplicatedStorage) PublishSnapshot(
	ctx context.Context,
	index uint64,
	term uint64,
	source snapshot.BodySource,
) (snapshot.FileInfo, error) {
	if err := s.checkReady(); err != nil {
		return snapshot.FileInfo{}, err
	}
	if ctx == nil || source == nil {
		return snapshot.FileInfo{}, ErrInvalidOptions
	}
	if err := ctx.Err(); err != nil {
		return snapshot.FileInfo{}, err
	}

	configured := s.options.Snapshots
	if configured == nil {
		return snapshot.FileInfo{}, ErrInvalidOptions
	}
	if s.incoming != nil {
		return snapshot.FileInfo{}, ErrCheckpointBusy
	}
	if index == 0 || term == 0 {
		return snapshot.FileInfo{}, snapshot.ErrInvalidEncoding
	}

	confirmed, err := s.Current()
	if err != nil {
		return snapshot.FileInfo{}, err
	}
	if confirmed.DatabaseID != s.options.DatabaseID ||
		confirmed.NodeID != s.options.NodeID {
		s.failed = true
		return snapshot.FileInfo{}, ErrStorageInvariant
	}
	if term > confirmed.Term {
		return snapshot.FileInfo{}, snapshot.ErrInvalidEncoding
	}

	var inventory *replicatedInventory
	if configured.EnableCompaction {
		var namespace *checkpointNamespace
		namespace, err = inspectCheckpointNamespace(ctx, s.directory, s.options)
		if err == nil {
			inventory = &replicatedInventory{segments: namespace.active, temporary: namespace.temporary, snapshots: namespace.snapshots}
			for _, file := range namespace.files {
				inventory.names = append(inventory.names, file.name)
			}
			inventory.names = append(inventory.names, "LOCK")
			// Hard-state operations are serialized; recovery already established
			// the single operational generation. Current verifies its record.
			for _, file := range namespace.files {
				if len(file.name) >= 10 && file.name[:10] == "hardstate-" {
					inventory.hardStates = append(inventory.hardStates, file)
				}
			}
		}
	} else {
		inventory, err = inspectReplicatedNamespaceWithSnapshots(ctx, s.directory, s.options.Writer, configured)
	}
	if err != nil {
		if !errors.Is(err, context.Canceled) &&
			!errors.Is(err, context.DeadlineExceeded) {
			s.failed = true
		}
		return snapshot.FileInfo{}, err
	}

	// Operational storage must not contain unfinished component artifacts.
	// Recovery classifies and cleans them before constructing this instance.
	if inventory.temporary != nil ||
		len(inventory.hardTemps) != 0 ||
		len(inventory.snapshotTemps) != 0 ||
		len(inventory.hardStates) != 1 ||
		len(inventory.segments) == 0 {
		s.failed = true
		return snapshot.FileInfo{}, ErrUnexpectedArtifact
	}

	// Predictable capacity rejection occurs before publication is delegated.
	if uint64(len(inventory.snapshots)) >=
		configured.MaxPublishedSnapshots {
		return snapshot.FileInfo{}, snapshot.ErrSnapshotLimitExceeded
	}
	limit := s.options.Writer.MaxDirectoryEntries
	if limit < 2 || uint64(len(inventory.names)) > limit-2 {
		return snapshot.FileInfo{}, filesystem.ErrEntryLimitExceeded
	}
	if err := ctx.Err(); err != nil {
		return snapshot.FileInfo{}, err
	}

	info, err := snapshot.Publish(
		ctx,
		s.directory,
		snapshot.PublishOptions{
			MaxDirectoryEntries:   limit,
			MaxPublishedSnapshots: configured.MaxPublishedSnapshots,
			Budget:                s.options.Writer.Budget,
		},
		snapshot.Header{
			DatabaseID:        s.options.DatabaseID,
			ProfileID:         configured.ProfileID,
			Members:           configured.Members,
			LastIncludedIndex: index,
			LastIncludedTerm:  term,
		},
		source,
	)
	if err != nil {
		s.failed = true
		return snapshot.FileInfo{}, err
	}
	return info, nil
}
