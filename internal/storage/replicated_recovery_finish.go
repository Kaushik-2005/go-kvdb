package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/raftstate"
	"go-kvdb/internal/storage/wal"
)

type replicatedRecoveryMutations struct {
	open          func(string) (*filesystem.File, error)
	syncFile      func(*filesystem.File) error
	truncate      func(*filesystem.File, int64) error
	close         func(*filesystem.File) error
	remove        func(string, filesystem.FileIdentity) error
	syncDirectory func() error
}

func nativeReplicatedRecoveryMutations(
	dir *filesystem.Directory,
) replicatedRecoveryMutations {
	return replicatedRecoveryMutations{
		open: func(name string) (*filesystem.File, error) {
			return dir.OpenRegular(name, filesystem.AccessReadWrite)
		},
		syncFile:      func(file *filesystem.File) error { return file.Sync() },
		truncate:      func(file *filesystem.File, size int64) error { return file.Truncate(size) },
		close:         func(file *filesystem.File) error { return file.Close() },
		remove:        dir.RemoveRegular,
		syncDirectory: dir.Sync,
	}
}

// Finish establishes recovered durability and transfers ownership exactly once.
//
// All other database components and the caller's private reconstruction must
// already have passed validation. Successful storage construction alone does
// not authorize node activation or KV application. A selected snapshot must
// first have been consumed through ReadSnapshot. The full journal is retained.
//
// Initial argument errors and cancellation leave recovery validated. Once a
// valid finishing attempt begins, failure is terminal. After the final
// cancellation boundary, durability and cleanup proceed without cancellation.
func (r *ReplicatedRecovery) Finish(
	ctx context.Context,
) (*ReplicatedStorage, error) {
	if r != nil && r.checkpointRecovery != nil {
		return r.checkpointRecovery.finish(ctx)
	}
	if r == nil || r.phase != replicatedRecoveryValidated {
		return nil, ErrInvalidRecoveryState
	}
	return r.finishReplicated(ctx, nativeReplicatedRecoveryMutations(r.directory))
}

func (r *ReplicatedRecovery) finishReplicated(
	ctx context.Context,
	ops replicatedRecoveryMutations,
) (_ *ReplicatedStorage, resultErr error) {
	if r == nil || r.phase != replicatedRecoveryValidated {
		return nil, ErrInvalidRecoveryState
	}
	if ctx == nil || ops.open == nil || ops.syncFile == nil ||
		ops.truncate == nil || ops.close == nil ||
		ops.remove == nil || ops.syncDirectory == nil {
		return nil, ErrInvalidOptions
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.snapshotRecovery != nil {
		_, found, err := r.snapshotRecovery.Selected()
		if err != nil {
			return nil, err
		}
		if found && !r.snapshotRead {
			return nil, ErrInvalidRecoveryState
		}
	}

	r.phase = replicatedRecoveryFinishing
	var hard *raftstate.Store
	var journal *wal.RaftLog

	defer func() {
		if resultErr != nil {
			r.phase = replicatedRecoveryFailed
			r.scan = nil
			r.cleanup = nil
			r.releaseReplicatedTerms()
			// The recovery object retains directory ownership on failure.
			resultErr = errors.Join(resultErr, journal.Close(), hard.Close())
		}
	}()

	if r.directory == nil || r.hardRecovery == nil ||
		r.inventory == nil || r.scan == nil || r.termLease == nil ||
		r.termLease.Size() != r.options.Writer.MaxLogicalEntries*8 ||
		uint64(len(r.terms)) != r.scan.LastLogIndex() {
		return nil, ErrStorageInvariant
	}
	if (r.options.Snapshots == nil) != (r.snapshotRecovery == nil) {
		return nil, ErrStorageInvariant
	}

	preparation, err := wal.PrepareReplicatedWriter(r.options.Writer)
	if err != nil {
		return nil, err
	}
	defer preparation.Close()

	if err := r.reinspectReplicated(ctx); err != nil {
		return nil, err
	}
	if err := r.revalidateRecoveredSnapshots(ctx); err != nil {
		return nil, err
	}
	cleanup, err := classifyReplicatedJournalTemporary(
		ctx, r.directory, r.inventory, r.scan,
	)
	if err != nil {
		return nil, err
	}
	if (cleanup == nil) != (r.cleanup == nil) ||
		(cleanup != nil && *cleanup != *r.cleanup) {
		return nil, ErrRecoveryTargetChanged
	}

	segments := make([]wal.RaftSegmentInfo, r.scan.SegmentCount())
	for index := range segments {
		segments[index], err = r.scan.Segment(index)
		if err != nil {
			return nil, err
		}
	}
	if len(segments) == 0 {
		return nil, ErrStorageInvariant
	}

	tail, hasTail := r.scan.IncompleteTail()
	last := segments[len(segments)-1]
	if hasTail {
		if tail.Kind != wal.RaftTailShortHeader &&
			tail.Kind != wal.RaftTailShortPayload {
			return nil, ErrStorageInvariant
		}
		if tail.Name != last.Name ||
			tail.SegmentNumber != last.SegmentNumber ||
			!tail.Identity.Same(last.Identity) ||
			tail.ObservedSize != last.ObservedSize ||
			tail.TruncateOffset != last.ValidatedEnd ||
			tail.TruncateOffset < wal.RaftFileHeaderSize ||
			tail.TruncateOffset >= tail.ObservedSize {
			return nil, ErrStorageInvariant
		}
	}
	for index, segment := range segments {
		if segment.ObservedSize != segment.ValidatedEnd &&
			(!hasTail || index != len(segments)-1) {
			return nil, ErrStorageInvariant
		}
	}

	postHard, err := r.expectedAfterHardState()
	if err != nil {
		return nil, err
	}
	postSnapshots, err := r.expectedAfterSnapshots(postHard)
	if err != nil {
		return nil, err
	}
	handoff := wal.RaftWriterState{
		DatabaseID:    r.options.DatabaseID,
		NodeID:        r.options.NodeID,
		HardStateTerm: r.hardState.Term,
		Segments:      segments,
		LastSequence:  r.scan.LastSequence(),
		Terms:         r.terms,
	}
	destination := &ReplicatedStorage{
		options: copyReplicatedOptions(r.options),
	}

	// Last cancellation boundary. Hard-state Finish must run first because
	// its private plan includes the original complete directory namespace.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	durableCtx := context.WithoutCancel(ctx)

	hard, err = r.hardRecovery.Finish(durableCtx)
	if err != nil {
		return nil, err
	}
	if hard == nil {
		return nil, ErrStorageInvariant
	}
	confirmed, err := hard.Current()
	if err != nil {
		return nil, err
	}
	if confirmed != r.hardState {
		return nil, ErrStorageInvariant
	}

	current, err := inspectReplicatedNamespaceWithSnapshots(
		durableCtx, r.directory, r.options.Writer, r.options.Snapshots,
	)
	if err != nil {
		return nil, err
	}
	if err := compareReplicatedInventories(postHard, current); err != nil {
		return nil, err
	}
	if r.snapshotRecovery != nil {
		if err := r.snapshotRecovery.Finish(durableCtx); err != nil {
			return nil, err
		}
		current, err = inspectReplicatedNamespaceWithSnapshots(
			durableCtx, r.directory, r.options.Writer, r.options.Snapshots,
		)
		if err != nil {
			return nil, err
		}
		if err := compareReplicatedInventories(postSnapshots, current); err != nil {
			return nil, err
		}
	}

	// Establish published-file and namespace durability before removing names.
	for _, segment := range segments {
		observed := artifactFile{
			name: segment.Name,
			info: filesystem.FileInfo{
				Identity: segment.Identity,
				Size:     segment.ObservedSize,
			},
		}
		err := withReplicatedFinishFile(
			r.directory, ops, observed,
			func(file *filesystem.File) error {
				if err := ops.syncFile(file); err != nil {
					return err
				}
				return verifyReplicatedFinishFile(r.directory, file, observed)
			},
		)
		if err != nil {
			return nil, err
		}
	}
	if err := ops.syncDirectory(); err != nil {
		return nil, err
	}

	if hasTail {
		observed := artifactFile{
			name: tail.Name,
			info: filesystem.FileInfo{
				Identity: tail.Identity,
				Size:     tail.ObservedSize,
			},
		}
		err := withReplicatedFinishFile(
			r.directory, ops, observed,
			func(file *filesystem.File) error {
				if err := ops.truncate(file, tail.TruncateOffset); err != nil {
					return err
				}
				if err := ops.syncFile(file); err != nil {
					return err
				}
				repaired := observed
				repaired.info.Size = tail.TruncateOffset
				return verifyReplicatedFinishFile(r.directory, file, repaired)
			},
		)
		if err != nil {
			return nil, err
		}
	}

	if cleanup != nil {
		current, err := r.directory.StatRegular(cleanup.file.name)
		if err != nil {
			return nil, errors.Join(ErrRecoveryTargetChanged, err)
		}
		if current.Size != cleanup.file.info.Size ||
			!current.Identity.Same(cleanup.file.info.Identity) {
			return nil, ErrRecoveryTargetChanged
		}
		if err := ops.remove(cleanup.file.name, cleanup.file.info.Identity); err != nil {
			return nil, err
		}
	}

	// Required even when no journal artifacts were removed.
	if err := ops.syncDirectory(); err != nil {
		return nil, err
	}

	final, err := inspectReplicatedNamespaceWithSnapshots(
		durableCtx, r.directory, r.options.Writer, r.options.Snapshots,
	)
	if err != nil {
		return nil, err
	}
	if err := verifyReplicatedFinishedInventory(final, postSnapshots, segments); err != nil {
		return nil, err
	}

	for index := range segments {
		segments[index].ObservedSize = segments[index].ValidatedEnd
	}
	handoff.DirectoryEntries = uint64(len(final.names))
	journal, err = preparation.Open(r.directory, handoff)
	if err != nil {
		return nil, err
	}
	if journal == nil {
		return nil, ErrStorageInvariant
	}

	// Both operational components now own independent buffers. No fallible
	// work remains between ownership transfer and successful return.
	destination.directory = r.directory
	destination.hard = hard
	destination.journal = journal
	hard, journal = nil, nil

	r.releaseReplicatedTerms()
	if r.snapshotRecovery != nil {
		r.snapshotRecovery.Close()
		r.snapshotRecovery = nil
	}
	r.snapshotRead = false
	r.directory = nil
	r.hardRecovery = nil
	r.inventory = nil
	r.scan = nil
	r.cleanup = nil
	r.hardState = raftstate.Record{}
	r.options = ReplicatedOptions{}
	r.phase = replicatedRecoveryTransferred
	return destination, nil
}

// expectedAfterHardState permits exactly the hard-state component's authorized
// cleanup. Journal and snapshot observations remain unchanged.
func (r *ReplicatedRecovery) expectedAfterHardState() (*replicatedInventory, error) {
	selectedName := fmt.Sprintf("hardstate-%020d.meta", r.hardState.Generation)
	var selected artifactFile
	found := false
	for _, file := range r.inventory.hardStates {
		if file.name == selectedName {
			selected, found = file, true
			break
		}
	}
	if !found {
		return nil, ErrStorageInvariant
	}

	expected := *r.inventory
	expected.hardStates = []artifactFile{selected}
	expected.hardTemps = nil
	expected.names = make([]string, 0, len(r.inventory.names))
	for _, name := range r.inventory.names {
		hardName := strings.HasPrefix(name, "hardstate-") ||
			strings.HasPrefix(name, ".hardstate-")
		if !hardName || name == selectedName {
			expected.names = append(expected.names, name)
		}
	}
	return &expected, nil
}

func verifyReplicatedFinishedInventory(
	current, postHard *replicatedInventory,
	segments []wal.RaftSegmentInfo,
) error {
	if current == nil || postHard == nil || len(postHard.hardStates) != 1 ||
		len(current.names) != len(segments)+2+len(postHard.snapshots) ||
		len(current.hardStates) != 1 || len(current.hardTemps) != 0 ||
		current.temporary != nil || len(current.segments) != len(segments) ||
		len(current.snapshotTemps) != 0 || len(current.snapshots) != len(postHard.snapshots) {
		return ErrRecoveryTargetChanged
	}

	expectedHard := postHard.hardStates[0]
	actualHard := current.hardStates[0]
	if actualHard.name != expectedHard.name ||
		actualHard.info.Size != expectedHard.info.Size ||
		!actualHard.info.Identity.Same(expectedHard.info.Identity) {
		return ErrRecoveryTargetChanged
	}
	for index, expected := range postHard.snapshots {
		actual := current.snapshots[index]
		if actual.name != expected.name || actual.info.Size != expected.info.Size ||
			!actual.info.Identity.Same(expected.info.Identity) {
			return ErrRecoveryTargetChanged
		}
	}
	for index, segment := range segments {
		actual := current.segments[index]
		if actual.number != segment.SegmentNumber ||
			actual.file.name != segment.Name ||
			actual.file.info.Size != segment.ValidatedEnd ||
			!actual.file.info.Identity.Same(segment.Identity) {
			return ErrRecoveryTargetChanged
		}
	}
	return nil
}

func withReplicatedFinishFile(
	dir *filesystem.Directory,
	ops replicatedRecoveryMutations,
	observed artifactFile,
	action func(*filesystem.File) error,
) (resultErr error) {
	file, err := ops.open(observed.name)
	if file != nil {
		defer func() {
			resultErr = errors.Join(resultErr, ops.close(file))
		}()
	}
	if err != nil {
		return err
	}
	if file == nil {
		return ErrStorageInvariant
	}
	if err := verifyReplicatedFinishFile(dir, file, observed); err != nil {
		return err
	}
	return action(file)
}

func verifyReplicatedFinishFile(
	dir *filesystem.Directory,
	file *filesystem.File,
	observed artifactFile,
) error {
	opened, err := file.Info()
	if err != nil {
		return err
	}
	named, err := dir.StatRegular(observed.name)
	if err != nil {
		return errors.Join(ErrRecoveryTargetChanged, err)
	}
	if opened.Size != observed.info.Size || named.Size != observed.info.Size ||
		!opened.Identity.Same(observed.info.Identity) ||
		!named.Identity.Same(observed.info.Identity) {
		return ErrRecoveryTargetChanged
	}
	return nil
}
