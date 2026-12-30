package storage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/snapshot"
	"go-kvdb/internal/storage/wal"
)

// replicatedInventory contains observations, not permission to repair files.
type replicatedInventory struct {
	names         []string
	segments      []segmentArtifact
	temporary     *segmentArtifact
	hardStates    []artifactFile
	hardTemps     []artifactFile
	snapshots     []artifactFile
	snapshotTemps []artifactFile
	journalBytes  uint64
}

type replicatedJournalCleanupKind uint8

const (
	replicatedCleanupRedundant replicatedJournalCleanupKind = iota + 1
	replicatedCleanupUnpublished
)

type replicatedJournalCleanup struct {
	file artifactFile
	kind replicatedJournalCleanupKind
}

// inspectReplicatedNamespace reads names and regular-file metadata only.
// The caller retains directory ownership.
//
// Only namespace-related options fields are used here. Complete writer and
// coordinator option validation remains their constructors' responsibility
func inspectReplicatedNamespace(
	ctx context.Context,
	dir *filesystem.Directory,
	opts wal.RaftWriterOptions,
) (*replicatedInventory, error) {
	return inspectReplicatedNamespaceWithSnapshots(ctx, dir, opts, nil)
}

func inspectReplicatedNamespaceWithSnapshots(
	ctx context.Context,
	dir *filesystem.Directory,
	opts wal.RaftWriterOptions,
	snapshots *ReplicatedSnapshotOptions,
) (*replicatedInventory, error) {
	maxInt := uint64(^uint(0) >> 1)
	if ctx == nil || dir == nil ||
		opts.MaxDirectoryEntries == 0 ||
		opts.MaxDirectoryEntries > maxInt ||
		opts.MaxSegments == 0 || opts.MaxSegments > maxInt ||
		opts.MaxTemporaryArtifacts == 0 ||
		opts.MaxJournalBytes < wal.RaftFileHeaderSize {
		return nil, ErrInvalidOptions
	}
	if snapshots != nil && (snapshots.MaxPublishedSnapshots == 0 || snapshots.MaxPublishedSnapshots > maxInt) {
		return nil, ErrInvalidOptions
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	names, err := dir.ReadEntries(opts.MaxDirectoryEntries)
	if err != nil {
		return nil, err
	}
	if uint64(len(names)) > opts.MaxDirectoryEntries {
		return nil, filesystem.ErrEntryLimitExceeded
	}
	sort.Strings(names)

	inventory := &replicatedInventory{names: names}
	lockPresent := false
	var temporaryCount uint64

	for index, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if index > 0 && names[index-1] == name {
			return nil, ErrUnexpectedArtifact
		}
		if name == "LOCK" {
			lockPresent = true
			continue
		}

		var number uint64
		var journal, temporary, hardState, snapshotArtifact bool

		switch {
		case strings.HasPrefix(name, ".raftlog-"):
			number, err = wal.ParseRaftTemporaryName(name)
			journal, temporary = true, true
		case strings.HasPrefix(name, "raftlog-"):
			number, err = wal.ParseRaftSegmentName(name)
			journal = true
		case strings.HasPrefix(name, ".hardstate-"):
			// Exact hard-state parsing belongs to raftstate.
			hardState, temporary = true, true
		case strings.HasPrefix(name, "hardstate-"):
			hardState = true
		case strings.HasPrefix(name, ".snapshot-"):
			if snapshots == nil {
				return nil, fmt.Errorf("%w: %q", ErrUnexpectedArtifact, name)
			}
			number, err = snapshot.ParseTemporaryName(name)
			snapshotArtifact, temporary = true, true
		case strings.HasPrefix(name, "snapshot-"):
			if snapshots == nil {
				return nil, fmt.Errorf("%w: %q", ErrUnexpectedArtifact, name)
			}
			number, err = snapshot.ParsePublishedName(name)
			snapshotArtifact = true
		default:
			return nil, fmt.Errorf("%w: %q", ErrUnexpectedArtifact, name)
		}
		if err != nil {
			return nil, fmt.Errorf("%w: %q: %w",
				ErrUnexpectedArtifact, name, err)
		}

		info, err := dir.StatRegular(name)
		if err != nil {
			return nil, err
		}
		if info.Size < 0 || !info.Identity.Same(info.Identity) {
			return nil, ErrUnexpectedArtifact
		}
		file := artifactFile{name: name, info: info}

		if temporary {
			temporaryCount++
			if temporaryCount > opts.MaxTemporaryArtifacts {
				return nil, ErrTemporaryArtifactLimitExceeded
			}
		}
		if snapshotArtifact {
			if uint64(info.Size) > snapshot.MaxSnapshotSize {
				return nil, snapshot.ErrInvalidEncoding
			}
			if temporary {
				if len(inventory.snapshotTemps) != 0 {
					return nil, ErrInvalidTemporaryArtifact
				}
				inventory.snapshotTemps = append(inventory.snapshotTemps, file)
			} else {
				if uint64(len(inventory.snapshots)) >= snapshots.MaxPublishedSnapshots {
					return nil, snapshot.ErrSnapshotLimitExceeded
				}
				inventory.snapshots = append(inventory.snapshots, file)
			}
			continue
		}

		if hardState {
			if temporary {
				inventory.hardTemps = append(inventory.hardTemps, file)
				if len(inventory.hardTemps) > 1 {
					return nil, ErrUnexpectedArtifact
				}
			} else {
				inventory.hardStates = append(inventory.hardStates, file)
				if len(inventory.hardStates) > 2 {
					return nil, ErrUnexpectedArtifact
				}
			}
			continue
		}

		if !journal {
			return nil, ErrUnexpectedArtifact
		}
		artifact := segmentArtifact{file: file, number: number}
		if temporary {
			if inventory.temporary != nil {
				return nil, ErrInvalidTemporaryArtifact
			}
			inventory.temporary = &artifact
			continue
		}

		if uint64(len(inventory.segments)) >= opts.MaxSegments {
			return nil, wal.ErrSegmentLimitExceeded
		}
		if info.Size < wal.RaftFileHeaderSize {
			return nil, wal.ErrInvalidEncoding
		}
		size := uint64(info.Size)
		if size > opts.MaxJournalBytes-inventory.journalBytes {
			return nil, wal.ErrWALSizeLimitExceeded
		}
		inventory.journalBytes += size
		inventory.segments = append(inventory.segments, artifact)
	}

	if !lockPresent {
		return nil, ErrUnexpectedArtifact
	}
	if len(inventory.hardStates) == 0 || len(inventory.segments) == 0 {
		return nil, ErrIncompleteInitialization
	}

	// Fixed-width canonical journal names sort in segment-number order.
	return inventory, nil
}

// classifyReplicatedJournalTemporary accepts only a successful scanner result
// for this inventory. It rechecks published observations before classifying
// the temporary name. It never reads temporary contents or mutates files.
func classifyReplicatedJournalTemporary(
	ctx context.Context,
	dir *filesystem.Directory,
	inventory *replicatedInventory,
	scan *wal.RaftScanResult,
) (*replicatedJournalCleanup, error) {
	if ctx == nil || dir == nil || inventory == nil || scan == nil || len(inventory.segments) == 0 {
		return nil, ErrInvalidOptions
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if scan.SegmentCount() != len(inventory.segments) {
		return nil, ErrRecoveryTargetChanged
	}

	var active wal.RaftSegmentInfo
	for index, observed := range inventory.segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		segment, err := scan.Segment(index)
		if err != nil {
			return nil, err
		}
		if segment.Name != observed.file.name ||
			segment.SegmentNumber != observed.number ||
			segment.ObservedSize != observed.file.info.Size ||
			!segment.Identity.Same(observed.file.info.Identity) {
			return nil, ErrRecoveryTargetChanged
		}
		current, err := dir.StatRegular(segment.Name)
		if err != nil {
			return nil, errors.Join(ErrRecoveryTargetChanged, err)
		}
		if current.Size != segment.ObservedSize ||
			!current.Identity.Same(segment.Identity) {
			return nil, ErrRecoveryTargetChanged
		}
		active = segment
	}

	temporary := inventory.temporary
	if temporary == nil {
		return nil, ctx.Err()
	}

	current, err := dir.StatRegular(temporary.file.name)
	if err != nil {
		return nil, errors.Join(ErrRecoveryTargetChanged, err)
	}
	if current.Size != temporary.file.info.Size ||
		!current.Identity.Same(temporary.file.info.Identity) {
		return nil, ErrRecoveryTargetChanged
	}
	if current.Size < 0 || current.Size > wal.RaftFileHeaderSize {
		return nil, ErrInvalidTemporaryArtifact
	}

	if temporary.number == active.SegmentNumber {
		// The final name was linked but publication did not finish removing
		// the temporary name. No mutation can have been appended yet.
		if !current.Identity.Same(active.Identity) ||
			active.ObservedSize != wal.RaftFileHeaderSize ||
			active.ValidatedEnd != wal.RaftFileHeaderSize ||
			active.MutationCount != 0 ||
			active.LastSequence != 0 {
			return nil, ErrInvalidTemporaryArtifact
		}
		if _, exists := scan.IncompleteTail(); exists {
			return nil, ErrInvalidTemporaryArtifact
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return &replicatedJournalCleanup{
			file: temporary.file,
			kind: replicatedCleanupRedundant,
		}, nil
	}

	// An unpublished successor can only originate from rotation after a
	// nonempty, complete predecessor with representable successor counters.
	if active.SegmentNumber == ^uint64(0) ||
		scan.LastSequence() == ^uint64(0) ||
		temporary.number != active.SegmentNumber+1 ||
		active.MutationCount == 0 {
		return nil, ErrInvalidTemporaryArtifact
	}
	if _, exists := scan.IncompleteTail(); exists {
		return nil, ErrInvalidTemporaryArtifact
	}
	for _, segment := range inventory.segments {
		if current.Identity.Same(segment.file.info.Identity) {
			return nil, ErrInvalidTemporaryArtifact
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return &replicatedJournalCleanup{
		file: temporary.file,
		kind: replicatedCleanupUnpublished,
	}, nil
}
