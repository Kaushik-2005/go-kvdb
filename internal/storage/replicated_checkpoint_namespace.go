package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"go-kvdb/internal/storage/checkpoint"
	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/snapshot"
	"go-kvdb/internal/storage/wal"
)

type checkpointObservation struct {
	file   artifactFile
	record checkpoint.Record
}

type checkpointNamespace struct {
	files       []artifactFile
	checkpoints []checkpointObservation
	selected    *checkpoint.Record
	active      []segmentArtifact
	temporary   *segmentArtifact
	garbage     []artifactFile
	snapshots   []artifactFile
}

func sameArtifact(a, b artifactFile) bool {
	return a.name == b.name && a.info.Size == b.info.Size && a.info.Identity.Same(b.info.Identity)
}

func readCheckpoint(ctx context.Context, dir *filesystem.Directory, file artifactFile, opts ReplicatedOptions) (record checkpoint.Record, err error) {
	if file.info.Size != checkpoint.RecordSize {
		return record, checkpoint.ErrInvalidEncoding
	}
	lease, err := opts.Writer.Budget.Acquire(checkpoint.RecordSize)
	if err != nil {
		return record, err
	}
	defer lease.Release()
	if err = ctx.Err(); err != nil {
		return record, err
	}
	f, err := dir.OpenRegular(file.name, filesystem.AccessReadOnly)
	if err != nil {
		return record, err
	}
	defer func() {
		err = errors.Join(err, f.Close())
		if err != nil {
			record = checkpoint.Record{}
		}
	}()
	opened, err := f.Info()
	if err != nil {
		return record, err
	}
	if opened.Size != file.info.Size || !opened.Identity.Same(file.info.Identity) {
		return record, ErrRecoveryTargetChanged
	}
	var raw [checkpoint.RecordSize]byte
	n, err := f.ReadAt(raw[:], 0)
	if err != nil || n != len(raw) {
		return record, errors.Join(io.ErrUnexpectedEOF, err)
	}
	record, err = checkpoint.DecodeRecord(raw[:])
	if err != nil {
		return record, err
	}
	number, err := checkpoint.ParseName(file.name)
	if err != nil || number != record.Generation || record.DatabaseID != opts.DatabaseID || record.NodeID != opts.NodeID ||
		record.ProfileID != opts.Snapshots.ProfileID || record.Members != opts.Snapshots.Members {
		return checkpoint.Record{}, ErrStorageInvariant
	}
	current, err := dir.StatRegular(file.name)
	if err != nil || !sameArtifact(file, artifactFile{name: file.name, info: current}) {
		return checkpoint.Record{}, errors.Join(ErrRecoveryTargetChanged, err)
	}
	return record, nil
}

func inspectCheckpointNamespace(ctx context.Context, dir *filesystem.Directory, opts ReplicatedOptions) (*checkpointNamespace, error) {
	if ctx == nil || dir == nil || opts.Snapshots == nil || !opts.Snapshots.EnableCompaction {
		return nil, ErrInvalidOptions
	}
	names, err := dir.ReadEntries(opts.Writer.MaxDirectoryEntries)
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	result := &checkpointNamespace{}
	lockPresent := false
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if name == "LOCK" {
			lockPresent = true
			continue
		}
		info, err := dir.StatRegular(name)
		if err != nil {
			return nil, err
		}
		if info.Size < 0 {
			return nil, ErrUnexpectedArtifact
		}
		file := artifactFile{name: name, info: info}
		result.files = append(result.files, file)
		if strings.HasPrefix(name, "checkpoint-") {
			if len(result.checkpoints) == 2 {
				return nil, ErrUnexpectedArtifact
			}
			record, err := readCheckpoint(ctx, dir, file, opts)
			if err != nil {
				return nil, err
			}
			result.checkpoints = append(result.checkpoints, checkpointObservation{file: file, record: record})
		}
	}
	if !lockPresent {
		return nil, ErrUnexpectedArtifact
	}
	if len(result.checkpoints) != 0 {
		last := result.checkpoints[len(result.checkpoints)-1].record
		result.selected = &last
		if len(result.checkpoints) == 2 {
			old := result.checkpoints[0].record
			if old.Generation == ^uint64(0) || last.Generation != old.Generation+1 ||
				last.LastIncludedIndex <= old.LastIncludedIndex || last.LastIncludedTerm < old.LastIncludedTerm || last.FirstSequence < old.FirstSequence {
				return nil, ErrStorageInvariant
			}
			result.garbage = append(result.garbage, result.checkpoints[0].file)
		}
	}
	var generation uint64
	if result.selected != nil {
		generation = result.selected.Generation
	}
	var temporaryCount, journalCount, futureCount, futureBytes, checkpointTemps uint64
	for _, file := range result.files {
		name := file.name
		if strings.HasSuffix(name, ".tmp") {
			temporaryCount++
		}
		if temporaryCount > opts.Writer.MaxTemporaryArtifacts {
			return nil, ErrTemporaryArtifactLimitExceeded
		}
		switch {
		case strings.HasPrefix(name, "checkpoint-"):
			continue
		case strings.HasPrefix(name, ".checkpoint-"):
			checkpointTemps++
			if checkpointTemps > 1 {
				return nil, ErrUnexpectedArtifact
			}
			g, err := checkpoint.ParseTemporaryName(name)
			if err != nil || file.info.Size > checkpoint.RecordSize ||
				(g != generation && (generation == ^uint64(0) || g != generation+1)) {
				return nil, ErrUnexpectedArtifact
			}
			if g == generation && result.selected != nil && !file.info.Identity.Same(result.checkpoints[len(result.checkpoints)-1].file.info.Identity) {
				return nil, ErrUnexpectedArtifact
			}
			result.garbage = append(result.garbage, file)
		case strings.HasPrefix(name, "hardstate-") || strings.HasPrefix(name, ".hardstate-"):
			// Exact hard-state classification belongs to raftstate.Recovery.
			continue
		case strings.HasPrefix(name, "snapshot-"):
			if _, err := snapshot.ParsePublishedName(name); err != nil || uint64(file.info.Size) > snapshot.MaxSnapshotSize {
				return nil, ErrUnexpectedArtifact
			}
			result.snapshots = append(result.snapshots, file)
			if uint64(len(result.snapshots)) > opts.Snapshots.MaxPublishedSnapshots {
				return nil, snapshot.ErrSnapshotLimitExceeded
			}
		case strings.HasPrefix(name, ".snapshot-"):
			if _, err := snapshot.ParseTemporaryName(name); err != nil || uint64(file.info.Size) > snapshot.MaxSnapshotSize {
				return nil, ErrUnexpectedArtifact
			}
			result.garbage = append(result.garbage, file)
		case strings.HasPrefix(name, ".install-"):
			if !validInstallName(name) || uint64(file.info.Size) > snapshot.MaxSnapshotSize {
				return nil, ErrUnexpectedArtifact
			}
			result.garbage = append(result.garbage, file)
		case strings.HasPrefix(name, "raftlog-") || strings.HasPrefix(name, ".raftlog-"):
			plain := name
			temporary := strings.HasPrefix(name, ".")
			if temporary {
				if !strings.HasSuffix(name, ".tmp") {
					return nil, ErrUnexpectedArtifact
				}
				plain = name[1 : len(name)-4]
			}
			g, number, err := checkpoint.ParseJournalName(plain)
			if err != nil {
				g = 0
				number, err = wal.ParseRaftSegmentName(plain)
			}
			if err != nil || uint64(file.info.Size) > opts.Writer.MaxJournalBytes {
				return nil, ErrUnexpectedArtifact
			}
			if g == generation {
				if temporary {
					if result.temporary != nil {
						return nil, ErrUnexpectedArtifact
					}
					result.temporary = &segmentArtifact{file: file, number: number}
				} else {
					journalCount++
					result.active = append(result.active, segmentArtifact{file: file, number: number})
				}
			} else {
				if g > generation {
					if generation == ^uint64(0) || g != generation+1 {
						return nil, ErrUnexpectedArtifact
					}
					futureCount++
					if uint64(file.info.Size) > opts.Writer.MaxJournalBytes-futureBytes {
						return nil, wal.ErrWALSizeLimitExceeded
					}
					futureBytes += uint64(file.info.Size)
				}
				if g < generation && g+1 != generation {
					return nil, ErrUnexpectedArtifact
				}
				result.garbage = append(result.garbage, file)
			}
		default:
			return nil, fmt.Errorf("%w: %s", ErrUnexpectedArtifact, name)
		}
	}
	if journalCount == 0 || journalCount > opts.Writer.MaxSegments || futureCount > opts.Writer.MaxSegments+1 {
		return nil, wal.ErrInvalidSegmentChain
	}
	sort.Slice(result.active, func(i, j int) bool { return result.active[i].number < result.active[j].number })
	return result, nil
}

func installName(sender, transfer uint64) string {
	return fmt.Sprintf(".install-%020d-%020d.snap.tmp", sender, transfer)
}

func validInstallName(name string) bool {
	if len(name) != 59 || !strings.HasPrefix(name, ".install-") || !strings.HasSuffix(name, ".snap.tmp") || name[29] != '-' {
		return false
	}
	var a, b uint64
	for _, span := range []struct {
		start, end int
		value      *uint64
	}{{9, 29, &a}, {30, 50, &b}} {
		for i := span.start; i < span.end; i++ {
			c := name[i]
			if c < '0' || c > '9' || *span.value > (^uint64(0)-uint64(c-'0'))/10 {
				return false
			}
			*span.value = *span.value*10 + uint64(c-'0')
		}
	}
	return a != 0 && b != 0
}
