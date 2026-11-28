package storage

import (
	"context"
	"errors"
	"fmt"
	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

type finishFile interface {
	Info() (filesystem.FileInfo, error)
	Truncate(int64) error
	Sync() error
	Close() error
}

type finishAccess struct {
	open func(string, filesystem.AccessMode) (finishFile, error)
	stat func(string) (filesystem.FileInfo, error)

	syncDirectory func() error
	remove        func(string, filesystem.FileIdentity) error

	openWriter func(
		*wal.WriterPreparation,
		*filesystem.Directory,
		wal.WriterState,
	) (storageLog, error)
}

type finishOwnedFile struct {
	observed artifactFile
	file     finishFile
}

func directoryFinishAccess(dir *filesystem.Directory) finishAccess {
	return finishAccess{
		open: func(
			name string,
			mode filesystem.AccessMode,
		) (finishFile, error) {
			file, err := dir.OpenRegular(name, mode)
			if file == nil {
				return nil, err
			}
			return file, err
		},
		stat:          dir.StatRegular,
		syncDirectory: dir.Sync,
		remove:        dir.RemoveRegular,
		openWriter: func(
			preparation *wal.WriterPreparation,
			directory *filesystem.Directory,
			state wal.WriterState,
		) (storageLog, error) {
			log, err := preparation.Open(directory, state)
			if log == nil {
				return nil, err
			}
			return log, err
		},
	}
}

// Finish repairs validated artifacts, establishes durability, and opens storage.
//
// Finish requires successful Scan completion. Argument errors and cancellation
// detected before finishing begins preserve the validated recovery object.
// Once a valid finishing phase begins, any failure is terminal until Close.
//
// Failure may leave completed repairs in place. It never rolls them back.
// Directory ownership transfers only on success.
func (r *Recovery) Finish(ctx context.Context) (*Storage, error) {
	if r == nil {
		return nil, ErrInvalidRecoveryState
	}
	return r.finish(ctx, directoryFinishAccess(r.directory))
}

func (r *Recovery) finish(
	ctx context.Context,
	access finishAccess,
) (_ *Storage, resultErr error) {
	if r == nil || r.phase != recoveryValidated ||
		r.directory == nil || r.plan == nil ||
		r.plan.inventory == nil || r.plan.metadata == nil ||
		r.plan.scan == nil {
		return nil, ErrInvalidRecoveryState
	}
	if ctx == nil || access.open == nil || access.stat == nil ||
		access.syncDirectory == nil || access.remove == nil ||
		access.openWriter == nil {
		return nil, ErrInvalidOptions
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.phase = recoveryFinishing
	complete := false
	var preparation *wal.WriterPreparation
	var opened []finishOwnedFile
	var log storageLog
	defer func() {
		resultErr = errors.Join(resultErr, closeFinishFiles(opened))
		if preparation != nil {
			preparation.Close()
		}
		if !complete {
			if log != nil {
				resultErr = errors.Join(resultErr, log.Close())
			}
			r.phase = recoveryFailed
			r.plan = nil
		}
	}()

	var err error
	preparation, err = wal.PrepareStandaloneWriter(r.options.writerOptions())
	if err != nil {
		return nil, fmt.Errorf("reserve recovered writer: %w", err)
	}

	// Construct bounded bookkeeping before repair mutations.
	state, expected, err := r.finishedHandoff()
	if err != nil {
		return nil, err
	}
	if err := r.reinspect(ctx); err != nil {
		return nil, err
	}

	// Open and verify every synchronization target before mutating any file.
	targets := make([]artifactFile, 0, len(r.inventory.segments)+2)
	for _, segment := range r.inventory.segments {
		targets = append(targets, segment.file)
	}
	targets = append(
		targets, r.plan.metadata.identity,
		r.plan.metadata.semantics,
	)
	for index, observed := range targets {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		mode := filesystem.AccessReadOnly
		if index < len(r.inventory.segments) {
			mode = filesystem.AccessReadWrite
		}
		file, openErr := access.open(observed.name, mode)
		opened = append(opened, finishOwnedFile{
			observed: observed,
			file:     file,
		})
		if openErr != nil {
			return nil, fmt.Errorf("open recovery target %s: %w", observed.name, openErr)
		}
		if file == nil {
			return nil, ErrStorageInvariant
		}
		if err := checkFinishFile(ctx, access, opened[index]); err != nil {
			return nil, err
		}
	}

	// Repeat bounded namespace validation immediately before the first repair.
	if err := r.reinspect(ctx); err != nil {
		return nil, err
	}

	if tail, found := r.plan.scan.IncompleteTail(); found {
		active := len(state.Segments) - 1
		if err := checkFinishFile(ctx, access, opened[active]); err != nil {
			return nil, err
		}
		if err := finishOperation(ctx, func() error {
			return opened[active].file.Truncate(tail.TruncateOffset)
		}); err != nil {
			return nil, fmt.Errorf("truncate active tail: %w", err)
		}
		opened[active].observed.info.Size = tail.TruncateOffset
	}

	// opened is ordered; every segment, IDENTITY, then SEMANTICS.
	for _, target := range opened {
		if err := checkFinishFile(ctx, access, target); err != nil {
			return nil, err
		}
		if err := finishOperation(ctx, target.file.Sync); err != nil {
			return nil, fmt.Errorf("synchronize %s: %w", target.observed.name, err)
		}
	}

	if err := finishOperation(ctx, access.syncDirectory); err != nil {
		return nil, fmt.Errorf("synchronize directory before cleanup: %w", err)
	}

	finalFiles := recoveryInventoryFiles(expected)
	for _, candidate := range r.plan.temporaries {
		final, exists := finalFiles[candidate.final.name]
		if !exists {
			return nil, ErrStorageInvariant
		}
		adjusted := candidate
		adjusted.final = final
		// Truncation affects both names when the temporary name links
		// to the repaired active segment. Preserve the original identity.
		adjusted.temporary.info.Size = final.info.Size
		if err := checkTemporaryRelationship(
			ctx, access.stat, adjusted,
		); err != nil {
			return nil, err
		}
		if err := finishOperation(ctx, func() error {
			return access.remove(
				adjusted.temporary.name,
				adjusted.temporary.info.Identity,
			)
		}); err != nil {
			return nil, fmt.Errorf(
				"remove redundant temporary %s: %w",
				adjusted.temporary.name, err,
			)
		}
	}

	// Required even when no temporary names existed.
	if err := finishOperation(ctx, access.syncDirectory); err != nil {
		return nil, fmt.Errorf("synchronize directory after cleanup: %w", err)
	}

	current, err := inspectDirectory(ctx, r.directory, r.options)
	if err != nil {
		return nil, err
	}
	if err := compareRecoveryInventories(expected, current); err != nil {
		return nil, err
	}
	for _, target := range opened {
		if err := checkFinishFile(ctx, access, target); err != nil {
			return nil, err
		}
	}

	// Close failures prevent successful recovery. Clear each owned handle
	// before attempting its close, so deferred cleanup cannot retry it.
	if err := closeFinishFiles(opened); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	log, err = access.openWriter(preparation, r.directory, state)
	if err != nil {
		return nil, err
	}
	if log == nil {
		return nil, ErrStorageInvariant
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	storage := &Storage{
		directory: r.directory,
		log:       log,
		metadata:  r.plan.metadata.value,
		phase:     storageUsable,
	}
	r.directory = nil
	r.inventory = nil
	r.metadata = nil
	r.plan = nil
	r.options = Options{}
	r.phase = recoveryTransferred
	complete = true
	return storage, nil
}

func finishOperation(ctx context.Context, operation func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := operation()
	return errors.Join(err, ctx.Err())
}

func checkFinishFile(
	ctx context.Context,
	access finishAccess,
	target finishOwnedFile,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := target.file.Info()
	if err != nil {
		return err
	}
	if err := compareMetadataObservation(target.observed, info); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	named, err := access.stat(target.observed.name)
	if err != nil {
		return fmt.Errorf(
			"%w: inspect %s: %w",
			ErrRecoveryTargetChanged, target.observed.name, err,
		)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return compareMetadataObservation(target.observed, named)
}

func closeFinishFiles(files []finishOwnedFile) error {
	var result error
	for index := range files {
		file := files[index].file
		files[index].file = nil
		if file == nil {
			continue
		}
		if err := file.Close(); err != nil {
			result = errors.Join(result, fmt.Errorf(
				"close recovery target %s: %w",
				files[index].observed.name, err,
			))
		}
	}
	return result
}

// finishedHandoff derives expected post-repair state from private scan evidence.
// It neither inspects nor modifies the filesystem.
func (r *Recovery) finishedHandoff() (
	wal.WriterState,
	*directoryInventory,
	error,
) {
	plan := r.plan
	count := plan.scan.SegmentCount()
	temporaryCount := uint64(len(plan.temporaries))
	if count == 0 || count != len(plan.inventory.segments) ||
		temporaryCount != uint64(len(plan.inventory.temporaries)) ||
		temporaryCount > plan.inventory.entryCount {
		return wal.WriterState{}, nil, ErrStorageInvariant
	}

	state := wal.WriterState{
		DatabaseID:       plan.metadata.value.Identity.DatabaseID,
		Segments:         make([]wal.SegmentInfo, count),
		LastIndex:        plan.scan.LastIndex(),
		DirectoryEntries: plan.inventory.entryCount - temporaryCount,
	}
	expected := &directoryInventory{
		entryCount:  state.DirectoryEntries,
		lockPresent: true,
		identity:    &plan.metadata.identity,
		semantics:   &plan.metadata.semantics,
		segments:    make([]segmentArtifact, count),
	}
	tail, hasTail := plan.scan.IncompleteTail()
	for index := 0; index < count; index++ {
		segment, err := plan.scan.Segment(index)
		if err != nil {
			return wal.WriterState{}, nil, err
		}
		if segment.ValidatedEnd < wal.SegmentPrefixSize ||
			segment.ObservedSize < segment.ValidatedEnd {
			return wal.WriterState{}, nil, ErrStorageInvariant
		}
		if hasTail && index == count-1 {
			if tail.Name != segment.Name ||
				tail.SegmentNumber != segment.Number ||
				!tail.Identity.Same(segment.Identity) ||
				tail.ObservedSize != segment.ObservedSize ||
				tail.TruncateOffset != segment.ValidatedEnd ||
				tail.TruncateOffset >= tail.ObservedSize ||
				(tail.Kind != wal.TailShortHeader &&
					tail.Kind != wal.TailShortPayload) {
				return wal.WriterState{}, nil, ErrStorageInvariant
			}
		} else if segment.ObservedSize != segment.ValidatedEnd {
			return wal.WriterState{}, nil, ErrStorageInvariant
		}

		segment.ObservedSize = segment.ValidatedEnd
		state.Segments[index] = segment
		size := uint64(segment.ValidatedEnd)
		if size > r.options.MaxWALBytes-expected.publishedWALBytes {
			return wal.WriterState{}, nil, ErrStorageInvariant
		}
		expected.publishedWALBytes += size
		expected.segments[index] = segmentArtifact{
			number: segment.Number,
			file: artifactFile{
				name: segment.Name,
				info: filesystem.FileInfo{
					Identity: segment.Identity,
					Size:     segment.ValidatedEnd,
				},
			},
		}
	}
	return state, expected, nil
}
