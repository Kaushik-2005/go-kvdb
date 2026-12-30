package snapshot

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
)

var (
	// ErrInvalidPublishOptions identifies invalid limits or budget.
	ErrInvalidPublishOptions = errors.New("snapshot: invalid publication options")

	// ErrSnapshotLimitExceeded identifies exhausted published-snapshot capacity.
	ErrSnapshotLimitExceeded = errors.New("snapshot: published snapshot limit exceeded")

	// ErrUnexpectedArtifact identifies an invalid snapshot namespace arrangement.
	ErrUnexpectedArtifact = errors.New("snapshot: unexpected artifact")
)

// PublishOptions bounds publication without choosing runtime defaults.
// Budget and directory ownership remain with the caller.
type PublishOptions struct {
	MaxDirectoryEntries   uint64
	MaxPublishedSnapshots uint64
	Budget                *resource.Budget
}

// PublishError describes whether the proposed final name may have been
// published. False does not imply that no temporary file was created.
type PublishError struct {
	MayHavePublished bool
	Err              error
}

func (e *PublishError) Error() string {
	if e == nil {
		return "snapshot: nil publication error"
	}
	return fmt.Sprintf(
		"snapshot: publication may-have-published=%t: %v",
		e.MayHavePublished, e.Err,
	)
}

func (e *PublishError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// snapshotPublishIO permits fault injection at component boundaries.
// Production always uses the existing filesystem and complete-file functions.
type snapshotPublishIO struct {
	create func(string) (*filesystem.File, error)
	write  func(
		context.Context, *filesystem.File, *resource.Budget,
		Header, BodySource,
	) (FileInfo, error)
	read func(
		context.Context, *filesystem.File, *resource.Budget,
		FileIdentity, BodySink,
	) (FileInfo, error)
	publish func(*filesystem.File, string) error
	close   func(*filesystem.File) error
}

func newSnapshotPublishIO(dir *filesystem.Directory) snapshotPublishIO {
	return snapshotPublishIO{
		create:  dir.CreateExclusive,
		write:   WriteFile,
		read:    ReadFile,
		publish: dir.PublishNew,
		close: func(file *filesystem.File) error {
			return file.Close()
		},
	}
}

// Publish creates, independently validates and durably publishes one snapshot.
//
// The source must remain pinned and immutable. The caller establishes the
// applied index/term, database identity and membership independently.
//
// The caller serializes ALL directory mutations across this operation.
// This component validates snapshot artifacts and total entry capacity;
// the coordinator owns the database-wide allowlist and temporary-file policy.
//
// Existing snapshots are preserved. Existing snapshot temporary artifacts
// cause rejection and are never repaired, overwritten or promoted.
//
// Cancellation is cooperative until PublishNew begins. Publication then
// completes without cancellation. Success includes checked handle closure.
//
// Any error returns zero FileInfo and a PublishError. Remaining artifacts
// are preserved without automatic retry, rollback or cleanup deletion.
// This function neither closes borrowed dependencies nor activates state,
// chooses a recovery snapshot, or authorizes journal deletion.
func Publish(
	ctx context.Context,
	dir *filesystem.Directory,
	opts PublishOptions,
	header Header,
	source BodySource,
) (FileInfo, error) {
	return publishSnapshot(
		ctx, dir, opts, header, source, newSnapshotPublishIO(dir),
	)
}

func publishSnapshot(
	ctx context.Context,
	dir *filesystem.Directory,
	opts PublishOptions,
	header Header,
	source BodySource,
	ops snapshotPublishIO,
) (result FileInfo, err error) {
	var owned *filesystem.File
	mayHavePublished := false

	defer func() {
		if owned != nil {
			file := owned
			owned = nil
			err = errors.Join(err, ops.close(file))
		}
		if err != nil {
			result = FileInfo{}
			err = &PublishError{
				MayHavePublished: mayHavePublished,
				Err:              err,
			}
		}
	}()

	if nilBodyArgument(ctx) || dir == nil || nilBodyArgument(source) {
		return FileInfo{}, ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}

	maxInt := uint64(^uint(0) >> 1)
	if opts.Budget == nil ||
		opts.MaxDirectoryEntries == 0 ||
		opts.MaxDirectoryEntries > maxInt ||
		opts.MaxPublishedSnapshots == 0 ||
		opts.MaxPublishedSnapshots > maxInt {
		return FileInfo{}, ErrInvalidPublishOptions
	}

	// Probe initialization before any directory mutation.
	probeLease, err := opts.Budget.Acquire(1)
	if err != nil {
		return FileInfo{}, err
	}
	probeLease.Release()

	if header.BodyLength != 0 || header.BodyChecksum != 0 {
		return FileInfo{}, ErrInvalidEncoding
	}
	probeHeader := header
	probeHeader.BodyLength = StateMetadataSize
	if err := validateHeader(probeHeader); err != nil {
		return FileInfo{}, err
	}

	metadata, err := source.Metadata()
	if err != nil {
		return FileInfo{}, err
	}
	if err := validateStateMetadata(metadata); err != nil {
		return FileInfo{}, err
	}
	if metadata.Revision > header.LastIncludedIndex {
		return FileInfo{}, ErrInvalidEncoding
	}
	stableSource := cachedFileSource{
		BodySource: source,
		metadata:   metadata,
	}
	expected := FileIdentity{
		DatabaseID: header.DatabaseID,
		ProfileID:  header.ProfileID,
		Members:    header.Members,
	}

	if err := inspectSnapshotPublication(
		ctx, dir, opts, header, expected, ops,
	); err != nil {
		return FileInfo{}, err
	}

	var nameBuffer [snapshotTemporaryNameSize]byte
	n, err := formatSnapshotName(
		nameBuffer[:], header.LastIncludedIndex, true,
	)
	if err != nil {
		return FileInfo{}, err
	}
	temporaryName := string(nameBuffer[:n])

	n, err = formatSnapshotName(
		nameBuffer[:], header.LastIncludedIndex, false,
	)
	if err != nil {
		return FileInfo{}, err
	}
	finalName := string(nameBuffer[:n])

	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}
	owned, err = ops.create(temporaryName)
	if err != nil {
		return FileInfo{}, err
	}

	written, err := ops.write(
		ctx, owned, opts.Budget, header, stableSource,
	)
	if err != nil {
		return FileInfo{}, err
	}

	validated, err := ops.read(
		ctx, owned, opts.Budget, expected, discardSnapshotBody{},
	)
	if err != nil {
		return FileInfo{}, err
	}
	if validated != written {
		return FileInfo{}, ErrInvalidEncoding
	}

	current, err := dir.StatRegular(temporaryName)
	if err != nil {
		return FileInfo{}, err
	}
	if !current.Identity.Same(validated.Identity) {
		return FileInfo{}, ErrIdentityMismatch
	}
	if current.Size != validated.Size {
		return FileInfo{}, ErrInvalidEncoding
	}
	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}

	// No context checks follow this boundary. Even cancellation during
	// publication must not skip its synchronization sequence.
	mayHavePublished = true
	if err := ops.publish(owned, finalName); err != nil {
		return FileInfo{}, err
	}

	// Deferred closure is part of the result: its failure zeros result
	// and reports uncertainty even after successful durable publication.
	return validated, nil
}

// discardSnapshotBody validates through ReadBody without retaining records.
// Canonical KV semantics remain guaranteed by the pinned production source;
// this sink does not reconstruct or activate a KV state.
type discardSnapshotBody struct{}

func (discardSnapshotBody) Begin(StateMetadata) error      { return nil }
func (discardSnapshotBody) AddEntry(KVRecord) error        { return nil }
func (discardSnapshotBody) AddSession(SessionRecord) error { return nil }

func inspectSnapshotPublication(
	ctx context.Context,
	dir *filesystem.Directory,
	opts PublishOptions,
	proposed Header,
	expected FileIdentity,
	ops snapshotPublishIO,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	names, err := dir.ReadEntries(opts.MaxDirectoryEntries)
	if err != nil {
		return err
	}
	sort.Strings(names)

	var published uint64
	var previousIndex, previousTerm uint64

	for position, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		if position > 0 && names[position-1] == name {
			return ErrUnexpectedArtifact
		}

		kind, index, err := classifySnapshotArtifact(name)
		if err != nil {
			return errors.Join(ErrUnexpectedArtifact, err)
		}
		switch kind {
		case snapshotArtifactUnrelated:
			continue
		case snapshotArtifactTemporary:
			return ErrUnexpectedArtifact
		}

		published++
		if published > opts.MaxPublishedSnapshots {
			return ErrSnapshotLimitExceeded
		}

		observed, err := dir.StatRegular(name)
		if err != nil {
			return err
		}
		file, err := dir.OpenRegular(name, filesystem.AccessReadOnly)
		if err != nil {
			return err
		}

		info, readErr := ops.read(
			ctx, file, opts.Budget, expected, discardSnapshotBody{},
		)
		closeErr := ops.close(file)
		if err := errors.Join(readErr, closeErr); err != nil {
			return err
		}

		if !observed.Identity.Same(info.Identity) {
			return ErrIdentityMismatch
		}
		if observed.Size != info.Size ||
			info.Header.LastIncludedIndex != index {
			return ErrInvalidEncoding
		}
		if previousIndex != 0 &&
			(index <= previousIndex ||
				info.Header.LastIncludedTerm < previousTerm) {
			return ErrInvalidEncoding
		}

		current, err := dir.StatRegular(name)
		if err != nil {
			return err
		}
		if !current.Identity.Same(info.Identity) {
			return ErrIdentityMismatch
		}
		if current.Size != info.Size {
			return ErrInvalidEncoding
		}

		previousIndex = index
		previousTerm = info.Header.LastIncludedTerm
	}

	if published != 0 &&
		(proposed.LastIncludedIndex <= previousIndex ||
			proposed.LastIncludedTerm < previousTerm) {
		return ErrInvalidEncoding
	}
	if published >= opts.MaxPublishedSnapshots {
		return ErrSnapshotLimitExceeded
	}

	// Publication temporarily adds both the temporary and final names.
	count := uint64(len(names))
	if opts.MaxDirectoryEntries < 2 ||
		count > opts.MaxDirectoryEntries-2 {
		return filesystem.ErrEntryLimitExceeded
	}
	return nil
}
