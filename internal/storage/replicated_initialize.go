package storage

import (
	"context"
	"errors"
	"io"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/raftstate"
	"go-kvdb/internal/storage/wal"
)

const (
	replicatedInitialHardName = "hardstate-00000000000000000001.meta"
	replicatedInitialLogName  = "raftlog-00000000000000000001.wal"
	replicatedInitialTempName = ".raftlog-00000000000000000001.wal.tmp"
)

type replicatedInitializationAccess struct {
	create func(*filesystem.Directory, string) (initializationFile, error)

	publish func(
		*filesystem.Directory,
		initializationFile,
		string,
	) error

	openWriter func(
		*wal.RaftWriterPreparation,
		*filesystem.Directory,
		wal.RaftWriterState,
	) (*wal.RaftLog, error)
}

func nativeReplicatedInitializationAccess() replicatedInitializationAccess {
	return replicatedInitializationAccess{
		create: func(
			dir *filesystem.Directory,
			name string,
		) (initializationFile, error) {
			file, err := dir.CreateExclusive(name)
			if file == nil {
				return nil, err
			}
			return &initializationHandle{File: file}, err
		},
		publish: func(
			dir *filesystem.Directory,
			file initializationFile,
			name string,
		) error {
			return dir.PublishNew(file.nativeFile(), name)
		},
		openWriter: func(
			preparation *wal.RaftWriterPreparation,
			dir *filesystem.Directory,
			state wal.RaftWriterState,
		) (*wal.RaftLog, error) {
			return preparation.Open(dir, state)
		},
	}
}

// InitializeReplicated initializes an existing empty or LOCK-only directory.
//
// It publishes generation-1 hard state with term zero and no vote, then an
// empty first journal segment. Expected identities come from configuration.
//
// It never resumes partial initialization, overwrites artifacts, migrates
// another database format, or activates a Raft node.
//
// Cancellation is honored before publication begins. After that boundary,
// durability processing and cleanup proceed without cancellation.
//
// Failure preserves artifacts and releases all component resources and
// directory ownership. A new recovery attempt may subsequently determine
// whether surviving artifacts form a recoverable database.
func InitializeReplicated(
	ctx context.Context,
	path string,
	opts ReplicatedOptions,
) (*ReplicatedStorage, error) {
	return initializeReplicatedWith(
		ctx, path, opts, nativeReplicatedInitializationAccess(),
	)
}

func initializeReplicatedWith(
	ctx context.Context,
	path string,
	opts ReplicatedOptions,
	access replicatedInitializationAccess,
) (_ *ReplicatedStorage, resultErr error) {
	if ctx == nil || path == "" || access.create == nil ||
		access.publish == nil || access.openWriter == nil {
		return nil, ErrInvalidOptions
	}
	opts = copyReplicatedOptions(opts)
	if err := validateReplicatedOptions(opts); err != nil {
		return nil, err
	}
	if opts.Writer.MaxDirectoryEntries < 4 {
		return nil, wal.ErrDirectoryEntryLimitExceeded
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	dir, err := filesystem.AcquireDirectory(path)
	if err != nil {
		return nil, err
	}

	var preparation *wal.RaftWriterPreparation
	var hard *raftstate.Store
	var journal *wal.RaftLog
	var temporary initializationFile
	transferred := false

	defer func() {
		if temporary != nil {
			resultErr = errors.Join(resultErr, temporary.Close())
		}
		if !transferred {
			resultErr = errors.Join(resultErr, journal.Close(), hard.Close())
		}
		preparation.Close()
		if !transferred {
			resultErr = errors.Join(resultErr, dir.Close())
		}
	}()

	if err := inspectReplicatedInitializationDirectory(
		ctx, dir, opts.Writer.MaxDirectoryEntries, nil,
	); err != nil {
		return nil, err
	}

	preparation, err = wal.PrepareReplicatedWriter(opts.Writer)
	if err != nil {
		return nil, err
	}

	destination := &ReplicatedStorage{
		options: copyReplicatedOptions(opts),
	}
	segments := make([]wal.RaftSegmentInfo, 1)
	expectedNamespace := &replicatedInventory{
		hardStates: make([]artifactFile, 1),
	}

	expectedHeader := wal.RaftFileHeader{
		DatabaseID:           opts.DatabaseID,
		NodeID:               opts.NodeID,
		SegmentNumber:        1,
		FirstJournalSequence: 1,
	}
	var header [wal.RaftFileHeaderSize]byte
	if _, err := wal.EncodeRaftFileHeader(header[:], expectedHeader); err != nil {
		return nil, errors.Join(ErrStorageInvariant, err)
	}

	// Last cancellation boundary. The hard-state initializer acquires its
	// scratch reservation before its first publication.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	durableCtx := context.WithoutCancel(ctx)

	hard, err = raftstate.Initialize(durableCtx, dir, raftstate.Options{
		DatabaseID:          opts.DatabaseID,
		NodeID:              opts.NodeID,
		MaxDirectoryEntries: opts.Writer.MaxDirectoryEntries,
		Budget:              opts.Writer.Budget,
	})
	if err != nil {
		return nil, err
	}
	if hard == nil {
		return nil, ErrStorageInvariant
	}

	record, err := hard.Current()
	if err != nil {
		return nil, err
	}
	if record != (raftstate.Record{
		DatabaseID: opts.DatabaseID,
		NodeID:     opts.NodeID,
		Generation: 1,
	}) {
		return nil, ErrStorageInvariant
	}

	hardInfo, err := dir.StatRegular(replicatedInitialHardName)
	if err != nil {
		return nil, err
	}
	if hardInfo.Size != raftstate.RecordSize ||
		!hardInfo.Identity.Same(hardInfo.Identity) {
		return nil, ErrRecoveryTargetChanged
	}
	expectedHard := artifactFile{
		name: replicatedInitialHardName,
		info: hardInfo,
	}
	expectedNamespace.hardStates[0] = expectedHard

	if err := inspectReplicatedInitializationDirectory(
		durableCtx, dir, opts.Writer.MaxDirectoryEntries, &expectedHard,
	); err != nil {
		return nil, err
	}

	temporary, err = access.create(dir, replicatedInitialTempName)
	if err != nil {
		return nil, err
	}
	if temporary == nil {
		return nil, ErrStorageInvariant
	}

	created, err := temporary.Info()
	if err != nil {
		return nil, err
	}
	if created.Size != 0 || !created.Identity.Same(created.Identity) ||
		created.Identity.Same(hardInfo.Identity) {
		return nil, ErrRecoveryTargetChanged
	}
	if err := verifyReplicatedInitialFile(
		dir, temporary, replicatedInitialTempName, created,
	); err != nil {
		return nil, err
	}

	n, err := temporary.WriteAt(header[:], 0)
	if n < 0 || n > len(header) {
		return nil, errors.Join(ErrStorageInvariant, err)
	}
	if err != nil {
		return nil, err
	}
	if n != len(header) {
		return nil, io.ErrShortWrite
	}

	expectedFile := filesystem.FileInfo{
		Identity: created.Identity,
		Size:     wal.RaftFileHeaderSize,
	}
	if err := verifyReplicatedInitialFile(
		dir, temporary, replicatedInitialTempName, expectedFile,
	); err != nil {
		return nil, err
	}

	n, err = temporary.ReadAt(header[:], 0)
	if n < 0 || n > len(header) {
		return nil, errors.Join(ErrStorageInvariant, err)
	}
	if n != len(header) {
		return nil, errors.Join(io.ErrUnexpectedEOF, err)
	}
	if err != nil {
		return nil, err
	}
	decoded, err := wal.DecodeRaftFileHeader(header[:])
	if err != nil {
		return nil, err
	}
	if decoded != expectedHeader {
		return nil, ErrStorageInvariant
	}

	if err := access.publish(dir, temporary, replicatedInitialLogName); err != nil {
		return nil, err
	}
	if err := verifyReplicatedInitialFile(
		dir, temporary, replicatedInitialLogName, expectedFile,
	); err != nil {
		return nil, err
	}

	// Consume ownership before the single close attempt.
	published := temporary
	temporary = nil
	if err := published.Close(); err != nil {
		return nil, err
	}

	segments[0] = wal.RaftSegmentInfo{
		Name:          replicatedInitialLogName,
		SegmentNumber: 1,
		Identity:      created.Identity,
		ObservedSize:  wal.RaftFileHeaderSize,
		FirstSequence: 1,
		ValidatedEnd:  wal.RaftFileHeaderSize,
	}

	inventory, err := inspectReplicatedNamespace(durableCtx, dir, opts.Writer)
	if err != nil {
		return nil, err
	}
	if err := verifyReplicatedFinishedInventory(
		inventory, expectedNamespace, segments,
	); err != nil {
		return nil, err
	}

	journal, err = access.openWriter(preparation, dir, wal.RaftWriterState{
		DatabaseID:       opts.DatabaseID,
		NodeID:           opts.NodeID,
		HardStateTerm:    0,
		Segments:         segments,
		LastSequence:     0,
		Terms:            nil,
		DirectoryEntries: uint64(len(inventory.names)),
	})
	if err != nil {
		return nil, err
	}
	if journal == nil {
		return nil, ErrStorageInvariant
	}

	destination.directory = dir
	destination.hard = hard
	destination.journal = journal
	transferred = true
	return destination, nil
}

func inspectReplicatedInitializationDirectory(
	ctx context.Context,
	dir *filesystem.Directory,
	limit uint64,
	hard *artifactFile,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	names, err := dir.ReadEntries(limit)
	if err != nil {
		return err
	}

	lockPresent, hardPresent := false, false
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		if name == "LOCK" {
			if lockPresent {
				return ErrUnexpectedArtifact
			}
			lockPresent = true
			continue
		}
		if hard == nil {
			return ErrAlreadyInitialized
		}
		if hardPresent || name != hard.name {
			return ErrRecoveryTargetChanged
		}
		current, err := dir.StatRegular(name)
		if err != nil {
			return errors.Join(ErrRecoveryTargetChanged, err)
		}
		if current.Size != hard.info.Size ||
			!current.Identity.Same(hard.info.Identity) {
			return ErrRecoveryTargetChanged
		}
		hardPresent = true
	}

	if !lockPresent || (hard != nil && !hardPresent) {
		return ErrRecoveryTargetChanged
	}
	return ctx.Err()
}

func verifyReplicatedInitialFile(
	dir *filesystem.Directory,
	file initializationFile,
	name string,
	expected filesystem.FileInfo,
) error {
	opened, err := file.Info()
	if err != nil {
		return err
	}
	named, err := dir.StatRegular(name)
	if err != nil {
		return errors.Join(ErrRecoveryTargetChanged, err)
	}
	if opened.Size != expected.Size || named.Size != expected.Size ||
		!opened.Identity.Same(expected.Identity) ||
		!named.Identity.Same(expected.Identity) {
		return ErrRecoveryTargetChanged
	}
	return nil
}
