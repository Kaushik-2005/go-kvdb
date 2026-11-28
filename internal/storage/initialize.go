package storage

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

const (
	initializationScratchSize = wal.SegmentPrefixSize +
		wal.SegmentDescriptorPayloadSize

	initialSegmentName = "00000000000000000001.wal"
)

type initializationFile interface {
	ReadAt([]byte, int64) (int, error)
	WriteAt([]byte, int64) (int, error)
	Info() (filesystem.FileInfo, error)
	Close() error

	nativeFile() *filesystem.File
}

type initializationHandle struct {
	*filesystem.File
}

func (f *initializationHandle) nativeFile() *filesystem.File {
	return f.File
}

// These boundaries cover randomness, initial-file I/O, publication, and
// writer handoff. Directory ownership and inspection remain concrete.
type initializationAccess struct {
	random func([]byte) (int, error)
	create func(*filesystem.Directory, string) (initializationFile, error)

	publish func(
		*filesystem.Directory,
		initializationFile,
		string,
	) error

	openWriter func(
		*wal.WriterPreparation,
		*filesystem.Directory,
		wal.WriterState,
	) (storageLog, error)
}

func nativeInitializationAccess() initializationAccess {
	return initializationAccess{
		random: rand.Read,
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
			finalName string,
		) error {
			return dir.PublishNew(file.nativeFile(), finalName)
		},
		openWriter: func(
			preparation *wal.WriterPreparation,
			dir *filesystem.Directory,
			state wal.WriterState,
		) (storageLog, error) {
			log, err := preparation.Open(dir, state)
			if log == nil {
				return nil, err
			}
			return log, err
		},
	}
}

// InitializeStandalone explicitly creates a new standalone database.
//
// The directory must already exist. Only an existing unlocked LOCK file is
// permitted. This function never overwrites, removes, adopts, or repairs
// existing artifacts.
//
// Success durably publishes IDENTITY, SEMANTICS, and segment 1, then transfers
// ownership into Storage. Failure preserves artifacts and closes acquired
// resources without rollback. The supplied budget remains caller-owned.
func InitializeStandalone(
	ctx context.Context,
	path string,
	opts Options,
) (*Storage, error) {
	return initializeStandaloneWith(
		ctx, path, opts, nativeInitializationAccess(),
	)
}

func initializeStandaloneWith(
	ctx context.Context,
	path string,
	opts Options,
	access initializationAccess,
) (_ *Storage, resultErr error) {
	if ctx == nil || access.random == nil || access.create == nil ||
		access.publish == nil || access.openWriter == nil {
		return nil, ErrInvalidOptions
	}
	if err := validateOptions(opts); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	directory, err := filesystem.AcquireDirectory(path)
	if err != nil {
		return nil, err
	}

	var preparation *wal.WriterPreparation
	var workspaceLease *resource.Reservation
	var workspace []byte
	var temporary initializationFile
	var log storageLog
	transferred := false
	defer func() {
		if temporary != nil {
			resultErr = errors.Join(resultErr, temporary.Close())
		}
		if !transferred && log != nil {
			resultErr = errors.Join(resultErr, log.Close())
		}
		workspace = nil
		workspaceLease.Release()
		if preparation != nil {
			preparation.Close()
		}
		if !transferred {
			resultErr = errors.Join(resultErr, directory.Close())
		}
	}()

	inventory, err := inspectDirectory(ctx, directory, opts)
	if err != nil {
		return nil, err
	}
	if err := inventory.checkInitializationEmpty(); err != nil {
		return nil, err
	}
	if opts.MaxWALBytes < wal.SegmentPrefixSize {
		return nil, wal.ErrWALSizeLimitExceeded
	}
	if opts.MaxDirectoryEntries < 5 {
		return nil, wal.ErrDirectoryEntryLimitExceeded
	}

	preparation, err = wal.PrepareStandaloneWriter(opts.writerOptions())
	if err != nil {
		return nil, fmt.Errorf("reserve initial writer: %w", err)
	}
	workspaceLease, err = opts.Budget.Acquire(initializationScratchSize)
	if err != nil {
		return nil, fmt.Errorf("reserve initialization workspace: %w", err)
	}
	workspace = make([]byte, initializationScratchSize)

	var databaseID [16]byte
	for databaseID == ([16]byte{}) {
		if err := readInitializationRandom(
			ctx, access.random, databaseID[:],
		); err != nil {
			return nil, err
		}
	}
	metadata := Metadata{
		Identity: Identity{
			Mode:       ModeStandalone,
			DatabaseID: databaseID,
		},
		Semantics: Semantics{
			ProfileID:  supportedProfile,
			DatabaseID: databaseID,
		},
	}

	kinds := [3]artifactKind{
		artifactIdentity, artifactSemantics, artifactSegment,
	}
	finalNames := [3]string{
		"IDENTITY", "SEMANTICS", initialSegmentName,
	}
	prefixes := [3]string{
		".identity-", ".semantics-",
		".segment-00000000000000000001-",
	}
	var temporaryNames [3]string
	for index := range temporaryNames {
		var token [16]byte
		if err := readInitializationRandom(
			ctx, access.random, token[:],
		); err != nil {
			return nil, err
		}
		var encoded [32]byte
		hex.Encode(encoded[:], token[:])
		temporaryNames[index] = prefixes[index] + string(encoded[:]) + ".tmp"
	}

	var published [3]artifactFile
	for index, kind := range kinds {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		size, err := encodeInitializationArtifact(workspace, kind, metadata)
		if err != nil {
			return nil, errors.Join(ErrStorageInvariant, err)
		}
		data := workspace[:size]

		temporary, err = access.create(directory, temporaryNames[index])
		if err != nil {
			return nil, fmt.Errorf("create initialization temporary: %w", err)
		}
		if temporary == nil {
			return nil, ErrStorageInvariant
		}
		initial, err := temporary.Info()
		if err != nil {
			return nil, err
		}
		if initial.Size != 0 || !initial.Identity.Same(initial.Identity) {
			return nil, ErrStorageInvariant
		}
		observed := artifactFile{
			name: temporaryNames[index],
			info: initial,
		}
		if err := checkInitializationFile(
			ctx, directory, temporary, observed,
		); err != nil {
			return nil, err
		}

		n, writeErr := temporary.WriteAt(data, 0)
		if writeErr != nil {
			return nil, writeErr
		}
		if n != len(data) {
			return nil, io.ErrShortWrite
		}
		observed.info.Size = int64(size)
		if err := checkInitializationFile(
			ctx, directory, temporary, observed,
		); err != nil {
			return nil, err
		}

		// Reuse the workspace for read-back validation. Clear it first so
		// unfilled bytes cannot retain the earlier encoded representation.
		clear(data)
		n, readErr := temporary.ReadAt(data, 0)
		if err := ctx.Err(); err != nil {
			return nil, errors.Join(err, readErr)
		}
		if n != len(data) {
			return nil, errors.Join(io.ErrUnexpectedEOF, readErr)
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return nil, readErr
		}
		if err := validateInitializationArtifact(data, kind, metadata); err != nil {
			return nil, err
		}
		if err := checkInitializationFile(
			ctx, directory, temporary, observed,
		); err != nil {
			return nil, err
		}

		// Publication completes its own synchronization sequence without
		// cancellation interrupting it between namespace operations.
		if err := access.publish(
			directory, temporary, finalNames[index],
		); err != nil {
			return nil, fmt.Errorf("publish %s: %w", finalNames[index], err)
		}
		observed.name = finalNames[index]
		if err := checkInitializationFile(
			ctx, directory, temporary, observed,
		); err != nil {
			return nil, err
		}
		published[index] = observed

		file := temporary
		temporary = nil
		if err := file.Close(); err != nil {
			return nil, fmt.Errorf("close published %s: %w", observed.name, err)
		}
	}

	expected := &directoryInventory{
		entryCount:  4,
		lockPresent: true,
		identity:    &published[0],
		semantics:   &published[1],
		segments: []segmentArtifact{
			{file: published[2], number: 1},
		},
		publishedWALBytes: wal.SegmentPrefixSize,
	}
	current, err := inspectDirectory(ctx, directory, opts)
	if err != nil {
		return nil, err
	}
	if err := compareRecoveryInventories(expected, current); err != nil {
		return nil, err
	}

	workspace = nil
	workspaceLease.Release()
	workspaceLease = nil

	state := wal.WriterState{
		DatabaseID:       databaseID,
		DirectoryEntries: 4,
		Segments: []wal.SegmentInfo{
			{
				Name:              initialSegmentName,
				Number:            1,
				Identity:          published[2].info.Identity,
				ObservedSize:      wal.SegmentPrefixSize,
				FirstCommandIndex: 1,
				ValidatedEnd:      wal.SegmentPrefixSize,
			},
		},
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	log, err = access.openWriter(preparation, directory, state)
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
		directory: directory,
		log:       log,
		metadata:  metadata,
		phase:     storageUsable,
	}
	transferred = true
	return storage, nil
}

func readInitializationRandom(
	ctx context.Context,
	read func([]byte) (int, error),
	dst []byte,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := read(dst)
	if contextErr := ctx.Err(); contextErr != nil {
		return errors.Join(contextErr, err)
	}
	if err != nil {
		return err
	}
	if n < 0 || n > len(dst) {
		return ErrStorageInvariant
	}
	if n != len(dst) {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func checkInitializationFile(
	ctx context.Context,
	directory *filesystem.Directory,
	file initializationFile,
	observed artifactFile,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := file.Info()
	if err != nil {
		return err
	}
	if err := compareMetadataObservation(observed, info); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	named, err := directory.StatRegular(observed.name)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return compareMetadataObservation(observed, named)
}

func encodeInitializationArtifact(
	workspace []byte,
	kind artifactKind,
	metadata Metadata,
) (int, error) {
	switch kind {
	case artifactIdentity:
		return EncodeIdentity(workspace, metadata.Identity)
	case artifactSemantics:
		return EncodeSemantics(workspace, metadata.Semantics)
	case artifactSegment:
		if len(workspace) < initializationScratchSize {
			return 0, io.ErrShortBuffer
		}
		if _, err := wal.EncodeFileHeader(
			workspace[:wal.FileHeaderSize],
			wal.FileHeader{Mode: wal.StandaloneMode},
		); err != nil {
			return 0, err
		}
		// This payload does not overlap the record destination.
		payload := workspace[wal.SegmentPrefixSize:initializationScratchSize]
		if _, err := wal.EncodeSegmentDescriptorPayload(
			payload,
			wal.SegmentDescriptor{
				DatabaseID:        metadata.Identity.DatabaseID,
				SegmentNumber:     1,
				FirstCommandIndex: 1,
			},
		); err != nil {
			return 0, err
		}
		if _, err := wal.EncodeRecord(
			workspace[wal.FileHeaderSize:wal.SegmentPrefixSize],
			wal.Record{
				Type:    wal.RecordSegmentDescriptor,
				Payload: payload,
			},
		); err != nil {
			return 0, err
		}
		return wal.SegmentPrefixSize, nil
	default:
		return 0, ErrStorageInvariant
	}
}

func validateInitializationArtifact(
	src []byte,
	kind artifactKind,
	metadata Metadata,
) error {
	switch kind {
	case artifactIdentity:
		value, err := DecodeIdentity(src)
		if err != nil {
			return err
		}
		if value != metadata.Identity {
			return ErrStorageInvariant
		}
	case artifactSemantics:
		value, err := DecodeSemantics(src)
		if err != nil {
			return err
		}
		if value != metadata.Semantics {
			return ErrStorageInvariant
		}
	case artifactSegment:
		if len(src) != wal.SegmentPrefixSize {
			return ErrStorageInvariant
		}
		if _, err := wal.DecodeFileHeader(src[:wal.FileHeaderSize]); err != nil {
			return err
		}
		record, err := wal.DecodeRecordView(src[wal.FileHeaderSize:])
		if err != nil {
			return err
		}
		if record.Type != wal.RecordSegmentDescriptor {
			return ErrStorageInvariant
		}
		descriptor, err := wal.DecodeSegmentDescriptorPayload(record.Payload)
		if err != nil {
			return err
		}
		expected := wal.SegmentDescriptor{
			DatabaseID:        metadata.Identity.DatabaseID,
			SegmentNumber:     1,
			FirstCommandIndex: 1,
		}
		if descriptor != expected {
			return ErrStorageInvariant
		}
	default:
		return ErrStorageInvariant
	}
	return nil
}
