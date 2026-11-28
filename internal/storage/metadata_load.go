package storage

import (
	"context"
	"errors"
	"fmt"
	"io"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
)

var (
	// ErrMetadataMismatch identifies disagreement between metadata anchors.
	ErrMetadataMismatch = errors.New("storage: metadata identity mismatch")

	// ErrRecoveryTargetChanged identifies a changed validated filesystem target.
	ErrRecoveryTargetChanged = errors.New("storage: recovery target changed")
)

// Metadata contains independently validated database metadata.
//
// Both fields contain value copies and retain no decoding-buffer references.
type Metadata struct {
	Identity  Identity
	Semantics Semantics
}

type validatedMetadata struct {
	value     Metadata
	identity  artifactFile
	semantics artifactFile
}

// This consuming boundary permits read and cleanup fault injection.
// It deliberately provides no filesystem mutation methods.
type metadataReadFile interface {
	ReadAt([]byte, int64) (int, error)
	Info() (filesystem.FileInfo, error)
	Close() error
}

type metadataReadAccess struct {
	open func(string) (metadataReadFile, error)
	stat func(string) (filesystem.FileInfo, error)
}

func loadMetadata(
	ctx context.Context,
	dir *filesystem.Directory,
	inventory *directoryInventory,
	budget *resource.Budget,
) (*validatedMetadata, error) {
	if dir == nil {
		return nil, filesystem.ErrClosed
	}
	return loadMetadataWith(ctx, metadataReadAccess{
		open: func(name string) (metadataReadFile, error) {
			return dir.OpenRegular(name, filesystem.AccessReadOnly)
		},
		stat: dir.StatRegular,
	}, inventory, budget)
}

func loadMetadataWith(
	ctx context.Context,
	access metadataReadAccess,
	inventory *directoryInventory,
	budget *resource.Budget,
) (*validatedMetadata, error) {
	if ctx == nil || budget == nil ||
		access.open == nil || access.stat == nil {
		return nil, ErrInvalidOptions
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := inventory.checkRecoveryPresence(); err != nil {
		return nil, err
	}

	// Copy observations so this result does not retain inventory pointers.
	identityFile := *inventory.identity
	semanticsFile := *inventory.semantics
	if identityFile.name != "IDENTITY" ||
		semanticsFile.name != "SEMANTICS" {
		return nil, ErrUnexpectedArtifact
	}

	reservation, err := budget.Acquire(SemanticsSize)
	if err != nil {
		return nil, fmt.Errorf("reserve metadata scratch: %w", err)
	}
	scratch := make([]byte, SemanticsSize)
	defer func() {
		scratch = nil
		reservation.Release()
	}()

	if err := readMetadataFile(
		ctx, access, identityFile, scratch[:IdentitySize],
	); err != nil {
		return nil, fmt.Errorf("load IDENTITY: %w", err)
	}
	identity, err := DecodeIdentity(scratch[:IdentitySize])
	if err != nil {
		return nil, fmt.Errorf("decode IDENTITY: %w", err)
	}

	if err := readMetadataFile(
		ctx, access, semanticsFile, scratch,
	); err != nil {
		return nil, fmt.Errorf("load SEMANTICS: %w", err)
	}
	semantics, err := DecodeSemantics(scratch)
	if err != nil {
		return nil, fmt.Errorf("decode SEMANTICS: %w", err)
	}
	if identity.DatabaseID != semantics.DatabaseID {
		return nil, ErrMetadataMismatch
	}

	// Recheck both names after both reads. In particular, IDENTITY may have
	// changed while SEMANTICS was being read.
	for _, observed := range []artifactFile{identityFile, semanticsFile} {
		if err := checkMetadataName(ctx, access, observed); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return &validatedMetadata{
		value: Metadata{
			Identity:  identity,
			Semantics: semantics,
		},
		identity:  identityFile,
		semantics: semanticsFile,
	}, nil
}

func readMetadataFile(
	ctx context.Context,
	access metadataReadAccess,
	observed artifactFile,
	dst []byte,
) (resultErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !observed.info.Identity.Same(observed.info.Identity) ||
		observed.info.Size < 0 {
		return ErrRecoveryTargetChanged
	}
	if observed.info.Size < int64(len(dst)) {
		return io.ErrUnexpectedEOF
	}
	if observed.info.Size != int64(len(dst)) {
		return ErrInvalidEncoding
	}

	file, openErr := access.open(observed.name)
	// Preserve ownership even if an injected opener returns a handle and error.
	if file != nil {
		defer func() {
			if err := file.Close(); err != nil {
				resultErr = errors.Join(
					resultErr,
					fmt.Errorf("close %s: %w", observed.name, err),
				)
			}
		}()
	}
	if openErr != nil {
		return openErr
	}
	if file == nil {
		return filesystem.ErrClosed
	}

	if err := checkMetadataDescriptor(ctx, file, observed); err != nil {
		return err
	}
	if err := checkMetadataName(ctx, access, observed); err != nil {
		return err
	}

	n, readErr := file.ReadAt(dst, 0)
	if err := ctx.Err(); err != nil {
		return errors.Join(err, readErr)
	}
	if n != len(dst) {
		return errors.Join(
			ErrRecoveryTargetChanged,
			io.ErrUnexpectedEOF,
			readErr,
		)
	}
	// ReaderAt permits a full read to return EOF. Other errors remain fatal.
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return readErr
	}

	if err := checkMetadataDescriptor(ctx, file, observed); err != nil {
		return err
	}
	return checkMetadataName(ctx, access, observed)
}

func checkMetadataDescriptor(
	ctx context.Context,
	file metadataReadFile,
	observed artifactFile,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	current, err := file.Info()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return compareMetadataObservation(observed, current)
}

func checkMetadataName(
	ctx context.Context,
	access metadataReadAccess,
	observed artifactFile,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	current, err := access.stat(observed.name)
	if err != nil {
		return fmt.Errorf(
			"%w: inspect %s: %w",
			ErrRecoveryTargetChanged, observed.name, err,
		)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return compareMetadataObservation(observed, current)
}

func compareMetadataObservation(
	observed artifactFile,
	current filesystem.FileInfo,
) error {
	if !observed.info.Identity.Same(current.Identity) ||
		observed.info.Size != current.Size {
		return fmt.Errorf(
			"%w: %s", ErrRecoveryTargetChanged, observed.name,
		)
	}
	return nil
}
