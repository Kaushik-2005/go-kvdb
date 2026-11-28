package storage

import (
	"context"
	"errors"
	"fmt"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

// redundantTemporary records a validates relationship, not repair authority.
//
// Sizes describe the pre-repair observations. Truncating a shared active
// segment later changes the size visible through both linked names.
type redundantTemporary struct {
	temporary artifactFile
	final     artifactFile
}

func validateTemporaryArtifacts(
	ctx context.Context,
	dir *filesystem.Directory,
	inventory *directoryInventory,
	metadata *validatedMetadata,
	scan *wal.ScanResult,
) ([]redundantTemporary, error) {
	if dir == nil {
		return nil, filesystem.ErrClosed
	}
	return validateTemporaryArtifactsWith(
		ctx, dir.StatRegular, inventory, metadata, scan,
	)
}

// Only metadata inspection is available at this consuming boundary.
// It cannot remove, truncate, synchronize, or open files.
func validateTemporaryArtifactsWith(
	ctx context.Context,
	stat func(string) (filesystem.FileInfo, error),
	inventory *directoryInventory,
	metadata *validatedMetadata,
	scan *wal.ScanResult,
) ([]redundantTemporary, error) {
	if ctx == nil || stat == nil || metadata == nil || scan == nil {
		return nil, ErrInvalidOptions
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := inventory.checkRecoveryPresence(); err != nil {
		return nil, err
	}

	// Successful metadata loading and scanning are trusted internal inputs.
	// Check that their observations belong to this directory inventory.
	if metadata.identity.name != "IDENTITY" ||
		metadata.semantics.name != "SEMANTICS" ||
		inventory.identity.name != "IDENTITY" ||
		inventory.semantics.name != "SEMANTICS" {
		return nil, ErrUnexpectedArtifact
	}
	if err := compareMetadataObservation(
		metadata.identity, inventory.identity.info,
	); err != nil {
		return nil, err
	}
	if err := compareMetadataObservation(
		metadata.semantics, inventory.semantics.info,
	); err != nil {
		return nil, err
	}
	if scan.SegmentCount() != len(inventory.segments) {
		return nil, ErrRecoveryTargetChanged
	}

	finals := map[string]artifactFile{
		"IDENTITY":  metadata.identity,
		"SEMANTICS": metadata.semantics,
	}
	for index, observed := range inventory.segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		segment, err := scan.Segment(index)
		if err != nil {
			return nil, err
		}
		if segment.Name != observed.file.name ||
			segment.Number != observed.number ||
			!segment.Identity.Same(observed.file.info.Identity) ||
			segment.ObservedSize != observed.file.info.Size {
			return nil, fmt.Errorf(
				"%w: scanned segment %d",
				ErrRecoveryTargetChanged, segment.Number,
			)
		}
		if _, exists := finals[segment.Name]; exists {
			return nil, ErrRecoveryTargetChanged
		}
		finals[segment.Name] = artifactFile{
			name: segment.Name,
			info: filesystem.FileInfo{
				Identity: segment.Identity,
				Size:     segment.ObservedSize,
			},
		}
	}

	// This is bounded bookkeeping, not an owned payload-buffer allocation.
	// Directory inspected already enforced the temporary-artifact limit.
	var candidates []redundantTemporary
	seen := make(map[string]bool)
	for _, temporary := range inventory.temporaries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := temporary.file.name
		classification, err := classifyArtifactName(name)
		if err != nil {
			return nil, fmt.Errorf(
				"%w: %w", ErrInvalidTemporaryArtifact, err,
			)
		}
		if !isTemporaryKind(classification.kind) ||
			classification.finalName != temporary.finalName ||
			seen[name] {
			return nil, fmt.Errorf(
				"%w: inconsistent temporary name %q",
				ErrInvalidTemporaryArtifact, name,
			)
		}
		seen[name] = true

		final, exists := finals[temporary.finalName]
		if !exists {
			return nil, fmt.Errorf(
				"%w: %q has no validated final file",
				ErrInvalidTemporaryArtifact, name,
			)
		}
		if !temporary.file.info.Identity.Same(final.info.Identity) ||
			temporary.file.info.Size != final.info.Size {
			return nil, fmt.Errorf(
				"%w: %q does not reference its validated final file",
				ErrInvalidTemporaryArtifact, name,
			)
		}

		candidate := redundantTemporary{
			temporary: temporary.file,
			final:     final,
		}
		if err := checkTemporaryRelationship(ctx, stat, candidate); err != nil {
			return nil, err
		}
		candidates = append(candidates, candidate)
	}

	// A later inspection may have exposed an earlier target to a change.
	// Recheck every candidate before publishing any of them to the caller.
	for _, candidate := range candidates {
		if err := checkTemporaryRelationship(ctx, stat, candidate); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return candidates, nil
}

func checkTemporaryRelationship(
	ctx context.Context,
	stat func(string) (filesystem.FileInfo, error),
	candidate redundantTemporary,
) error {
	for _, observed := range []artifactFile{
		candidate.temporary, candidate.final,
	} {
		if err := ctx.Err(); err != nil {
			return err
		}
		current, statErr := stat(observed.name)
		if err := ctx.Err(); err != nil {
			return errors.Join(err, statErr)
		}
		if statErr != nil {
			return fmt.Errorf(
				"%w: %w: inspect %q: %w",
				ErrInvalidTemporaryArtifact,
				ErrRecoveryTargetChanged,
				observed.name,
				statErr,
			)
		}
		if err := compareMetadataObservation(observed, current); err != nil {
			return fmt.Errorf("%w: %w",
				ErrInvalidTemporaryArtifact, err)
		}
	}
	return nil
}
