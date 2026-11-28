package storage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

var (
	// ErrInvalidOptions identifies invalid local storage configuration or arguments.
	ErrInvalidOptions = errors.New("storage: invalid options")

	// ErrUninitialized identifies a directory with no database artifacts.
	ErrUninitialized = errors.New("storage: uninitialized")

	// ErrAlreadyInitialized prevents initialization over existing artifacts.
	// It does not establish that those artifacts form a valid database.
	ErrAlreadyInitialized = errors.New("storage: database artifacts already exist")

	// ErrUnexpectedArtifact identifies a prohibited directory entry.
	ErrUnexpectedArtifact = errors.New("storage: unexpected artifact")

	// ErrIncompleteInitialization identifies missing required artifacts.
	// It does not prove whether initialization was interrupted or files deleted.
	ErrIncompleteInitialization = errors.New("storage: required artifacts missing")

	// ErrInvalidTemporaryArtifact identifies malformed temporary artifact names.
	ErrInvalidTemporaryArtifact = errors.New("storage: invalid temporary artifact")

	// ErrTemporaryArtifactLimitExceeded identifies excessive temporary artifacts.
	ErrTemporaryArtifactLimitExceeded = errors.New(
		"storage: temporary artifact limit exceeded",
	)
)

// Options contains local operating limits and a borrowed shared budget.
//
// These limits do not change deterministic state-machine semantics.
type Options struct {
	SegmentTarget         uint64
	MaxSegments           uint64
	MaxWALBytes           uint64
	MaxDirectoryEntries   uint64
	MaxTemporaryArtifacts uint64
	Budget                *resource.Budget
}

// DefaultOptions returns explicit defaults using the supplied budget.
//
// It performs no I/O, allocation of payload buffers, reservation, or discovery.
// A nil budget remains nil and will fail configuration validation.
func DefaultOptions(budget *resource.Budget) Options {
	return Options{
		SegmentTarget:         67108864,
		MaxSegments:           64,
		MaxWALBytes:           4294967296,
		MaxDirectoryEntries:   128,
		MaxTemporaryArtifacts: 16,
		Budget:                budget,
	}
}

func validateOptions(opts Options) error {
	const maximumOffset = uint64(1<<63 - 1)
	maxInt := uint64(^uint(0) >> 1)

	if opts.Budget == nil ||
		opts.SegmentTarget < wal.MinSegmentTarget ||
		opts.SegmentTarget > maximumOffset ||
		opts.MaxSegments == 0 || opts.MaxSegments > maxInt ||
		opts.MaxWALBytes == 0 ||
		opts.MaxDirectoryEntries == 0 || opts.MaxDirectoryEntries > maxInt ||
		opts.MaxTemporaryArtifacts == 0 {
		return ErrInvalidOptions
	}
	return nil
}

func (opts Options) writerOptions() wal.WriterOptions {
	return wal.WriterOptions{
		SegmentTarget:         opts.SegmentTarget,
		MaxSegments:           opts.MaxSegments,
		MaxWALBytes:           opts.MaxWALBytes,
		MaxDirectoryEntries:   opts.MaxDirectoryEntries,
		MaxTemporaryArtifacts: opts.MaxTemporaryArtifacts,
		Budget:                opts.Budget,
	}
}

type artifactKind uint8

const (
	artifactLock artifactKind = iota + 1
	artifactIdentity
	artifactSemantics
	artifactSegment
	artifactIdentityTemporary
	artifactSemanticsTemporary
	artifactSegmentTemporary
)

type artifactName struct {
	kind      artifactKind
	number    uint64
	finalName string
}

type artifactFile struct {
	name string
	info filesystem.FileInfo
}

type segmentArtifact struct {
	file   artifactFile
	number uint64
}

type temporaryArtifact struct {
	file      artifactFile
	finalName string
}

type directoryInventory struct {
	entryCount        uint64
	lockPresent       bool
	identity          *artifactFile
	semantics         *artifactFile
	segments          []segmentArtifact
	temporaries       []temporaryArtifact
	publishedWALBytes uint64
}

// The discovery boundary exposes no content reads or filesystem mutations.
type inventoryAccess struct {
	list func(uint64) ([]string, error)
	stat func(string) (filesystem.FileInfo, error)
}

func inspectDirectory(
	ctx context.Context,
	dir *filesystem.Directory,
	opts Options,
) (*directoryInventory, error) {
	if dir == nil {
		return nil, filesystem.ErrClosed
	}
	return inspectDirectoryWith(ctx, inventoryAccess{
		list: dir.ReadEntries,
		stat: dir.StatRegular,
	}, opts)
}

func inspectDirectoryWith(
	ctx context.Context,
	access inventoryAccess,
	opts Options,
) (*directoryInventory, error) {
	if ctx == nil || access.list == nil || access.stat == nil {
		return nil, ErrInvalidOptions
	}
	if err := validateOptions(opts); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	names, listErr := access.list(opts.MaxDirectoryEntries)
	if contextErr := ctx.Err(); contextErr != nil {
		return nil, errors.Join(contextErr, listErr)
	}
	if listErr != nil {
		return nil, fmt.Errorf("inspect directory entries: %w", listErr)
	}
	if uint64(len(names)) > opts.MaxDirectoryEntries {
		return nil, filesystem.ErrEntryLimitExceeded
	}

	inventory := &directoryInventory{
		entryCount: uint64(len(names)),
	}
	seen := make(map[string]bool, len(names))

	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if seen[name] {
			return nil, fmt.Errorf(
				"%w: duplicate entry %q", ErrUnexpectedArtifact, name,
			)
		}
		seen[name] = true

		classification, err := classifyArtifactName(name)
		if err != nil {
			return nil, err
		}
		if classification.kind == artifactLock {
			inventory.lockPresent = true
			continue
		}

		if classification.kind == artifactSegment &&
			uint64(len(inventory.segments)) >= opts.MaxSegments {
			return nil, wal.ErrSegmentLimitExceeded
		}
		if isTemporaryKind(classification.kind) &&
			uint64(len(inventory.temporaries)) >= opts.MaxTemporaryArtifacts {
			return nil, ErrTemporaryArtifactLimitExceeded
		}

		info, statErr := access.stat(name)
		if contextErr := ctx.Err(); contextErr != nil {
			return nil, errors.Join(contextErr, statErr)
		}
		if statErr != nil {
			return nil, fmt.Errorf(
				"%w: inspect %q: %w", ErrUnexpectedArtifact, name, statErr,
			)
		}
		if info.Size < 0 || !info.Identity.Same(info.Identity) {
			return nil, fmt.Errorf(
				"%w: invalid metadata for %q", ErrUnexpectedArtifact, name,
			)
		}

		file := artifactFile{name: name, info: info}
		switch classification.kind {
		case artifactIdentity:
			inventory.identity = &file

		case artifactSemantics:
			inventory.semantics = &file

		case artifactSegment:
			size := uint64(info.Size)
			if size > opts.MaxWALBytes-inventory.publishedWALBytes {
				return nil, wal.ErrWALSizeLimitExceeded
			}
			inventory.publishedWALBytes += size
			inventory.segments = append(inventory.segments, segmentArtifact{
				file:   file,
				number: classification.number,
			})

		case artifactIdentityTemporary,
			artifactSemanticsTemporary,
			artifactSegmentTemporary:
			inventory.temporaries = append(
				inventory.temporaries,
				temporaryArtifact{
					file:      file,
					finalName: classification.finalName,
				},
			)

		default:
			return nil, ErrUnexpectedArtifact
		}
	}

	if !inventory.lockPresent {
		return nil, fmt.Errorf("%w: missing LOCK entry", ErrUnexpectedArtifact)
	}

	sort.Slice(inventory.segments, func(i, j int) bool {
		return inventory.segments[i].number < inventory.segments[j].number
	})
	sort.Slice(inventory.temporaries, func(i, j int) bool {
		return inventory.temporaries[i].file.name <
			inventory.temporaries[j].file.name
	})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return inventory, nil
}

// checkInitializationEmpty permits only the ownership file.
func (inventory *directoryInventory) checkInitializationEmpty() error {
	if inventory == nil || !inventory.lockPresent {
		return ErrUnexpectedArtifact
	}
	if inventory.entryCount != 1 ||
		inventory.identity != nil || inventory.semantics != nil ||
		len(inventory.segments) != 0 || len(inventory.temporaries) != 0 {
		return ErrAlreadyInitialized
	}
	return nil
}

// checkRecoveryPresence checks names only, not metadata or WAL validity.
func (inventory *directoryInventory) checkRecoveryPresence() error {
	if inventory == nil || !inventory.lockPresent {
		return ErrUnexpectedArtifact
	}
	if inventory.identity == nil && inventory.semantics == nil &&
		len(inventory.segments) == 0 && len(inventory.temporaries) == 0 {
		return ErrUninitialized
	}
	if inventory.identity == nil || inventory.semantics == nil ||
		len(inventory.segments) == 0 {
		return ErrIncompleteInitialization
	}
	return nil
}

func classifyArtifactName(name string) (artifactName, error) {
	switch name {
	case "LOCK":
		return artifactName{kind: artifactLock}, nil
	case "IDENTITY":
		return artifactName{kind: artifactIdentity}, nil
	case "SEMANTICS":
		return artifactName{kind: artifactSemantics}, nil
	}

	switch {
	case strings.HasPrefix(name, ".identity-"):
		return classifyMetadataTemporary(
			name, ".identity-", "IDENTITY", artifactIdentityTemporary,
		)
	case strings.HasPrefix(name, ".semantics-"):
		return classifyMetadataTemporary(
			name, ".semantics-", "SEMANTICS", artifactSemanticsTemporary,
		)
	case strings.HasPrefix(name, ".segment-"):
		return classifySegmentTemporary(name)
	case strings.HasSuffix(name, ".wal"):
		number, err := wal.ParseSegmentName(name)
		if err != nil {
			return artifactName{}, fmt.Errorf(
				"%w: %q: %w", ErrUnexpectedArtifact, name, err,
			)
		}
		return artifactName{
			kind:   artifactSegment,
			number: number,
		}, nil
	default:
		return artifactName{}, fmt.Errorf(
			"%w: %q", ErrUnexpectedArtifact, name,
		)
	}
}

func classifyMetadataTemporary(
	name string,
	prefix string,
	finalName string,
	kind artifactKind,
) (artifactName, error) {
	if len(name) != len(prefix)+32+4 ||
		!strings.HasSuffix(name, ".tmp") ||
		!lowerHexToken(name[len(prefix):len(prefix)+32]) {
		return artifactName{}, fmt.Errorf(
			"%w: %q", ErrInvalidTemporaryArtifact, name,
		)
	}
	return artifactName{kind: kind, finalName: finalName}, nil
}

func classifySegmentTemporary(name string) (artifactName, error) {
	const prefix = ".segment-"
	numberStart := len(prefix)
	numberEnd := numberStart + 20
	tokenStart := numberEnd + 1
	tokenEnd := tokenStart + 32

	if len(name) != tokenEnd+4 || name[numberEnd] != '-' ||
		name[tokenEnd:] != ".tmp" ||
		!lowerHexToken(name[tokenStart:tokenEnd]) {
		return artifactName{}, fmt.Errorf(
			"%w: %q", ErrInvalidTemporaryArtifact, name,
		)
	}

	finalName := name[numberStart:numberEnd] + ".wal"
	number, err := wal.ParseSegmentName(finalName)
	if err != nil {
		return artifactName{}, fmt.Errorf(
			"%w: %q: %w", ErrInvalidTemporaryArtifact, name, err,
		)
	}
	return artifactName{
		kind:      artifactSegmentTemporary,
		number:    number,
		finalName: finalName,
	}, nil
}

func lowerHexToken(token string) bool {
	if len(token) != 32 {
		return false
	}
	for index := range token {
		value := token[index]
		if !((value >= '0' && value <= '9') ||
			(value >= 'a' && value <= 'f')) {
			return false
		}
	}
	return true
}

func isTemporaryKind(kind artifactKind) bool {
	return kind == artifactIdentityTemporary ||
		kind == artifactSemanticsTemporary ||
		kind == artifactSegmentTemporary
}
