package server

import (
	"errors"
	"strconv"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage"
)

// ErrInvalidStandaloneOptions identifies invalid standalone configuration.
var ErrInvalidStandaloneOptions = errors.New("server: invalid standalone options")

const (
	standaloneSemanticsProfile uint32 = 1

	// Approved standalone write-policy minimum. Server deliberately does
	// not import storage/wal to obtain WAL-specific constants.
	minimumStandaloneSegmentTarget uint64 = 135280
)

// StandaloneOptions contains local standalone operating limits.
//
// These settings do not alter deterministic profile-1 semantics.
// Zero values are invalid; defaults are supplied explicitly.
type StandaloneOptions struct {
	SegmentTarget           uint64
	MaxSegments             uint64
	MaxWALBytes             uint64
	MaxDirectoryEntries     uint64
	MaxTemporaryArtifacts   uint64
	MaxOwnedBytes           uint64
	MaxReservations         uint64
	MaxOutstandingResponses uint64
}

// DefaultStandaloneOptions returns explicit V1 defaults.
//
// It performs no I/O, constructs no budget, and allocates no payload buffers.
func DefaultStandaloneOptions() StandaloneOptions {
	base := storage.DefaultOptions(nil)
	return StandaloneOptions{
		SegmentTarget:           base.SegmentTarget,
		MaxSegments:             base.MaxSegments,
		MaxWALBytes:             base.MaxWALBytes,
		MaxDirectoryEntries:     base.MaxDirectoryEntries,
		MaxTemporaryArtifacts:   base.MaxTemporaryArtifacts,
		MaxOwnedBytes:           285212672,
		MaxReservations:         262144,
		MaxOutstandingResponses: 16,
	}
}

func validateStandaloneOptions(opts StandaloneOptions) error {
	maxInt := uint64(^uint(0) >> 1)
	const maximumOffset = uint64(1<<63 - 1)

	// The planned fixed response registry stores one pointer per slot.
	// Check representable table size before any later slice allocation.
	pointerBytes := uint64(strconv.IntSize / 8)

	if opts.SegmentTarget < minimumStandaloneSegmentTarget ||
		opts.SegmentTarget > maximumOffset ||
		opts.MaxSegments == 0 || opts.MaxSegments > maxInt ||
		opts.MaxWALBytes == 0 ||
		opts.MaxDirectoryEntries == 0 || opts.MaxDirectoryEntries > maxInt ||
		opts.MaxTemporaryArtifacts == 0 ||
		opts.MaxOwnedBytes == 0 ||
		opts.MaxReservations == 0 ||
		opts.MaxOutstandingResponses == 0 ||
		opts.MaxOutstandingResponses > maxInt/pointerBytes {
		return ErrInvalidStandaloneOptions
	}
	return nil
}

func (opts StandaloneOptions) storageOptions(
	budget *resource.Budget,
) storage.Options {
	return storage.Options{
		SegmentTarget:         opts.SegmentTarget,
		MaxSegments:           opts.MaxSegments,
		MaxWALBytes:           opts.MaxWALBytes,
		MaxDirectoryEntries:   opts.MaxDirectoryEntries,
		MaxTemporaryArtifacts: opts.MaxTemporaryArtifacts,
		Budget:                budget,
	}
}
