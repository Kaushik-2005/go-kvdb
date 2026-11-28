package wal

import (
	"errors"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
)

const (
	// MinSegmentTarget accommodates segment metadata and the largest record.
	MinSegmentTarget = SegmentPrefixSize + MaxCommandRecordSize
)

var (
	// ErrInvalidWriterOptions identifies invalid local writer configuration.
	ErrInvalidWriterOptions = errors.New("wal: invalid writer options")

	// ErrInvalidWriterState identifies an inconsistent lifecycle handoff.
	ErrInvalidWriterState = errors.New("wal: invalid writer state")

	// ErrDirectoryEntryLimitExceeded identifies insufficient namespace capacity.
	ErrDirectoryEntryLimitExceeded = errors.New("wal: directory entry limit exceeded")

	// ErrWriterInvariant identifies an internal ownership or lifecycle violation.
	ErrWriterInvariant = errors.New("wal: writer invariant violation")
)

// WriterOptions contains explicit local operation limits.
//
// Zero limits are invalid. The writer borrows Budget.
type WriterOptions struct {
	SegmentTarget         uint64
	MaxSegments           uint64
	MaxWALBytes           uint64
	MaxDirectoryEntries   uint64
	MaxTemporaryArtifacts uint64
	Budget                *resource.Budget
}

// WriterState describes the expected filesystem after completed recovery
// repairs and durability establishment. or completed explicit initialization.
//
// The caller retains Segments. The writer does not retain that slice.
type WriterState struct {
	DatabaseID       [16]byte
	Segments         []SegmentInfo
	LastIndex        uint64
	DirectoryEntries uint64
}

// WriterPreparation owns predictable writer buffers before filesystem changes.
//
// It is single-owner, must not be copied, adn permits one Open attempt.
// It does not authorize recovery repairs or establish their completion.
type WriterPreparation struct {
	noCopy writerNoCopy

	options WriterOptions
	buffers *writerBuffers
	ended   bool
}

type writerBuffers struct {
	record      []byte
	recordLease *resource.Reservation

	prefix      []byte
	prefixLease *resource.Reservation
}

// PrepareStandaloneWriter validates options and reserves writer buffers.
//
// The storage coordinator can call this before publication or recovery
// mutations. No filesystem operations occur here.
func PrepareStandaloneWriter(
	opts WriterOptions,
) (*WriterPreparation, error) {
	if err := validateWriterOptions(opts); err != nil {
		return nil, err
	}

	buffers := &writerBuffers{}
	complete := false
	defer func() {
		if !complete {
			buffers.release()
		}
	}()

	var err error
	buffers.recordLease, err = opts.Budget.Acquire(MaxCommandRecordSize)
	if err != nil {
		return nil, err
	}
	buffers.record = make([]byte, MaxCommandRecordSize)

	buffers.prefixLease, err = opts.Budget.Acquire(SegmentPrefixSize)
	if err != nil {
		return nil, err
	}
	buffers.prefix = make([]byte, SegmentPrefixSize)

	complete = true
	return &WriterPreparation{
		options: opts,
		buffers: buffers,
	}, nil
}

// Open consumes the preparation and opens a writer from a completed handoff.
//
// Success transfers buffer ownership into Log. Failure releases the buffers.
// Either outcome consumes this preparation's single Open attempt.
func (p *WriterPreparation) Open(
	dir *filesystem.Directory,
	state WriterState,
) (*Log, error) {
	return p.open(dir, state, writerDirectoryAccess(dir))
}

// Close releases untransferred buffers.
//
// It is idempotent. After successful Open it cannot affect the opened Log.
// It does not close the borrowed budget or directory.
func (p *WriterPreparation) Close() {
	if p == nil {
		return
	}
	p.ended = true
	p.buffers.release()
	p.buffers = nil
	p.options = WriterOptions{}
}

func (buffers *writerBuffers) release() {
	if buffers == nil {
		return
	}

	buffers.record = nil
	buffers.prefix = nil

	buffers.recordLease.Release()
	buffers.prefixLease.Release()
	buffers.recordLease = nil
	buffers.prefixLease = nil
}

func validateWriterOptions(opts WriterOptions) error {
	const maximumOffset = uint64(1<<63 - 1)
	maxInt := uint64(^uint(0) >> 1)

	if opts.Budget == nil ||
		opts.SegmentTarget < MinSegmentTarget ||
		opts.SegmentTarget > maximumOffset ||
		opts.MaxSegments == 0 || opts.MaxSegments > maxInt ||
		opts.MaxWALBytes == 0 ||
		opts.MaxDirectoryEntries == 0 || opts.MaxDirectoryEntries > maxInt ||
		opts.MaxTemporaryArtifacts == 0 {
		return ErrInvalidWriterOptions
	}
	return nil
}

// writerNoCopy enables static copy detection without synchronization.
type writerNoCopy struct{}

func (*writerNoCopy) Lock()   {}
func (*writerNoCopy) Unlock() {}
