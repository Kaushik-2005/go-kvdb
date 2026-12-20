package wal

import (
	"errors"
	"fmt"
	"io"
)

var (
	// ErrLogFailed identifies a permanently unusable writer.
	ErrLogFailed = errors.New("wal: log failed")

	// ErrLogClosed identifies an unavailable or closed writer.
	ErrLogClosed = errors.New("wal: log closed")

	// ErrSegmentNumberExhausted prevents successor-number wraparound.
	ErrSegmentNumberExhausted = errors.New("wal: segment number exhausted")

	// ErrTemporaryArtifactLimitExceeded identifies temporary-name exhaustion.
	ErrTemporaryArtifactLimitExceeded = errors.New(
		"wal: temporary artifact limit exceeded",
	)
)

// PersistenceState describes persistence uncertainty for the current call.
type PersistenceState uint8

const (
	// AppendNotStarted means this call did not begin its record write.
	AppendNotStarted PersistenceState = iota + 1

	// AppendMayHavePersisted means this call's record may have reached storage.
	AppendMayHavePersisted
)

// LogHealth describes whether the writer permits further append attempts.
type LogHealth uint8

const (
	// LogUsable permits later append attempts.
	LogUsable LogHealth = iota + 1

	// LogFailed requires a new recovery and writer instance.
	LogFailed
)

// AppendError separates current-record uncertainty from writer health.
// A record is a standalone command or a replicated journal mutation.
type AppendError struct {
	Persistence PersistenceState
	Health      LogHealth
	Err         error
}

// Error describes the local append failure.
func (e *AppendError) Error() string {
	if e == nil {
		return "wal: nil append error"
	}
	return fmt.Sprintf(
		"wal: append persistence=%d health=%d: %v",
		e.Persistence, e.Health, e.Err,
	)
}

// Unwrap preserves inspection of the underlying cause.
func (e *AppendError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// appendPlan is private to synchronous writer orchestration.
//
// Its command bytes reside in the writer's reserved record buffer.
// Rotation must preserve that buffer.
type appendPlan struct {
	owner    *Log
	index    uint64
	size     int
	rotation bool

	baseNumber   uint64
	baseSize     uint64
	baseCommands uint64
	baseSegments uint64
	baseWALBytes uint64
	baseEntries  uint64
}

func (l *Log) prepareAppend(command []byte) (*appendPlan, error) {
	if err := l.appendStateError(); err != nil {
		return nil, err
	}
	if l.prepared != nil {
		return nil, l.appendFailure(
			AppendNotStarted, LogFailed, ErrWriterInvariant,
		)
	}

	// Validate opaque payload bounds without calculating a wrapping next index.
	size, err := RecordEncodedSize(Record{
		Type:    RecordCommand,
		Index:   1,
		Payload: command,
	})
	if err != nil {
		return nil, l.appendFailure(AppendNotStarted, LogUsable, err)
	}
	if !l.validAppendBookkeeping() {
		return nil, l.appendFailure(
			AppendNotStarted, LogFailed, ErrWriterInvariant,
		)
	}
	if l.indexExhausted || l.lastIndex == ^uint64(0) {
		return nil, l.appendFailure(
			AppendNotStarted, LogUsable, ErrIndexExhausted,
		)
	}

	recordSize := uint64(size)
	rotation := l.activeSize > l.options.SegmentTarget ||
		recordSize > l.options.SegmentTarget-l.activeSize

	if rotation && l.activeCommands == 0 {
		return nil, l.appendFailure(
			AppendNotStarted, LogFailed, ErrWriterInvariant,
		)
	}
	if rotation && l.activeNumber == ^uint64(0) {
		return nil, l.appendFailure(
			AppendNotStarted, LogUsable, ErrSegmentNumberExhausted,
		)
	}

	// Both terms are fixed format bounds, so this addition cannot overflow.
	additionalBytes := recordSize
	if rotation {
		additionalBytes += SegmentPrefixSize
	}
	if additionalBytes > l.options.MaxWALBytes-l.walBytes {
		return nil, l.appendFailure(
			AppendNotStarted, LogUsable, ErrWALSizeLimitExceeded,
		)
	}
	if rotation {
		if l.segmentCount >= l.options.MaxSegments {
			return nil, l.appendFailure(
				AppendNotStarted, LogUsable, ErrSegmentLimitExceeded,
			)
		}
		if l.options.MaxTemporaryArtifacts < 1 {
			return nil, l.appendFailure(
				AppendNotStarted, LogUsable,
				ErrTemporaryArtifactLimitExceeded,
			)
		}
		if 2 > l.options.MaxDirectoryEntries-l.directoryEntries {
			return nil, l.appendFailure(
				AppendNotStarted, LogUsable,
				ErrDirectoryEntryLimitExceeded,
			)
		}
	}

	// All predictable capacity checks precede filesystem operations.
	if err := l.verifyCurrentActive(); err != nil {
		return nil, l.appendFailure(AppendNotStarted, LogFailed, err)
	}

	index := l.lastIndex + 1
	n, err := EncodeRecord(l.buffers.record, Record{
		Type:    RecordCommand,
		Index:   index,
		Payload: command,
	})
	if err != nil || n != size {
		return nil, l.appendFailure(
			AppendNotStarted, LogFailed,
			errors.Join(ErrWriterInvariant, err),
		)
	}

	plan := &appendPlan{
		owner:        l,
		index:        index,
		size:         size,
		rotation:     rotation,
		baseNumber:   l.activeNumber,
		baseSize:     l.activeSize,
		baseCommands: l.activeCommands,
		baseSegments: l.segmentCount,
		baseWALBytes: l.walBytes,
		baseEntries:  l.directoryEntries,
	}
	l.prepared = plan
	return plan, nil
}

func (l *Log) appendPrepared(plan *appendPlan) (uint64, error) {
	if err := l.appendStateError(); err != nil {
		return 0, err
	}
	if plan == nil || plan.owner != l || l.prepared != plan ||
		plan.index == 0 || l.indexExhausted ||
		l.lastIndex != plan.index-1 ||
		plan.size < MinCommandRecordSize ||
		plan.size > MaxCommandRecordSize ||
		!l.matchesAppendPlan(plan) ||
		!l.validAppendBookkeeping() {
		return 0, l.appendFailure(
			AppendNotStarted, LogFailed, ErrWriterInvariant,
		)
	}

	recordSize := uint64(plan.size)
	const maximumOffset = uint64(1<<63 - 1)
	if recordSize > maximumOffset-l.activeSize ||
		l.activeSize > l.options.SegmentTarget ||
		recordSize > l.options.SegmentTarget-l.activeSize ||
		recordSize > l.options.MaxWALBytes-l.walBytes ||
		l.activeCommands == ^uint64(0) {
		return 0, l.appendFailure(
			AppendNotStarted, LogFailed, ErrWriterInvariant,
		)
	}

	if err := l.verifyCurrentActive(); err != nil {
		return 0, l.appendFailure(AppendNotStarted, LogFailed, err)
	}

	encoded := l.buffers.record[:plan.size:plan.size]
	record, err := DecodeRecordView(encoded)
	if err != nil || record.Type != RecordCommand ||
		record.Index != plan.index || record.Term != 0 {
		return 0, l.appendFailure(
			AppendNotStarted, LogFailed,
			errors.Join(ErrWriterInvariant, err),
		)
	}

	// Persistence uncertainty begins with this invocation.
	n, writeErr := l.active.WriteAt(encoded, int64(l.activeSize))
	if n < 0 || n > len(encoded) {
		return 0, l.appendFailure(
			AppendMayHavePersisted, LogFailed,
			errors.Join(ErrWriterInvariant, writeErr),
		)
	}
	if writeErr != nil {
		return 0, l.appendFailure(
			AppendMayHavePersisted, LogFailed, writeErr,
		)
	}
	if n != len(encoded) {
		return 0, l.appendFailure(
			AppendMayHavePersisted, LogFailed, io.ErrShortWrite,
		)
	}
	if err := l.active.Sync(); err != nil {
		return 0, l.appendFailure(
			AppendMayHavePersisted, LogFailed, err,
		)
	}

	// No confirmed command bookkeeping advances before successful sync.
	l.activeSize += recordSize
	l.walBytes += recordSize
	l.activeCommands++
	l.lastIndex = plan.index
	l.indexExhausted = plan.index == ^uint64(0)

	assigned := plan.index
	l.clearPreparedAppend()
	return assigned, nil
}

func (l *Log) appendStateError() error {
	if l == nil || l.closed || l.directory == nil || l.buffers == nil {
		return l.appendFailure(
			AppendNotStarted, LogFailed, ErrLogClosed,
		)
	}
	if l.failed {
		return l.appendFailure(
			AppendNotStarted, LogFailed, ErrLogFailed,
		)
	}
	if l.active == nil {
		return l.appendFailure(
			AppendNotStarted, LogFailed, ErrWriterInvariant,
		)
	}
	return nil
}

func (l *Log) validAppendBookkeeping() bool {
	const maximumOffset = uint64(1<<63 - 1)

	return l.activeName != "" && l.activeNumber != 0 &&
		l.activeIdentity.Same(l.activeIdentity) &&
		l.activeSize >= SegmentPrefixSize &&
		l.activeSize <= maximumOffset &&
		l.activeCommands <= l.lastIndex &&
		(l.activeCommands != 0 || l.activeSize == SegmentPrefixSize) &&
		l.segmentCount != 0 &&
		l.segmentCount <= l.options.MaxSegments &&
		l.walBytes >= l.activeSize &&
		l.walBytes <= l.options.MaxWALBytes &&
		l.directoryEntries <= l.options.MaxDirectoryEntries &&
		len(l.buffers.record) == MaxCommandRecordSize &&
		cap(l.buffers.record) == MaxCommandRecordSize &&
		len(l.buffers.prefix) == SegmentPrefixSize &&
		cap(l.buffers.prefix) == SegmentPrefixSize
}

func (l *Log) verifyCurrentActive() error {
	return verifyWriterActive(l.access, l.active, SegmentInfo{
		Name:         l.activeName,
		Identity:     l.activeIdentity,
		ValidatedEnd: int64(l.activeSize),
	})
}

func (l *Log) matchesAppendPlan(plan *appendPlan) bool {
	if !plan.rotation {
		return l.activeNumber == plan.baseNumber &&
			l.activeSize == plan.baseSize &&
			l.activeCommands == plan.baseCommands &&
			l.segmentCount == plan.baseSegments &&
			l.walBytes == plan.baseWALBytes &&
			l.directoryEntries == plan.baseEntries
	}

	// Rotation must already have published and installed exactly one successor.
	const maximum = ^uint64(0)
	if plan.baseNumber == maximum || plan.baseSegments == maximum ||
		plan.baseEntries == maximum ||
		plan.baseWALBytes > maximum-SegmentPrefixSize {
		return false
	}
	return l.activeNumber == plan.baseNumber+1 &&
		l.activeSize == SegmentPrefixSize &&
		l.activeCommands == 0 &&
		l.segmentCount == plan.baseSegments+1 &&
		l.walBytes == plan.baseWALBytes+SegmentPrefixSize &&
		l.directoryEntries == plan.baseEntries+1
}

func (l *Log) clearPreparedAppend() {
	if l == nil || l.prepared == nil {
		return
	}
	l.prepared.owner = nil
	l.prepared = nil
}

func (l *Log) appendFailure(
	persistence PersistenceState,
	health LogHealth,
	cause error,
) error {
	if cause == nil {
		cause = ErrWriterInvariant
		health = LogFailed
	}
	if persistence == AppendMayHavePersisted {
		health = LogFailed
	}
	if health == LogFailed && l != nil {
		l.failed = true
		l.clearPreparedAppend()
	}
	return &AppendError{
		Persistence: persistence,
		Health:      health,
		Err:         cause,
	}
}
