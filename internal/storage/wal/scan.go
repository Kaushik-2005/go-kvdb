package wal

import (
	"context"
	"errors"
	"fmt"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
	"io"
	"sort"
)

var (
	// ErrInvalidScanOptions identifies invalid arguments or configuration.
	ErrInvalidScanOptions = errors.New("wal: invalid scan options")

	// ErrInvalidSegmentChain identifies an invalid published segment chain.
	ErrInvalidSegmentChain = errors.New("wal: invalid segment chain")

	// ErrSegmentLimitExceeded identifies excessive published segment count.
	ErrSegmentLimitExceeded = errors.New("wal: segment limit exceeded")

	// ErrWALSizeLimitExceeded identifies excessive observed WAL storage.
	ErrWALSizeLimitExceeded = errors.New("wal: WAL size limit exceeded")

	// ErrSegmentChanged identifies unexpected file identity, size, or EOF.
	ErrSegmentChanged = errors.New("wal: segment changed")

	// ErrIndexDiscontinuity identifies an unexpected global command index.
	ErrIndexDiscontinuity = errors.New("wal: command index discontinuity")

	// ErrIndexExhausted identifies additional history after maximum index.
	ErrIndexExhausted = errors.New("wal: command index exhausted")

	// ErrInvalidTail identifies incomplete data outside the active-tail policy.
	ErrInvalidTail = errors.New("wal: invalid incomplete tail")

	// ErrSegmentOutOfRange identifies an invalid result segment position.
	ErrSegmentOutOfRange = errors.New("wal: segment position out of range")
)

// ScanOptions supplies identity, local limits, and shared scratch accounting.
type ScanOptions struct {
	DatabaseID  [16]byte
	MaxSegments uint64
	MaxWALBytes uint64
	Budget      *resource.Budget
}

// CommandRecordView borrows a complete validated command.
//
// Offset begins at the record header. EndOffset is exclusive.
// Command is read-only and expires when the callback returns.
type CommandRecordView struct {
	Index         uint64
	SegmentNumber uint64
	Offset        int64
	EndOffset     int64
	Command       []byte
}

// SegmentInfo describes the observed and validated portions of a segment.
type SegmentInfo struct {
	Name              string
	Number            uint64
	Identity          filesystem.FileIdentity
	ObservedSize      int64
	FirstCommandIndex uint64
	LastCommandIndex  uint64
	CommandCount      uint64
	ValidatedEnd      int64
}

// TailKind identifies an eligible incomplete active command.
type TailKind uint8

const (
	// TailShortHeader identifies fewer than 32 command-header bytes at EOF.
	TailShortHeader TailKind = iota + 1

	// TailShortPayload identifies EOF after a valid expected command header.
	TailShortPayload
)

// TailCandidate describes a possible coordinator-authorized future repair.
//
// It is not itself authorization to truncate
type TailCandidate struct {
	Name           string
	SegmentNumber  uint64
	Identity       filesystem.FileIdentity
	ObservedSize   int64
	TruncateOffset int64
	Kind           TailKind
}

// ScanResult owns immutable copied metadata and no filesystem handles.
//
// Success established WAL validation only, not completed database recovery.
type ScanResult struct {
	segments  []SegmentInfo
	lastIndex uint64
	tail      *TailCandidate
}

// SegmentCount returns the validated segment count.
func (r *ScanResult) SegmentCount() int {
	if r == nil {
		return 0
	}
	return len(r.segments)
}

// Segment returns copied metadata for a zero-based segment position.
func (r *ScanResult) Segment(index int) (SegmentInfo, error) {
	if r == nil || index < 0 || index >= len(r.segments) {
		return SegmentInfo{}, ErrSegmentOutOfRange
	}
	return r.segments[index], nil
}

// LastIndex returns the global last complete command issue.
func (r *ScanResult) LastIndex() uint64 {
	if r == nil {
		return 0
	}
	return r.lastIndex
}

// IncompleteTail returns a copied candidate when one was identified.
func (r *ScanResult) IncompleteTail() (TailCandidate, bool) {
	if r == nil || r.tail == nil {
		return TailCandidate{}, false
	}
	return *r.tail, true
}

// ScanStandalone validates a published standalone chain without repairs.
//
// Directory ownership is borrowed. The callback must reconstruct private
// state and discard it if scanning fails. It must not modify command bytes,
// modify directory contents, or reenter scanning.
//
// Every unsuccessful scan results a nil result. Cancellation is cooperative;
// it does not guarantee interruption of a blocked syscall or callback.
func ScanStandalone(
	ctx context.Context,
	dir *filesystem.Directory,
	names []string,
	opts ScanOptions,
	visit func(CommandRecordView) error,
) (*ScanResult, error) {
	if dir == nil {
		return nil, ErrInvalidScanOptions
	}
	return scanStandalone(ctx, directoryScanAccess(dir), names, opts, visit)
}

// This boundary intentionally contains no mutation or synchronization methods.
type scanFile interface {
	ReadAt([]byte, int64) (int, error)
	Info() (filesystem.FileInfo, error)
	Close() error
}

type scanAccess struct {
	open func(string) (scanFile, error)
	stat func(string) (filesystem.FileInfo, error)
}

func directoryScanAccess(dir *filesystem.Directory) scanAccess {
	return scanAccess{
		open: func(name string) (scanFile, error) {
			file, err := dir.OpenRegular(name, filesystem.AccessReadOnly)
			if err != nil {
				return nil, err
			}
			return file, nil
		},
		stat: dir.StatRegular,
	}
}

func scanStandalone(
	ctx context.Context,
	access scanAccess,
	names []string,
	opts ScanOptions,
	visit func(CommandRecordView) error,
) (*ScanResult, error) {
	maxInt := uint64(^uint(0) >> 1)
	if ctx == nil || access.open == nil || access.stat == nil ||
		visit == nil || opts.Budget == nil ||
		opts.DatabaseID == ([16]byte{}) ||
		opts.MaxSegments == 0 || opts.MaxSegments > maxInt ||
		opts.MaxWALBytes == 0 {
		return nil, ErrInvalidScanOptions
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if uint64(len(names)) > opts.MaxSegments {
		return nil, ErrSegmentLimitExceeded
	}
	if len(names) == 0 {
		return nil, ErrInvalidSegmentChain
	}

	// Bound count before copying caller-owned filename storage.
	ordered := append([]string(nil), names...)
	for _, name := range ordered {
		if _, err := ParseSegmentName(name); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidSegmentChain, err)
		}
	}
	sort.Strings(ordered)
	for position, name := range ordered {
		number, _ := ParseSegmentName(name)
		// position is int-bounded, so this conversion and addition cannot wrap.
		if number != uint64(position)+1 {
			return nil, ErrInvalidSegmentChain
		}
	}

	reservation, err := opts.Budget.Acquire(MaxCommandRecordSize)
	if err != nil {
		return nil, fmt.Errorf("reserve scan scratch: %w", err)
	}
	defer reservation.Release()
	scratch := make([]byte, MaxCommandRecordSize)

	segments := make([]SegmentInfo, len(ordered))
	descriptors := make([]SegmentDescriptor, len(ordered))
	seen := make(map[filesystem.FileIdentity]bool, len(ordered))
	var totalBytes uint64

	// Preflight every published prefix before invoking any command callback.
	for position, name := range ordered {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		observed, err := access.stat(name)
		if err != nil {
			return nil, fmt.Errorf("preflight %q: %w", name, err)
		}
		if observed.Size < SegmentPrefixSize ||
			!observed.Identity.Same(observed.Identity) {
			return nil, ErrInvalidSegmentChain
		}
		if seen[observed.Identity] {
			return nil, ErrInvalidSegmentChain
		}
		seen[observed.Identity] = true

		if uint64(observed.Size) > opts.MaxWALBytes-totalBytes {
			return nil, ErrWALSizeLimitExceeded
		}
		totalBytes += uint64(observed.Size)

		err = withScanFile(ctx, access, name, observed, func(file scanFile) error {
			descriptor, err := readScanPrefix(
				ctx, file, observed.Size, scratch, opts.DatabaseID,
			)
			if err != nil {
				return err
			}
			if descriptor.SegmentNumber != uint64(position)+1 {
				return ErrInvalidSegmentChain
			}
			if position == 0 && descriptor.FirstCommandIndex != 1 {
				return ErrIndexDiscontinuity
			}

			descriptors[position] = descriptor
			segments[position] = SegmentInfo{
				Name:              name,
				Number:            descriptor.SegmentNumber,
				Identity:          observed.Identity,
				ObservedSize:      observed.Size,
				FirstCommandIndex: descriptor.FirstCommandIndex,
				ValidatedEnd:      SegmentPrefixSize,
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	index := scanIndex{next: 1}
	var tail *TailCandidate

	for position := range segments {
		segment := &segments[position]
		expected := filesystem.FileInfo{
			Identity: segment.Identity,
			Size:     segment.ObservedSize,
		}
		err := withScanFile(
			ctx, access, segment.Name, expected,
			func(file scanFile) error {
				descriptor, err := readScanPrefix(
					ctx, file, segment.ObservedSize, scratch, opts.DatabaseID,
				)
				if err != nil {
					return err
				}
				if descriptor != descriptors[position] {
					return ErrSegmentChanged
				}

				candidate, err := scanCommands(
					ctx, file, segment, position == len(segments)-1,
					&index, scratch, visit,
				)
				if err != nil {
					return err
				}

				// Re-read immutable prefix metadata before closing this file.
				descriptor, err = readScanPrefix(
					ctx, file, segment.ObservedSize, scratch, opts.DatabaseID,
				)
				if err != nil {
					return err
				}
				if descriptor != descriptors[position] {
					return ErrSegmentChanged
				}
				tail = candidate
				return nil
			},
		)
		if err != nil {
			return nil, err
		}
	}

	// Revalidate names after all scanner-owned files have closed.
	for _, segment := range segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		current, err := access.stat(segment.Name)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrSegmentChanged, err)
		}
		if current.Size != segment.ObservedSize ||
			!current.Identity.Same(segment.Identity) {
			return nil, ErrSegmentChanged
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return &ScanResult{
		segments:  segments,
		lastIndex: index.last,
		tail:      tail,
	}, nil
}

func withScanFile(
	ctx context.Context,
	access scanAccess,
	name string,
	expected filesystem.FileInfo,
	action func(scanFile) error,
) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	file, openErr := access.open(name)
	if file == nil {
		if openErr != nil {
			return fmt.Errorf("open segment %q: %w", name, openErr)
		}
		return ErrSegmentChanged
	}
	defer func() {
		if closeErr := file.Close(); closeErr != nil {
			err = errors.Join(
				err, fmt.Errorf("close segment %q: %w", name, closeErr),
			)
		}
	}()
	if openErr != nil {
		return openErr
	}

	verify := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		opened, err := file.Info()
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		named, err := access.stat(name)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrSegmentChanged, err)
		}
		if opened.Size != expected.Size || named.Size != expected.Size ||
			!opened.Identity.Same(expected.Identity) ||
			!named.Identity.Same(expected.Identity) {
			return ErrSegmentChanged
		}
		return ctx.Err()
	}

	if err := verify(); err != nil {
		return fmt.Errorf("verify segment %q: %w", name, err)
	}
	if err := action(file); err != nil {
		return fmt.Errorf("scan segment %q: %w", name, err)
	}
	if err := verify(); err != nil {
		return fmt.Errorf("reverify segment %q: %w", name, err)
	}
	return nil
}

func readScanPrefix(
	ctx context.Context,
	file scanFile,
	observed int64,
	scratch []byte,
	databaseID [16]byte,
) (SegmentDescriptor, error) {
	n, err := readScanObserved(
		ctx, file, scratch[:SegmentPrefixSize], 0, observed,
	)
	if err != nil && !scanEOF(err) {
		return SegmentDescriptor{}, err
	}
	if n != SegmentPrefixSize {
		return SegmentDescriptor{}, ErrSegmentChanged
	}

	if _, err := DecodeFileHeader(scratch[:FileHeaderSize]); err != nil {
		return SegmentDescriptor{}, fmt.Errorf("file header offset 0: %w", err)
	}
	record, err := DecodeRecordView(scratch[FileHeaderSize:SegmentPrefixSize])
	if err != nil {
		return SegmentDescriptor{}, fmt.Errorf("descriptor offset 16: %w", err)
	}
	if record.Type != RecordSegmentDescriptor {
		return SegmentDescriptor{}, ErrInvalidSegmentChain
	}
	descriptor, err := DecodeSegmentDescriptorPayload(record.Payload)
	if err != nil {
		return SegmentDescriptor{}, err
	}
	if descriptor.DatabaseID != databaseID {
		return SegmentDescriptor{}, ErrInvalidSegmentChain
	}
	return descriptor, nil
}

type scanIndex struct {
	next      uint64
	last      uint64
	exhausted bool
}

func (index *scanIndex) check(value uint64) error {
	if index.exhausted {
		return ErrIndexExhausted
	}
	if value != index.next {
		return ErrIndexDiscontinuity
	}
	return nil
}

func (index *scanIndex) advance(value uint64) {
	index.last = value
	if value == ^uint64(0) {
		index.exhausted = true
		return
	}
	index.next = value + 1
}

func scanCommands(
	ctx context.Context,
	file scanFile,
	segment *SegmentInfo,
	final bool,
	index *scanIndex,
	scratch []byte,
	visit func(CommandRecordView) error,
) (*TailCandidate, error) {
	offset := int64(SegmentPrefixSize)
	fail := func(cause error) error {
		return fmt.Errorf(
			"segment %d offset %d expected index %d: %w", segment.Number, offset, index.next, cause,
		)
	}
	if err := index.check(segment.FirstCommandIndex); err != nil {
		return nil, fail(err)
	}

	candidate := func(kind TailKind) (*TailCandidate, error) {
		if !final {
			return nil, fail(ErrInvalidTail)
		}
		return &TailCandidate{
			Name:           segment.Name,
			SegmentNumber:  segment.Number,
			Identity:       segment.Identity,
			ObservedSize:   segment.ObservedSize,
			TruncateOffset: offset,
			Kind:           kind,
		}, nil
	}

	for offset < segment.ObservedSize {
		if index.exhausted {
			return nil, fail(ErrIndexExhausted)
		}
		n, readErr := readScanObserved(
			ctx, file, scratch[:RecordHeaderSize], offset,
			segment.ObservedSize,
		)
		if readErr != nil && !scanEOF(readErr) {
			return nil, fail(readErr)
		}
		if n < RecordHeaderSize {
			if !scanEOF(readErr) {
				return nil, fail(ErrInvalidTail)
			}
			return candidate(TailShortHeader)
		}

		header, err := DecodeRecordHeader(scratch[:RecordHeaderSize])
		if err != nil {
			return nil, fail(err)
		}
		if header.Type != RecordCommand {
			return nil, fail(ErrInvalidSegmentChain)
		}
		if err := index.check(header.Index); err != nil {
			return nil, fail(err)
		}

		total := int(header.TotalLength)
		payload := scratch[RecordHeaderSize:total]
		n, readErr = readScanObserved(
			ctx, file, payload, offset+RecordHeaderSize,
			segment.ObservedSize,
		)
		if readErr != nil && !scanEOF(readErr) {
			return nil, fail(readErr)
		}
		if n < len(payload) {
			if !scanEOF(readErr) {
				return nil, fail(ErrInvalidTail)
			}
			return candidate(TailShortPayload)
		}

		record, err := DecodeRecordView(scratch[:total])
		if err != nil {
			return nil, fail(err)
		}
		if err := ctx.Err(); err != nil {
			return nil, fail(err)
		}

		// Successful bounded reads established that this addition fits.
		// within the nonnegative observed file size.
		end := offset + int64(total)
		visitErr := visit(CommandRecordView{
			Index:         record.Index,
			SegmentNumber: segment.Number,
			Offset:        offset,
			EndOffset:     end,
			Command:       record.Payload,
		})
		if visitErr != nil {
			return nil, fail(errors.Join(visitErr, ctx.Err()))
		}
		if err := ctx.Err(); err != nil {
			return nil, fail(err)
		}

		index.advance(record.Index)
		segment.LastCommandIndex = record.Index
		segment.CommandCount++
		segment.ValidatedEnd = end
		offset = end
	}

	if !final && segment.CommandCount == 0 {
		return nil, fail(ErrInvalidSegmentChain)
	}

	// Probe actual EOF where the positioned-I/O range permits it.
	// At MaxInt64, adding a one-byte probe is unrepresentable; descriptor
	// and published-name size checks still enforce the observed boundary.
	const maxOffset = int64(1<<63 - 1)
	if offset < maxOffset {
		n, err := readScanObserved(
			ctx, file, scratch[:1], offset,
			segment.ObservedSize,
		)
		if n != 0 || !scanEOF(err) {
			return nil, fail(errors.Join(ErrSegmentChanged, err))
		}
	}
	return nil, nil
}

func readScanObserved(
	ctx context.Context,
	file scanFile,
	dst []byte,
	offset int64,
	observed int64,
) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n, err := file.ReadAt(dst, offset)
	if contextErr := ctx.Err(); contextErr != nil {
		return n, errors.Join(err, contextErr)
	}
	if n < 0 || n > len(dst) || offset < 0 || offset > observed {
		return 0, ErrSegmentChanged
	}
	remaining := observed - offset
	if int64(n) > remaining {
		return n, ErrSegmentChanged
	}
	if err != nil {
		if scanEOF(err) && int64(n) != remaining {
			return n, errors.Join(ErrSegmentChanged, err)
		}
		return n, err
	}
	if n < len(dst) {
		return n, errors.Join(ErrSegmentChanged, io.ErrUnexpectedEOF)
	}
	return n, nil
}

// A joined EOF and non-EOF failure must not authorize tail classification.
func scanEOF(err error) bool {
	if err == io.EOF {
		return true
	}
	switch wrapped := err.(type) {
	case interface{ Unwrap() []error }:
		found := false
		for _, child := range wrapped.Unwrap() {
			if child == nil {
				continue
			}
			if !scanEOF(child) {
				return false
			}
			found = true
		}
		return found
	case interface{ Unwrap() error }:
		return scanEOF(wrapped.Unwrap())
	default:
		return false
	}
}
