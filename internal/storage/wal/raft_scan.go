package wal

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
)

var (
	// ErrJournalSequenceDiscontinuity identifies a missing or repeated sequence.
	ErrJournalSequenceDiscontinuity = errors.New("wal: journal sequence discontinuity")
	// ErrJournalSequenceExhausted identifies history after the maximum sequence.
	ErrJournalSequenceExhausted = errors.New("wal: journal sequence exhausted")
	// ErrJournalTermExceedsHardState identifies invalid historical entry terms.
	ErrJournalTermExceedsHardState = errors.New("wal: journal term exceeds hard state")
	// ErrInvalidJournalHistory identifies a gap, prefix mismatch or redundant mutation.
	ErrInvalidJournalHistory = errors.New("wal: invalid journal replacement history")
	// ErrLogicalLogLimitExceeded identifies excessive intermediate logical size.
	ErrLogicalLogLimitExceeded = errors.New("wal: logical log entry limit exceeded")
)

// RaftScanOptions supplies independently validated identities and durable term,
// explicit local limits, and borrowed accounting. Zero limits are invalid.
type RaftScanOptions struct {
	Generation        uint64
	BaseIndex         uint64
	BaseTerm          uint64
	FirstSequence     uint64
	DatabaseID        [16]byte
	NodeID            uint64
	HardStateTerm     uint64
	MaxSegments       uint64
	MaxJournalBytes   uint64
	MaxLogicalEntries uint64
	Budget            *resource.Budget
}

// RaftMutationView borrows a complete, structurally and historically validated
// mutation. Offset begins at its header; EndOffset is exclusive. Command bytes
// are read-only and expire when the visitor returns.
type RaftMutationView struct {
	SegmentNumber uint64
	Offset        int64
	EndOffset     int64
	Mutation      RaftMutation
}

// RaftSegmentInfo describes one observed segment and its complete mutations.
type RaftSegmentInfo struct {
	Name          string
	SegmentNumber uint64
	Identity      filesystem.FileIdentity
	ObservedSize  int64
	FirstSequence uint64
	LastSequence  uint64
	MutationCount uint64
	ValidatedEnd  int64
}

// RaftTailKind identifies an eligible incomplete replicated-journal mutation.
// These values are diagnostics, not persisted format identifiers.
type RaftTailKind uint8

const (
	// RaftTailShortHeader identifies 1-63 trailing bytes at actual active EOF.
	RaftTailShortHeader RaftTailKind = iota + 1
	// RaftTailShortPayload identifies an incomplete command after a valid header.
	RaftTailShortPayload
)

// RaftTailCandidate describes a possible repair target, not repair authority.
type RaftTailCandidate struct {
	Name           string
	SegmentNumber  uint64
	Identity       filesystem.FileIdentity
	ObservedSize   int64
	TruncateOffset int64
	Kind           RaftTailKind
}

// RaftScanResult owns immutable metadata, no files or payload buffers.
// Success establishes journal validation, not completed recovery or commitment.
type RaftScanResult struct {
	segments     []RaftSegmentInfo
	lastSequence uint64
	lastLogIndex uint64
	lastLogTerm  uint64
	tail         *RaftTailCandidate
}

// SegmentCount returns the number of validated published segments.
func (r *RaftScanResult) SegmentCount() int {
	if r == nil {
		return 0
	}
	return len(r.segments)
}

// Segment returns copied metadata at a zero-based position.
func (r *RaftScanResult) Segment(index int) (RaftSegmentInfo, error) {
	if r == nil || index < 0 || index >= len(r.segments) {
		return RaftSegmentInfo{}, ErrSegmentOutOfRange
	}
	return r.segments[index], nil
}

// LastSequence returns the last complete physical mutation sequence.
func (r *RaftScanResult) LastSequence() uint64 {
	if r == nil {
		return 0
	}
	return r.lastSequence
}

// LastLogIndex returns the final absolute index, including any snapshot base.
func (r *RaftScanResult) LastLogIndex() uint64 {
	if r == nil {
		return 0
	}
	return r.lastLogIndex
}

// LastLogTerm returns the final logical term, including a snapshot boundary.
// It returns zero only when neither a boundary nor an entry exists.
func (r *RaftScanResult) LastLogTerm() uint64 {
	if r == nil {
		return 0
	}
	return r.lastLogTerm
}

// IncompleteTail returns a copied candidate when one was identified.
func (r *RaftScanResult) IncompleteTail() (RaftTailCandidate, bool) {
	if r == nil || r.tail == nil {
		return RaftTailCandidate{}, false
	}
	return *r.tail, true
}

// ScanReplicated validates a published replicated-journal chain without repair.
// It borrows directory ownership and never synchronizes or modifies files.
//
// The visitor reconstructs an independent private logical log. It must copy
// retained command bytes and discard all reconstruction on any unsuccessful
// scan. It must not mutate borrowed bytes, the directory, or reenter scanning.
// Every unsuccessful scan returns a nil result, including file close failures.
func ScanReplicated(
	ctx context.Context,
	dir *filesystem.Directory,
	names []string,
	opts RaftScanOptions,
	visit func(RaftMutationView) error,
) (*RaftScanResult, error) {
	if dir == nil {
		return nil, ErrInvalidScanOptions
	}
	return scanReplicated(ctx, directoryScanAccess(dir), names, opts, visit)
}

func scanReplicated(
	ctx context.Context,
	access scanAccess,
	names []string,
	opts RaftScanOptions,
	visit func(RaftMutationView) error,
) (*RaftScanResult, error) {
	maxInt := uint64(^uint(0) >> 1)
	if ctx == nil || access.open == nil || access.stat == nil ||
		visit == nil || opts.Budget == nil ||
		opts.DatabaseID == ([16]byte{}) || opts.NodeID == 0 ||
		opts.MaxSegments == 0 || opts.MaxSegments > maxInt ||
		opts.MaxJournalBytes == 0 || opts.MaxLogicalEntries == 0 ||
		opts.MaxLogicalEntries > maxInt/8 {
		return nil, ErrInvalidScanOptions
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if (opts.BaseIndex == 0) != (opts.BaseTerm == 0) || opts.BaseTerm > opts.HardStateTerm ||
		(opts.Generation == 0 && (opts.BaseIndex != 0 || opts.FirstSequence > 1)) ||
		(opts.Generation != 0 && (opts.BaseIndex == 0 || opts.FirstSequence == 0)) {
		return nil, ErrInvalidScanOptions
	}
	if uint64(len(names)) > opts.MaxSegments {
		return nil, ErrSegmentLimitExceeded
	}
	if len(names) == 0 {
		return nil, ErrInvalidSegmentChain
	}

	// Bound the caller's list before copying or allocating segment metadata.
	ordered := append([]string(nil), names...)
	for _, name := range ordered {
		if _, err := parseRaftScopedName(name, opts.Generation, false); err != nil {
			return nil, errors.Join(ErrInvalidSegmentChain, err)
		}
	}
	sort.Strings(ordered)
	for position, name := range ordered {
		number, _ := parseRaftScopedName(name, opts.Generation, false)
		if number != uint64(position)+1 {
			return nil, ErrInvalidSegmentChain
		}
	}

	// Both reservations precede either backing allocation. The checked int
	// bound also bounds multiplication and the actual addressable table bytes.
	scratchLease, err := opts.Budget.Acquire(MaxRaftMutationSize)
	if err != nil {
		return nil, fmt.Errorf("reserve replicated scan scratch: %w", err)
	}
	defer scratchLease.Release()
	termLease, err := opts.Budget.Acquire(opts.MaxLogicalEntries * 8)
	if err != nil {
		return nil, fmt.Errorf("reserve replicated scan term table: %w", err)
	}
	defer termLease.Release()
	scratch := make([]byte, MaxRaftMutationSize)
	state := raftReplayState{
		next:          scopedFirstSequence(opts.FirstSequence),
		last:          scopedFirstSequence(opts.FirstSequence) - 1,
		baseIndex:     opts.BaseIndex,
		baseTerm:      opts.BaseTerm,
		hardStateTerm: opts.HardStateTerm,
		terms:         make([]uint64, 0, int(opts.MaxLogicalEntries)),
	}

	segments := make([]RaftSegmentInfo, len(ordered))
	headers := make([]RaftFileHeader, len(ordered))
	seen := make(map[filesystem.FileIdentity]bool, len(ordered))
	var totalBytes uint64

	// Every preflight handle closes successfully before any visitor runs.
	for position, name := range ordered {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		observed, err := access.stat(name)
		if err != nil {
			return nil, fmt.Errorf("preflight replicated segment %q: %w", name, err)
		}
		if observed.Size < RaftFileHeaderSize ||
			!observed.Identity.Same(observed.Identity) || seen[observed.Identity] {
			return nil, ErrInvalidSegmentChain
		}
		seen[observed.Identity] = true
		if uint64(observed.Size) > opts.MaxJournalBytes-totalBytes {
			return nil, ErrWALSizeLimitExceeded
		}
		totalBytes += uint64(observed.Size)

		err = withScanFile(ctx, access, name, observed, func(file scanFile) error {
			header, err := readRaftScanHeader(ctx, file, observed.Size, scratch, opts)
			if err != nil {
				return err
			}
			if header.SegmentNumber != uint64(position)+1 {
				return ErrInvalidSegmentChain
			}
			if position == 0 && header.FirstJournalSequence != scopedFirstSequence(opts.FirstSequence) {
				return ErrJournalSequenceDiscontinuity
			}
			headers[position] = header
			segments[position] = RaftSegmentInfo{
				Name:          name,
				SegmentNumber: header.SegmentNumber,
				Identity:      observed.Identity,
				ObservedSize:  observed.Size,
				FirstSequence: header.FirstJournalSequence,
				ValidatedEnd:  RaftFileHeaderSize,
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	var tail *RaftTailCandidate
	for position := range segments {
		segment := &segments[position]
		expected := filesystem.FileInfo{
			Identity: segment.Identity,
			Size:     segment.ObservedSize,
		}
		err := withScanFile(ctx, access, segment.Name, expected, func(file scanFile) error {
			header, err := readRaftScanHeader(ctx, file, segment.ObservedSize, scratch, opts)
			if err != nil {
				return err
			}
			if header != headers[position] {
				return ErrSegmentChanged
			}
			candidate, err := scanRaftMutations(
				ctx, file, segment, position == len(segments)-1, &state, scratch, visit,
			)
			if err != nil {
				return err
			}
			header, err = readRaftScanHeader(ctx, file, segment.ObservedSize, scratch, opts)
			if err != nil {
				return err
			}
			if header != headers[position] {
				return ErrSegmentChanged
			}
			tail = candidate
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	// No descriptor-only check can establish that names still identify the
	// opened files. Reinspect all published names after streaming has closed.
	for _, segment := range segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		current, err := access.stat(segment.Name)
		if err != nil {
			return nil, errors.Join(ErrSegmentChanged, err)
		}
		if current.Size != segment.ObservedSize || !current.Identity.Same(segment.Identity) {
			return nil, ErrSegmentChanged
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lastTerm := opts.BaseTerm
	if len(state.terms) != 0 {
		lastTerm = state.terms[len(state.terms)-1]
	}
	return &RaftScanResult{
		segments:     segments,
		lastSequence: state.last,
		lastLogIndex: opts.BaseIndex + uint64(len(state.terms)),
		lastLogTerm:  lastTerm,
		tail:         tail,
	}, nil
}

func readRaftScanHeader(
	ctx context.Context,
	file scanFile,
	observed int64,
	scratch []byte,
	opts RaftScanOptions,
) (RaftFileHeader, error) {
	n, err := readScanObserved(ctx, file, scratch[:RaftFileHeaderSize], 0, observed)
	if err != nil && !scanEOF(err) {
		return RaftFileHeader{}, err
	}
	if n != RaftFileHeaderSize {
		return RaftFileHeader{}, ErrSegmentChanged
	}
	header, err := DecodeRaftFileHeader(scratch[:RaftFileHeaderSize])
	if err != nil {
		return RaftFileHeader{}, err
	}
	if header.DatabaseID != opts.DatabaseID || header.NodeID != opts.NodeID {
		return RaftFileHeader{}, ErrInvalidSegmentChain
	}
	return header, nil
}

// raftReplayState owns only terms, not payloads. It validates every historical
// logical state, including those subsequently removed by replacement.
type raftReplayState struct {
	baseIndex     uint64
	baseTerm      uint64
	terms         []uint64
	hardStateTerm uint64
	next          uint64
	last          uint64
	exhausted     bool
}

func (s *raftReplayState) checkSequence(sequence uint64) error {
	if s.exhausted {
		return ErrJournalSequenceExhausted
	}
	if sequence != s.next {
		return ErrJournalSequenceDiscontinuity
	}
	return nil
}

// checkHistory requires a structurally validated header. Complete records
// receive payload checksum validation before this method is called. An
// incomplete payload must also pass this method before becoming a candidate.
func (s *raftReplayState) checkHistory(h RaftMutationHeader) error {
	if err := s.checkSequence(h.JournalSequence); err != nil {
		return err
	}
	if h.EntryTerm > s.hardStateTerm {
		return ErrJournalTermExceedsHardState
	}
	prefix := h.ReplacementIndex - 1
	if prefix < s.baseIndex || prefix-s.baseIndex > uint64(len(s.terms)) {
		return ErrInvalidJournalHistory
	}
	prefixTerm := s.baseTerm
	if prefix != s.baseIndex {
		prefixTerm = s.terms[int(prefix-s.baseIndex)-1]
	}
	if prefixTerm != h.RetainedPrefixTerm {
		return ErrInvalidJournalHistory
	}
	index := h.ReplacementIndex - s.baseIndex
	if index <= uint64(len(s.terms)) &&
		s.terms[int(index)-1] == h.EntryTerm {
		return ErrInvalidJournalHistory
	}
	if index > uint64(cap(s.terms)) {
		return ErrLogicalLogLimitExceeded
	}
	return nil
}

// accept requires successful checkHistory and visitor completion.
func (s *raftReplayState) accept(h RaftMutationHeader) {
	s.terms = append(s.terms[:int(h.ReplacementIndex-s.baseIndex-1)], h.EntryTerm)
	s.last = h.JournalSequence
	if h.JournalSequence == ^uint64(0) {
		s.exhausted = true
	} else {
		s.next = h.JournalSequence + 1
	}
}

func scanRaftMutations(
	ctx context.Context,
	file scanFile,
	segment *RaftSegmentInfo,
	final bool,
	state *raftReplayState,
	scratch []byte,
	visit func(RaftMutationView) error,
) (*RaftTailCandidate, error) {
	offset := int64(RaftFileHeaderSize)
	fail := func(cause error) error {
		return fmt.Errorf("segment %d offset %d expected sequence %d: %w",
			segment.SegmentNumber, offset, state.next, cause)
	}
	if err := state.checkSequence(segment.FirstSequence); err != nil {
		return nil, fail(err)
	}
	candidate := func(kind RaftTailKind) (*RaftTailCandidate, error) {
		if !final {
			return nil, fail(ErrInvalidTail)
		}
		return &RaftTailCandidate{
			Name:           segment.Name,
			SegmentNumber:  segment.SegmentNumber,
			Identity:       segment.Identity,
			ObservedSize:   segment.ObservedSize,
			TruncateOffset: offset,
			Kind:           kind,
		}, nil
	}

	for offset < segment.ObservedSize {
		if state.exhausted {
			return nil, fail(ErrJournalSequenceExhausted)
		}
		n, readErr := readScanObserved(ctx, file, scratch[:RaftMutationHeaderSize], offset, segment.ObservedSize)
		if readErr != nil && !scanEOF(readErr) {
			return nil, fail(readErr)
		}
		if n < RaftMutationHeaderSize {
			if !scanEOF(readErr) {
				return nil, fail(ErrInvalidTail)
			}
			return candidate(RaftTailShortHeader)
		}
		header, err := DecodeRaftMutationHeader(scratch[:RaftMutationHeaderSize])
		if err != nil {
			return nil, fail(err)
		}
		total := int(header.TotalLength)
		payload := scratch[RaftMutationHeaderSize:total]
		if len(payload) != 0 {
			n, readErr = readScanObserved(ctx, file, payload, offset+RaftMutationHeaderSize, segment.ObservedSize)
			if readErr != nil && !scanEOF(readErr) {
				return nil, fail(readErr)
			}
			if n < len(payload) {
				if !scanEOF(readErr) {
					return nil, fail(ErrInvalidTail)
				}
				if err := state.checkHistory(header); err != nil {
					return nil, fail(err)
				}
				return candidate(RaftTailShortPayload)
			}
		}
		mutation, err := DecodeRaftMutationView(scratch[:total])
		if err != nil {
			return nil, fail(err)
		}
		if err := state.checkHistory(header); err != nil {
			return nil, fail(err)
		}
		if err := ctx.Err(); err != nil {
			return nil, fail(err)
		}
		// Observed-size checked reads establish that this addition fits int64.
		end := offset + int64(total)
		if err := visit(RaftMutationView{
			SegmentNumber: segment.SegmentNumber,
			Offset:        offset,
			EndOffset:     end,
			Mutation:      mutation,
		}); err != nil {
			return nil, fail(errors.Join(err, ctx.Err()))
		}
		if err := ctx.Err(); err != nil {
			return nil, fail(err)
		}
		state.accept(header)
		segment.LastSequence = header.JournalSequence
		segment.MutationCount++
		segment.ValidatedEnd = end
		offset = end
	}
	if !final && segment.MutationCount == 0 {
		return nil, fail(ErrInvalidSegmentChain)
	}
	// A one-byte probe is unrepresentable at MaxInt64; descriptor/name size
	// revalidation still enforces that boundary, as in standalone scanning.
	if offset < int64(1<<63-1) {
		n, err := readScanObserved(ctx, file, scratch[:1], offset, segment.ObservedSize)
		if n != 0 || !scanEOF(err) {
			return nil, fail(errors.Join(ErrSegmentChanged, err))
		}
	}
	return nil, nil
}
