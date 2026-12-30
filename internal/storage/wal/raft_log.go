package wal

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go-kvdb/internal/storage/filesystem"
)

// RaftLog owns replicated writer handles, scratch and a confirmed term table.
// It borrows directory ownership, is single-owner and must not be copied.
// The coordinator serializes all filesystem mutations across components.
type RaftLog struct {
	noCopy writerNoCopy

	directory *filesystem.Directory
	access    raftWriterAccess
	options   RaftWriterOptions
	buffers   *raftWriterBuffers
	terms     []uint64
	segments  []RaftSegmentInfo

	databaseID       [16]byte
	nodeID           uint64
	durableTerm      uint64
	generation       uint64
	baseIndex        uint64
	baseTerm         uint64
	firstSequence    uint64
	lastSequence     uint64
	journalBytes     uint64
	directoryEntries uint64
	activeInfo       RaftSegmentInfo

	active       writerFile
	rotationFile writerFile
	predecessor  writerFile
	headerBuffer [RaftFileHeaderSize]byte
	prepared     *raftEncodedAppend
	failed       bool
	closed       bool
}

// OpenReplicatedWriter prepares resources and opens a completed recovery
// handoff. Call PrepareReplicatedWriter before recovery mutations when resource
// ownership must be established before those mutations begin.
func OpenReplicatedWriter(
	dir *filesystem.Directory,
	state RaftWriterState,
	opts RaftWriterOptions,
) (*RaftLog, error) {
	preparation, err := PrepareReplicatedWriter(opts)
	if err != nil {
		return nil, err
	}
	defer preparation.Close()
	return preparation.Open(dir, state)
}

// Close closes every owned handle once and releases both reservations, even
// after close errors. It never synchronizes, repairs, removes artifacts or
// closes the borrowed directory. Nil and repeated cleanup are harmless.
func (l *RaftLog) Close() error {
	if l == nil || l.closed {
		return nil
	}
	l.closed = true
	l.clearRaftPrepared()
	owned := [3]writerFile{l.rotationFile, l.predecessor, l.active}
	l.rotationFile, l.predecessor, l.active = nil, nil, nil
	var result error
	for _, file := range owned {
		if file != nil {
			if err := file.Close(); err != nil {
				result = errors.Join(result, fmt.Errorf("close replicated writer file: %w", err))
			}
		}
	}
	l.terms = nil
	l.segments = nil
	l.buffers.release()
	l.buffers = nil
	l.directory = nil
	l.access = raftWriterAccess{}
	l.options = RaftWriterOptions{}
	return result
}

// Read-only historical inspection is separate from the active writable open.
// The mutation methods on writerAccess are unused during construction.
type raftWriterAccess struct {
	scan   scanAccess
	writer writerAccess
}

func raftWriterDirectoryAccess(dir *filesystem.Directory) raftWriterAccess {
	return raftWriterAccess{scan: directoryScanAccess(dir), writer: writerDirectoryAccess(dir)}
}

func (p *RaftWriterPreparation) open(
	dir *filesystem.Directory,
	state RaftWriterState,
	access raftWriterAccess,
) (log *RaftLog, err error) {
	if p == nil || p.ended || p.buffers == nil {
		return nil, ErrWriterInvariant
	}
	opts, buffers := p.options, p.buffers
	p.ended = true
	p.options = RaftWriterOptions{}
	p.buffers = nil
	defer func() {
		if log == nil {
			buffers.release()
		}
	}()
	if dir == nil {
		return nil, ErrInvalidRaftWriterState
	}
	if access.scan.open == nil || access.scan.stat == nil ||
		access.writer.list == nil || access.writer.open == nil {
		return nil, ErrWriterInvariant
	}
	return openPreparedRaftWriter(dir, state, opts, buffers, access)
}

func openPreparedRaftWriter(
	dir *filesystem.Directory,
	state RaftWriterState,
	opts RaftWriterOptions,
	buffers *raftWriterBuffers,
	access raftWriterAccess,
) (log *RaftLog, err error) {
	activeInfo, totalBytes, err := validateRaftWriterState(state, opts)
	if err != nil {
		return nil, err
	}

	// These copies are independent of the mutable caller-owned slice backing.
	state.Segments = append([]RaftSegmentInfo(nil), state.Segments...)
	buffers.terms = buffers.terms[:len(state.Terms)]
	copy(buffers.terms, state.Terms)
	state.Terms = buffers.terms
	if err := validateRaftWriterNamespace(access, state, opts); err != nil {
		return nil, err
	}
	identity := RaftScanOptions{DatabaseID: state.DatabaseID, NodeID: state.NodeID}
	ctx := context.Background()
	for _, segment := range state.Segments {
		expected := filesystem.FileInfo{Identity: segment.Identity, Size: segment.ValidatedEnd}
		err := withScanFile(ctx, access.scan, segment.Name, expected, func(file scanFile) error {
			header, err := readRaftScanHeader(ctx, file, segment.ValidatedEnd, buffers.record, identity)
			if err != nil {
				return err
			}
			if header.SegmentNumber != segment.SegmentNumber || header.FirstJournalSequence != segment.FirstSequence {
				return ErrInvalidRaftWriterState
			}
			return nil
		})
		if err != nil {
			return nil, errors.Join(ErrInvalidRaftWriterState, err)
		}
	}

	active, openErr := access.writer.open(activeInfo.Name)
	if active != nil {
		defer func() {
			if log == nil {
				if closeErr := active.Close(); closeErr != nil {
					err = errors.Join(err, fmt.Errorf("close unsuccessful replicated writer open: %w", closeErr))
				}
			}
		}()
	}
	if openErr != nil {
		return nil, openErr
	}
	if active == nil {
		return nil, ErrWriterInvariant
	}
	if err := verifyRaftWriterActive(access.scan, active, activeInfo); err != nil {
		return nil, err
	}
	header, err := readRaftScanHeader(ctx, active, activeInfo.ValidatedEnd, buffers.record, identity)
	if err != nil {
		return nil, errors.Join(ErrInvalidRaftWriterState, err)
	}
	if header.SegmentNumber != activeInfo.SegmentNumber || header.FirstJournalSequence != activeInfo.FirstSequence {
		return nil, ErrInvalidRaftWriterState
	}
	if err := validateRaftWriterNamespace(access, state, opts); err != nil {
		return nil, err
	}
	if err := verifyRaftWriterActive(access.scan, active, activeInfo); err != nil {
		return nil, err
	}
	return &RaftLog{
		directory:        dir,
		access:           access,
		options:          opts,
		buffers:          buffers,
		terms:            buffers.terms,
		segments:         state.Segments,
		databaseID:       state.DatabaseID,
		nodeID:           state.NodeID,
		durableTerm:      state.HardStateTerm,
		generation:       state.Generation,
		baseIndex:        state.BaseIndex,
		baseTerm:         state.BaseTerm,
		firstSequence:    scopedFirstSequence(state.FirstSequence),
		lastSequence:     state.LastSequence,
		journalBytes:     totalBytes,
		directoryEntries: state.DirectoryEntries,
		activeInfo:       activeInfo,
		active:           active,
	}, nil
}

func validateRaftWriterState(state RaftWriterState, opts RaftWriterOptions) (RaftSegmentInfo, uint64, error) {
	invalid := func() (RaftSegmentInfo, uint64, error) {
		return RaftSegmentInfo{}, 0, ErrInvalidRaftWriterState
	}
	if state.DatabaseID == ([16]byte{}) || state.NodeID == 0 || len(state.Segments) == 0 {
		return invalid()
	}
	if uint64(len(state.Segments)) > opts.MaxSegments {
		return RaftSegmentInfo{}, 0, ErrSegmentLimitExceeded
	}
	if state.DirectoryEntries < uint64(len(state.Segments))+1 {
		return invalid()
	}
	if state.DirectoryEntries > opts.MaxDirectoryEntries {
		return RaftSegmentInfo{}, 0, ErrDirectoryEntryLimitExceeded
	}
	if uint64(len(state.Terms)) > opts.MaxLogicalEntries {
		return RaftSegmentInfo{}, 0, ErrLogicalLogLimitExceeded
	}
	if (state.Generation == 0 && ((len(state.Terms) == 0) != (state.LastSequence == 0) || state.BaseIndex != 0 || state.BaseTerm != 0 || state.FirstSequence > 1)) ||
		(state.Generation != 0 && (state.BaseIndex == 0 || state.BaseTerm == 0 || state.BaseTerm > state.HardStateTerm || state.FirstSequence == 0 || state.LastSequence < state.FirstSequence-1)) ||
		uint64(len(state.Terms)) > state.LastSequence || uint64(len(state.Terms)) > ^uint64(0)-state.BaseIndex {
		return invalid()
	}
	if state.Generation != 0 && uint64(len(state.Terms)) > state.LastSequence-(state.FirstSequence-1) {
		return invalid()
	}
	previousTerm := state.BaseTerm
	for _, term := range state.Terms {
		if term == 0 || term < previousTerm || term > state.HardStateTerm {
			return invalid()
		}
		previousTerm = term
	}

	seen := make(map[filesystem.FileIdentity]bool, len(state.Segments))
	next := scopedFirstSequence(state.FirstSequence)
	last := next - 1
	var totalBytes uint64
	exhausted := false
	for position, segment := range state.Segments {
		number, err := parseRaftScopedName(segment.Name, state.Generation, false)
		if err != nil {
			return RaftSegmentInfo{}, 0, errors.Join(ErrInvalidRaftWriterState, err)
		}
		if number != uint64(position)+1 || number != segment.SegmentNumber ||
			!segment.Identity.Same(segment.Identity) || seen[segment.Identity] ||
			segment.ValidatedEnd < RaftFileHeaderSize || segment.ObservedSize < segment.ValidatedEnd ||
			exhausted || segment.FirstSequence != next {
			return invalid()
		}
		seen[segment.Identity] = true
		if segment.MutationCount == 0 {
			if position != len(state.Segments)-1 || segment.LastSequence != 0 || segment.ValidatedEnd != RaftFileHeaderSize {
				return invalid()
			}
		} else {
			if segment.LastSequence < segment.FirstSequence {
				return invalid()
			}
			// FirstSequence is positive, so difference+1 is representable.
			count := segment.LastSequence - segment.FirstSequence + 1
			bodyBytes := uint64(segment.ValidatedEnd - RaftFileHeaderSize)
			if count != segment.MutationCount || count > bodyBytes/RaftMutationHeaderSize {
				return invalid()
			}
			// Division avoids overflowing either size/count product.
			minimumCount := bodyBytes / MaxRaftMutationSize
			if bodyBytes%MaxRaftMutationSize != 0 {
				minimumCount++
			}
			if count < minimumCount {
				return invalid()
			}
			last = segment.LastSequence
			if last == ^uint64(0) {
				exhausted = true
			} else {
				next = last + 1
			}
		}
		size := uint64(segment.ValidatedEnd)
		if size > opts.MaxJournalBytes-totalBytes {
			return RaftSegmentInfo{}, 0, ErrWALSizeLimitExceeded
		}
		totalBytes += size
	}
	if state.LastSequence != last {
		return invalid()
	}
	return state.Segments[len(state.Segments)-1], totalBytes, nil
}

// validateRaftWriterNamespace checks only the journal namespace and total
// entry count. Other artifact names and contents remain coordinator policy.
func validateRaftWriterNamespace(access raftWriterAccess, state RaftWriterState, opts RaftWriterOptions) error {
	names, err := access.writer.list(opts.MaxDirectoryEntries)
	if err != nil {
		if errors.Is(err, filesystem.ErrEntryLimitExceeded) {
			return errors.Join(ErrDirectoryEntryLimitExceeded, err)
		}
		return err
	}
	if uint64(len(names)) > opts.MaxDirectoryEntries {
		return ErrDirectoryEntryLimitExceeded
	}
	if uint64(len(names)) != state.DirectoryEntries {
		return ErrInvalidRaftWriterState
	}
	expected := make(map[string]RaftSegmentInfo, len(state.Segments))
	for _, segment := range state.Segments {
		expected[segment.Name] = segment
	}
	seen := make(map[string]bool, len(names))
	found := 0
	lockPresent := false
	for _, name := range names {
		if seen[name] {
			return ErrInvalidRaftWriterState
		}
		seen[name] = true
		if name == "LOCK" {
			lockPresent = true
		}
		if !strings.HasPrefix(name, raftSegmentPrefix) && !strings.HasPrefix(name, raftTemporaryPrefix) {
			continue
		}
		generation, temporary, err := raftArtifactScope(name)
		if err != nil {
			return errors.Join(ErrInvalidRaftWriterState, err)
		}
		if generation != state.Generation {
			continue
		}
		if temporary {
			return ErrInvalidRaftWriterState
		}
		segment, exists := expected[name]
		if !exists {
			return ErrInvalidRaftWriterState
		}
		current, err := access.scan.stat(name)
		if err != nil {
			return errors.Join(ErrInvalidRaftWriterState, err)
		}
		if current.Size != segment.ValidatedEnd || !current.Identity.Same(segment.Identity) {
			return ErrSegmentChanged
		}
		found++
	}
	if !lockPresent || found != len(state.Segments) {
		return ErrInvalidRaftWriterState
	}
	return nil
}

func verifyRaftWriterActive(access scanAccess, file writerFile, expected RaftSegmentInfo) error {
	opened, err := file.Info()
	if err != nil {
		return err
	}
	named, err := access.stat(expected.Name)
	if err != nil {
		return errors.Join(ErrSegmentChanged, err)
	}
	if opened.Size != expected.ValidatedEnd || named.Size != expected.ValidatedEnd ||
		!opened.Identity.Same(expected.Identity) || !named.Identity.Same(expected.Identity) {
		return ErrSegmentChanged
	}
	return nil
}
