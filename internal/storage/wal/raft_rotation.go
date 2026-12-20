package wal

import (
	"context"
	"errors"
	"go-kvdb/internal/storage/filesystem"
	"io"
	"strings"
)

// ReplaceAndSync durably appends one physical journal mutation and then
// confirms its logical suffix replacement.
//
// durableTerm asserts already durable hard state. The coordinator must
// serialize filesystem mutations across this writer and other components.
//
// replacement.Command must remain unchanged until this call returns.
// The writer retains no caller-owned command bytes.
//
// Every failure returns a zero result and an inspectable AppendError.
// Committed-prefix protection remains the responsibility of Raft.
func (l *RaftLog) ReplaceAndSync(
	durableTerm uint64,
	replacement RaftReplacement,
) (RaftAppendResult, error) {
	plan, err := l.planRaftReplacement(durableTerm, replacement)
	if err != nil {
		return RaftAppendResult{}, err
	}

	var entries uint64
	if plan.rotation {
		entries, err = l.preflightRaftRotation(plan)
		if err != nil {
			return RaftAppendResult{}, err
		}
	}

	encoded, err := l.encodeRaftAppend(plan, replacement)
	if err != nil {
		return RaftAppendResult{}, err
	}

	if plan.rotation {
		if err := l.rotateEncodedRaft(encoded, entries); err != nil {
			return RaftAppendResult{}, err
		}
	}

	return l.appendEncodedRaft(encoded)
}

// preflightRaftRotation inspects the current namespace rather than trusting
// the entry count captured when the writer opened.
//
// Other components' artifact validity remains coordinator policy. Every
// ".tmp" suffix consumes temporary capacity conservatively; counting a name
// does not authorize adopting, deleting or promoting it.
func (l *RaftLog) preflightRaftRotation(
	plan raftAppendPlan,
) (uint64, error) {
	if err := l.raftAppendStateError(); err != nil {
		return 0, err
	}

	fail := func(cause error, health LogHealth) (uint64, error) {
		return 0, l.raftAppendFailure(AppendNotStarted, health, cause)
	}

	if !plan.rotation || !l.matchesRaftAppendBase(plan) ||
		l.prepared != nil || l.rotationFile != nil ||
		l.predecessor != nil || l.access.writer.list == nil {
		return fail(ErrWriterInvariant, LogFailed)
	}

	names, err := l.access.writer.list(l.options.MaxDirectoryEntries)
	if err != nil {
		if errors.Is(err, filesystem.ErrEntryLimitExceeded) {
			return fail(
				errors.Join(ErrDirectoryEntryLimitExceeded, err),
				LogUsable,
			)
		}
		return fail(err, LogFailed)
	}

	entries := uint64(len(names))
	if entries > l.options.MaxDirectoryEntries {
		return fail(ErrDirectoryEntryLimitExceeded, LogUsable)
	}

	// Reuse the existing namespace validator against this exact listing.
	// It checks LOCK, duplicate names, expected segment identities/sizes,
	// canonical segment names and absence of replicated temporary files.
	access := l.access
	access.writer.list = func(uint64) ([]string, error) {
		return names, nil
	}
	state := RaftWriterState{
		Segments:         l.segments,
		DirectoryEntries: entries,
	}
	if err := validateRaftWriterNamespace(access, state, l.options); err != nil {
		return fail(err, LogFailed)
	}

	var temporaryCount uint64
	for _, name := range names {
		if strings.HasSuffix(name, ".tmp") {
			temporaryCount++
		}
	}

	// Publication temporarily needs both the temporary and final names.
	if l.options.MaxDirectoryEntries-entries < 2 {
		return fail(ErrDirectoryEntryLimitExceeded, LogUsable)
	}
	if temporaryCount >= l.options.MaxTemporaryArtifacts {
		return fail(ErrTemporaryArtifactLimitExceeded, LogUsable)
	}

	return entries, nil
}

// rotateEncodedRaft preserves the encoded mutation while publishing an empty
// successor. entries comes from the immediately preceding namespace preflight;
// exclusive coordinator ownership prevents intervening filesystem mutations.
func (l *RaftLog) rotateEncodedRaft(
	encoded *raftEncodedAppend,
	entries uint64,
) error {
	if err := l.raftAppendStateError(); err != nil {
		return err
	}

	fail := func(cause error) error {
		return l.raftAppendFailure(AppendNotStarted, LogFailed, cause)
	}

	if encoded == nil || encoded.owner != l || l.prepared != encoded ||
		!encoded.plan.rotation || !l.matchesRaftAppendBase(encoded.plan) ||
		l.rotationFile != nil || l.predecessor != nil ||
		l.access.writer.create == nil || l.access.writer.publish == nil ||
		entries < uint64(len(l.segments))+1 ||
		entries > l.options.MaxDirectoryEntries ||
		l.options.MaxDirectoryEntries-entries < 2 {
		return fail(ErrWriterInvariant)
	}

	plan := encoded.plan
	nextNumber := plan.baseSegmentNumber + 1

	header := RaftFileHeader{
		DatabaseID:           l.databaseID,
		NodeID:               l.nodeID,
		SegmentNumber:        nextNumber,
		FirstJournalSequence: plan.header.JournalSequence,
	}
	n, err := EncodeRaftFileHeader(l.headerBuffer[:], header)
	if err != nil || n != RaftFileHeaderSize {
		return fail(errors.Join(ErrWriterInvariant, err))
	}

	var finalBuffer [RaftSegmentNameSize]byte
	if _, err := FormatRaftSegmentName(finalBuffer[:], nextNumber); err != nil {
		return fail(errors.Join(ErrWriterInvariant, err))
	}
	finalName := string(finalBuffer[:])

	var temporaryBuffer [RaftTemporaryNameSize]byte
	if _, err := FormatRaftTemporaryName(temporaryBuffer[:], nextNumber); err != nil {
		return fail(errors.Join(ErrWriterInvariant, err))
	}
	temporaryName := string(temporaryBuffer[:])

	// Prepare metadata backing before the first filesystem mutation.
	// Publication success must not require growing this slice.
	segments := make([]RaftSegmentInfo, len(l.segments)+1)
	copy(segments, l.segments)

	if err := verifyRaftWriterActive(l.access.scan, l.active, l.activeInfo); err != nil {
		return fail(err)
	}

	// Explicitly seal the predecessor before publishing its successor.
	if err := l.active.Sync(); err != nil {
		return fail(err)
	}

	successor, createErr := l.access.writer.create(temporaryName)
	if successor != nil {
		l.rotationFile = successor
	}
	if createErr != nil {
		return fail(createErr)
	}
	if successor == nil {
		return fail(ErrWriterInvariant)
	}

	created, err := successor.Info()
	if err != nil {
		return fail(err)
	}
	if created.Size != 0 || !created.Identity.Same(created.Identity) {
		return fail(ErrSegmentChanged)
	}
	for _, segment := range l.segments {
		if created.Identity.Same(segment.Identity) {
			return fail(ErrSegmentChanged)
		}
	}

	n, err = successor.WriteAt(l.headerBuffer[:], 0)
	if n < 0 || n > RaftFileHeaderSize {
		return fail(errors.Join(ErrWriterInvariant, err))
	}
	if err != nil {
		return fail(err)
	}
	if n != RaftFileHeaderSize {
		return fail(io.ErrShortWrite)
	}

	expected := RaftSegmentInfo{
		Name:          temporaryName,
		SegmentNumber: nextNumber,
		Identity:      created.Identity,
		ObservedSize:  RaftFileHeaderSize,
		FirstSequence: plan.header.JournalSequence,
		ValidatedEnd:  RaftFileHeaderSize,
	}
	if err := verifyRaftWriterActive(l.access.scan, successor, expected); err != nil {
		return fail(err)
	}

	// Read back through the separate header buffer. The waiting mutation
	// remains intact in l.buffers.record.
	written, err := readRaftScanHeader(
		context.Background(),
		successor,
		RaftFileHeaderSize,
		l.headerBuffer[:],
		RaftScanOptions{
			DatabaseID: l.databaseID,
			NodeID:     l.nodeID,
		},
	)
	if err != nil {
		return fail(err)
	}
	if written != header {
		return fail(ErrSegmentChanged)
	}

	// PublishNew performs file sync, link, directory sync, temporary-name
	// removal and another directory sync. Failure preserves artifacts.
	if err := l.access.writer.publish(successor, finalName); err != nil {
		return fail(err)
	}

	// Publication succeeded. Never roll back to the predecessor.
	expected.Name = finalName
	segments[len(segments)-1] = expected

	l.predecessor = l.active
	l.active = successor
	l.rotationFile = nil
	l.activeInfo = expected
	l.segments = segments
	l.journalBytes = plan.baseJournalBytes + RaftFileHeaderSize
	l.directoryEntries = entries + 1

	if err := verifyRaftWriterActive(l.access.scan, l.active, l.activeInfo); err != nil {
		return fail(err)
	}

	// Invalidate ownership before the sole close attempt.
	predecessor := l.predecessor
	l.predecessor = nil
	if err := predecessor.Close(); err != nil {
		return fail(err)
	}

	return nil
}
