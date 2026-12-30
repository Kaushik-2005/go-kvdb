package wal

import (
	"errors"
	"io"
)

// raftEncodedAppend owns no payload allocation. It identifies the sole live
// record in its owner's scratch, which must survive any intervening rotation.
type raftEncodedAppend struct {
	owner  *RaftLog
	plan   raftAppendPlan
	header RaftMutationHeader
}

func (l *RaftLog) raftAppendStateError() error {
	if l == nil || l.closed || l.buffers == nil || l.active == nil || l.directory == nil {
		return l.raftAppendFailure(AppendNotStarted, LogFailed, ErrLogClosed)
	}
	if l.failed {
		return l.raftAppendFailure(AppendNotStarted, LogFailed, ErrLogFailed)
	}
	return nil
}

// encodeRaftAppend verifies the predecessor and copies command bytes into
// reserved scratch before rotation or writing. The token retains no caller
// storage. An unexpected encoding failure is an internal invariant failure.
func (l *RaftLog) encodeRaftAppend(
	plan raftAppendPlan,
	replacement RaftReplacement,
) (*raftEncodedAppend, error) {
	if err := l.raftAppendStateError(); err != nil {
		return nil, err
	}
	fail := func(cause error) (*raftEncodedAppend, error) {
		return nil, l.raftAppendFailure(AppendNotStarted, LogFailed, cause)
	}
	if l.prepared != nil || !l.matchesRaftAppendBase(plan) {
		return fail(ErrWriterInvariant)
	}
	mutation := RaftMutation{
		Kind: replacement.Kind, JournalSequence: plan.header.JournalSequence,
		ReplacementIndex:   replacement.ReplacementIndex,
		RetainedPrefixTerm: replacement.RetainedPrefixTerm,
		EntryTerm:          replacement.EntryTerm, Command: replacement.Command,
	}
	header, err := raftHeaderForMutation(mutation)
	if err != nil || header != plan.header {
		return fail(errors.Join(ErrWriterInvariant, err))
	}
	if err := verifyRaftWriterActive(l.access.scan, l.active, l.activeInfo); err != nil {
		return fail(err)
	}
	n, err := EncodeRaftMutation(l.buffers.record, mutation)
	if err != nil || n != plan.size {
		return fail(errors.Join(ErrWriterInvariant, err))
	}
	header, err = DecodeRaftMutationHeader(l.buffers.record[:RaftMutationHeaderSize])
	if err != nil {
		return fail(errors.Join(ErrWriterInvariant, err))
	}
	expected := plan.header
	expected.CommandCRC = header.CommandCRC
	if header != expected {
		return fail(ErrWriterInvariant)
	}
	encoded := &raftEncodedAppend{owner: l, plan: plan, header: header}
	l.prepared = encoded
	return encoded, nil
}

// appendEncodedRaft performs one positioned record write and one sync. A
// rotation plan is accepted only after its successor is installed and all
// predecessor/temporary handles have completed their close attempts.
// No successful bookkeeping change allocates a backing buffer.
func (l *RaftLog) appendEncodedRaft(encoded *raftEncodedAppend) (RaftAppendResult, error) {
	if err := l.raftAppendStateError(); err != nil {
		return RaftAppendResult{}, err
	}
	notStarted := func(cause error) (RaftAppendResult, error) {
		return RaftAppendResult{}, l.raftAppendFailure(AppendNotStarted, LogFailed, cause)
	}
	if encoded == nil || encoded.owner != l || l.prepared != encoded ||
		l.rotationFile != nil || l.predecessor != nil || !l.matchesRaftAppendTarget(encoded.plan) {
		return notStarted(ErrWriterInvariant)
	}
	plan, header := encoded.plan, encoded.header
	expected := plan.header
	expected.CommandCRC = header.CommandCRC
	if header != expected {
		return notStarted(ErrWriterInvariant)
	}
	current, err := DecodeRaftMutationHeader(l.buffers.record[:RaftMutationHeaderSize])
	if err != nil || current != header {
		return notStarted(errors.Join(ErrWriterInvariant, err))
	}
	if _, err := DecodeRaftMutationView(l.buffers.record[:plan.size]); err != nil {
		return notStarted(errors.Join(ErrWriterInvariant, err))
	}
	if l.activeInfo.MutationCount == ^uint64(0) ||
		l.activeInfo.ValidatedEnd > int64(1<<63-1)-int64(plan.size) ||
		uint64(plan.size) > l.options.MaxJournalBytes-l.journalBytes {
		return notStarted(ErrWriterInvariant)
	}
	if err := verifyRaftWriterActive(l.access.scan, l.active, l.activeInfo); err != nil {
		return notStarted(err)
	}

	// Invocation, not reported progress, begins persistence uncertainty.
	n, writeErr := l.active.WriteAt(l.buffers.record[:plan.size], l.activeInfo.ValidatedEnd)
	if n < 0 || n > plan.size {
		writeErr = errors.Join(ErrWriterInvariant, writeErr)
	} else if n != plan.size && writeErr == nil {
		writeErr = io.ErrShortWrite
	}
	if writeErr != nil {
		return RaftAppendResult{}, l.raftAppendFailure(AppendMayHavePersisted, LogFailed, writeErr)
	}
	if err := l.active.Sync(); err != nil {
		return RaftAppendResult{}, l.raftAppendFailure(AppendMayHavePersisted, LogFailed, err)
	}

	// All sizes, indexes and capacities were checked before writing. There are
	// no fallible operations between these confirmed updates and return.
	l.terms = append(l.terms[:int(header.ReplacementIndex-l.baseIndex-1)], header.EntryTerm)
	l.buffers.terms = l.terms
	l.lastSequence = header.JournalSequence
	l.activeInfo.ValidatedEnd += int64(plan.size)
	l.activeInfo.ObservedSize = l.activeInfo.ValidatedEnd
	l.activeInfo.LastSequence = header.JournalSequence
	l.activeInfo.MutationCount++
	l.segments[len(l.segments)-1] = l.activeInfo
	l.journalBytes += uint64(plan.size)
	result := RaftAppendResult{
		JournalSequence: header.JournalSequence,
		LastLogIndex:    header.ReplacementIndex, LastLogTerm: header.EntryTerm,
	}
	l.clearRaftPrepared()
	return result, nil
}

func (l *RaftLog) clearRaftPrepared() {
	if l == nil || l.prepared == nil {
		return
	}
	encoded := l.prepared
	l.prepared = nil
	*encoded = raftEncodedAppend{}
}

// validRaftAppendPlan requires a live writer but permits either pre-rotation
// or post-rotation metadata. It never touches filesystem state.
func (l *RaftLog) validRaftAppendPlan(plan raftAppendPlan) bool {
	if !l.validRaftAppendBookkeeping() ||
		validateRaftMutationHeader(plan.header) != nil || plan.header.CommandCRC != 0 ||
		plan.baseSequence == ^uint64(0) || plan.header.JournalSequence != plan.baseSequence+1 ||
		l.lastSequence != plan.baseSequence || l.durableTerm != plan.durableTerm ||
		uint64(len(l.terms)) != plan.baseLogicalCount ||
		plan.size != int(plan.header.TotalLength) || plan.baseActiveSize < RaftFileHeaderSize ||
		plan.baseSegmentNumber == 0 || plan.baseSegmentCount == 0 ||
		plan.baseJournalBytes > l.options.MaxJournalBytes {
		return false
	}
	activeBytes := uint64(plan.baseActiveSize)
	rotation := activeBytes > l.options.SegmentTarget || uint64(plan.size) > l.options.SegmentTarget-activeBytes
	additional := uint64(plan.size)
	if rotation {
		additional += RaftFileHeaderSize
		if plan.baseMutationCount == 0 || plan.baseSegmentNumber == ^uint64(0) || plan.baseSegmentCount >= l.options.MaxSegments {
			return false
		}
	}
	if rotation != plan.rotation || additional != plan.additionalBytes || additional > l.options.MaxJournalBytes-plan.baseJournalBytes {
		return false
	}
	history := raftReplayState{terms: l.terms, baseIndex: l.baseIndex, baseTerm: l.baseTerm, hardStateTerm: l.durableTerm, next: plan.header.JournalSequence}
	return history.checkHistory(plan.header) == nil
}

func (l *RaftLog) matchesRaftAppendBase(plan raftAppendPlan) bool {
	return l.validRaftAppendPlan(plan) &&
		l.activeInfo.SegmentNumber == plan.baseSegmentNumber &&
		l.activeInfo.ValidatedEnd == plan.baseActiveSize &&
		l.activeInfo.MutationCount == plan.baseMutationCount &&
		uint64(len(l.segments)) == plan.baseSegmentCount && l.journalBytes == plan.baseJournalBytes
}

func (l *RaftLog) matchesRaftAppendTarget(plan raftAppendPlan) bool {
	if !plan.rotation {
		return l.matchesRaftAppendBase(plan)
	}
	if !l.validRaftAppendPlan(plan) {
		return false
	}
	// validRaftAppendPlan checked successors and aggregate arithmetic first.
	return l.activeInfo.SegmentNumber == plan.baseSegmentNumber+1 &&
		l.activeInfo.FirstSequence == plan.header.JournalSequence &&
		l.activeInfo.ValidatedEnd == RaftFileHeaderSize && l.activeInfo.ObservedSize == RaftFileHeaderSize &&
		l.activeInfo.MutationCount == 0 && l.activeInfo.LastSequence == 0 &&
		uint64(len(l.segments)) == plan.baseSegmentCount+1 &&
		l.journalBytes == plan.baseJournalBytes+RaftFileHeaderSize
}
