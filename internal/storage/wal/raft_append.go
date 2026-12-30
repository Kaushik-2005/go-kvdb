package wal

import "errors"

// ErrInvalidDurableTerm identifies a decreasing assertion or an entry term
// beyond the asserted durable hard-state term.
var ErrInvalidDurableTerm = errors.New("wal: invalid durable-term assertion")

// raftAppendPlan contains scalar metadata only, never a borrowed command.
// It establishes logical and physical-journal capacity, not append authority.
// The caller must still perform fresh namespace checks when rotating, verify
// the active file, encode, and complete all required durability operations.
type raftAppendPlan struct {
	header          RaftMutationHeader
	size            int
	rotation        bool
	additionalBytes uint64

	baseSequence      uint64
	baseLogicalCount  uint64
	baseSegmentNumber uint64
	baseActiveSize    int64
	baseMutationCount uint64
	baseSegmentCount  uint64
	baseJournalBytes  uint64
	durableTerm       uint64
}

// planRaftReplacement performs no I/O, encoding or payload allocation.
// A structurally valid, nondecreasing durable-term assertion is retained before
// history or capacity checks, independently of the mutation's later outcome.
// It never changes the confirmed journal sequence, log or file metadata.
func (l *RaftLog) planRaftReplacement(
	durableTerm uint64,
	replacement RaftReplacement,
) (raftAppendPlan, error) {
	if l == nil || l.closed || l.buffers == nil || l.active == nil || l.directory == nil {
		return raftAppendPlan{}, l.raftAppendFailure(AppendNotStarted, LogFailed, ErrLogClosed)
	}
	if l.failed {
		return raftAppendPlan{}, l.raftAppendFailure(AppendNotStarted, LogFailed, ErrLogFailed)
	}
	if l.prepared != nil {
		return raftAppendPlan{}, l.raftAppendFailure(AppendNotStarted, LogFailed, ErrWriterInvariant)
	}

	// A placeholder sequence validates representation before deriving a next
	// sequence. The assigned value is substituted only after exhaustion checks.
	header, err := raftHeaderForMutation(RaftMutation{
		Kind:               replacement.Kind,
		JournalSequence:    1,
		ReplacementIndex:   replacement.ReplacementIndex,
		RetainedPrefixTerm: replacement.RetainedPrefixTerm,
		EntryTerm:          replacement.EntryTerm,
		Command:            replacement.Command,
	})
	if err != nil {
		return raftAppendPlan{}, l.raftAppendFailure(AppendNotStarted, LogUsable, err)
	}
	if !l.validRaftAppendBookkeeping() {
		return raftAppendPlan{}, l.raftAppendFailure(AppendNotStarted, LogFailed, ErrWriterInvariant)
	}
	if l.lastSequence == ^uint64(0) {
		return raftAppendPlan{}, l.raftAppendFailure(AppendNotStarted, LogUsable, ErrJournalSequenceExhausted)
	}
	header.JournalSequence = l.lastSequence + 1
	if durableTerm < l.durableTerm || header.EntryTerm > durableTerm {
		return raftAppendPlan{}, l.raftAppendFailure(AppendNotStarted, LogUsable, ErrInvalidDurableTerm)
	}
	l.durableTerm = durableTerm

	// This shared validator is read-only and does not perform scanner replay.
	history := raftReplayState{terms: l.terms, baseIndex: l.baseIndex, baseTerm: l.baseTerm, hardStateTerm: durableTerm, next: header.JournalSequence}
	if err := history.checkHistory(header); err != nil {
		return raftAppendPlan{}, l.raftAppendFailure(AppendNotStarted, LogUsable, err)
	}

	size := int(header.TotalLength)
	recordBytes := uint64(size)
	activeBytes := uint64(l.activeInfo.ValidatedEnd)
	rotation := activeBytes > l.options.SegmentTarget || recordBytes > l.options.SegmentTarget-activeBytes
	if rotation && l.activeInfo.MutationCount == 0 {
		return raftAppendPlan{}, l.raftAppendFailure(AppendNotStarted, LogFailed, ErrWriterInvariant)
	}
	if rotation && l.activeInfo.SegmentNumber == ^uint64(0) {
		return raftAppendPlan{}, l.raftAppendFailure(AppendNotStarted, LogUsable, ErrSegmentNumberExhausted)
	}
	if rotation && uint64(len(l.segments)) >= l.options.MaxSegments {
		return raftAppendPlan{}, l.raftAppendFailure(AppendNotStarted, LogUsable, ErrSegmentLimitExceeded)
	}
	additional := recordBytes
	if rotation {
		// Both operands are fixed format bounds, so this cannot overflow.
		additional += RaftFileHeaderSize
	}
	if additional > l.options.MaxJournalBytes-l.journalBytes {
		return raftAppendPlan{}, l.raftAppendFailure(AppendNotStarted, LogUsable, ErrWALSizeLimitExceeded)
	}
	return raftAppendPlan{
		header:            header,
		size:              size,
		rotation:          rotation,
		additionalBytes:   additional,
		baseSequence:      l.lastSequence,
		baseLogicalCount:  uint64(len(l.terms)),
		baseSegmentNumber: l.activeInfo.SegmentNumber,
		baseActiveSize:    l.activeInfo.ValidatedEnd,
		baseMutationCount: l.activeInfo.MutationCount,
		baseSegmentCount:  uint64(len(l.segments)),
		baseJournalBytes:  l.journalBytes,
		durableTerm:       durableTerm,
	}, nil
}

// validRaftAppendBookkeeping checks constant-time boundaries. Construction and
// confirmed updates, rather than a complete rescan per call, establish history.
func (l *RaftLog) validRaftAppendBookkeeping() bool {
	if validateRaftWriterOptions(l.options) != nil ||
		l.databaseID == ([16]byte{}) || l.nodeID == 0 ||
		len(l.segments) == 0 || uint64(len(l.segments)) > l.options.MaxSegments ||
		l.activeInfo != l.segments[len(l.segments)-1] ||
		l.activeInfo.SegmentNumber == 0 || !l.activeInfo.Identity.Same(l.activeInfo.Identity) ||
		l.activeInfo.ValidatedEnd < RaftFileHeaderSize ||
		l.journalBytes < uint64(l.activeInfo.ValidatedEnd) || l.journalBytes > l.options.MaxJournalBytes ||
		len(l.buffers.record) != MaxRaftMutationSize || cap(l.buffers.record) != MaxRaftMutationSize ||
		l.buffers.recordLease == nil || l.buffers.termLease == nil ||
		l.buffers.recordLease.Size() != MaxRaftMutationSize || l.buffers.termLease.Size() != l.options.MaxLogicalEntries*8 ||
		cap(l.terms) != int(l.options.MaxLogicalEntries) ||
		(l.generation == 0 && (len(l.terms) == 0) != (l.lastSequence == 0)) ||
		(l.generation != 0 && (l.firstSequence == 0 || l.lastSequence < l.firstSequence-1 || l.baseIndex == 0 || l.baseTerm == 0)) ||
		uint64(len(l.terms)) > l.lastSequence || uint64(len(l.terms)) > ^uint64(0)-l.baseIndex {
		return false
	}
	if len(l.terms) != 0 && (l.terms[len(l.terms)-1] == 0 || l.terms[len(l.terms)-1] > l.durableTerm) {
		return false
	}
	active := l.activeInfo
	if active.FirstSequence == 0 {
		return false
	}
	if active.MutationCount == 0 {
		return active.LastSequence == 0 && active.ValidatedEnd == RaftFileHeaderSize &&
			l.lastSequence != ^uint64(0) && active.FirstSequence == l.lastSequence+1
	}
	return active.LastSequence == l.lastSequence && active.LastSequence >= active.FirstSequence &&
		active.MutationCount == active.LastSequence-active.FirstSequence+1
}

func (l *RaftLog) raftAppendFailure(persistence PersistenceState, health LogHealth, cause error) error {
	if cause == nil {
		cause = ErrWriterInvariant
		health = LogFailed
	}
	if persistence == AppendMayHavePersisted && health == LogUsable {
		cause = errors.Join(ErrWriterInvariant, cause)
		health = LogFailed
	}
	if l != nil && health == LogFailed {
		l.failed = true
		l.clearRaftPrepared()
	}
	return &AppendError{Persistence: persistence, Health: health, Err: cause}
}
