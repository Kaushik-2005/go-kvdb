package wal

import (
	"errors"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
)

var (
	// ErrInvalidRaftWriterOptions identifies invalid replicated writer limits.
	ErrInvalidRaftWriterOptions = errors.New("wal: invalid replicated writer options")
	// ErrInvalidRaftWriterState identifies an inconsistent post-recovery handoff.
	ErrInvalidRaftWriterState = errors.New("wal: invalid replicated writer state")
)

// RaftWriterOptions supplies explicit limits and a borrowed shared budget.
// SegmentTarget is a rotation policy, not a limit on historical file lengths.
type RaftWriterOptions struct {
	SegmentTarget         uint64
	MaxSegments           uint64
	MaxJournalBytes       uint64
	MaxLogicalEntries     uint64
	MaxDirectoryEntries   uint64
	MaxTemporaryArtifacts uint64
	Budget                *resource.Budget
}

// RaftWriterState describes completed recovery or initialization. The
// coordinator has validated all journal history, completed repairs and
// synchronization, and validated the database-wide artifact allowlist.
//
// Terms contains the final logical log's terms beginning at index one.
// Both slices remain caller-owned and must remain unchanged during Open.
// A writer independently copies their contents rather than retaining them.
type RaftWriterState struct {
	// Generation zero preserves the original journal. Positive generations
	// are anchored by an independently validated checkpoint.
	Generation       uint64
	BaseIndex        uint64
	BaseTerm         uint64
	FirstSequence    uint64
	DatabaseID       [16]byte
	NodeID           uint64
	HardStateTerm    uint64
	Segments         []RaftSegmentInfo
	LastSequence     uint64
	Terms            []uint64
	DirectoryEntries uint64
}

// RaftReplacement supplies one logical replacement without a journal sequence.
// Command is borrowed for the synchronous operation; it is not retained.
// Raft, rather than this representation, authorizes committed-prefix safety.
type RaftReplacement struct {
	ReplacementIndex   uint64
	RetainedPrefixTerm uint64
	EntryTerm          uint64
	Kind               RaftEntryKind
	Command            []byte
}

// RaftAppendResult contains confirmed metadata after a successful mutation.
// JournalSequence is independent of the resulting logical log index.
type RaftAppendResult struct {
	JournalSequence uint64
	LastLogIndex    uint64
	LastLogTerm     uint64
}

// RaftWriterPreparation owns predictable resources before filesystem changes.
// It is single-owner, non-copyable and permits one Open attempt. It provides
// no authority to repair files or activate a recovered node.
type RaftWriterPreparation struct {
	noCopy writerNoCopy

	options RaftWriterOptions
	buffers *raftWriterBuffers
	ended   bool
}

type raftWriterBuffers struct {
	record      []byte
	recordLease *resource.Reservation
	terms       []uint64
	termLease   *resource.Reservation
}

// PrepareReplicatedWriter reserves both buffers before allocating either.
// It performs no filesystem operations and borrows, rather than owns, Budget.
func PrepareReplicatedWriter(opts RaftWriterOptions) (*RaftWriterPreparation, error) {
	if err := validateRaftWriterOptions(opts); err != nil {
		return nil, err
	}
	buffers := &raftWriterBuffers{}
	complete := false
	defer func() {
		if !complete {
			buffers.release()
		}
	}()
	var err error
	buffers.recordLease, err = opts.Budget.Acquire(MaxRaftMutationSize)
	if err != nil {
		return nil, err
	}
	buffers.termLease, err = opts.Budget.Acquire(opts.MaxLogicalEntries * 8)
	if err != nil {
		return nil, err
	}
	buffers.record = make([]byte, MaxRaftMutationSize)
	buffers.terms = make([]uint64, 0, int(opts.MaxLogicalEntries))
	complete = true
	return &RaftWriterPreparation{options: opts, buffers: buffers}, nil
}

// Open consumes this preparation's single attempt. Success transfers owned
// buffers into RaftLog. Any failed attempt releases them. The directory remains
// caller-owned in either case. Open does not replay, repair or synchronize.
func (p *RaftWriterPreparation) Open(
	dir *filesystem.Directory,
	state RaftWriterState,
) (*RaftLog, error) {
	return p.open(dir, state, raftWriterDirectoryAccess(dir))
}

// Close releases only untransferred resources. Nil, repeated cleanup and
// deferred cleanup after successful ownership transfer are harmless.
func (p *RaftWriterPreparation) Close() {
	if p == nil {
		return
	}
	p.ended = true
	p.buffers.release()
	p.buffers = nil
	p.options = RaftWriterOptions{}
}

func (b *raftWriterBuffers) release() {
	if b == nil {
		return
	}
	b.record = nil
	b.terms = nil
	b.recordLease.Release()
	b.termLease.Release()
	b.recordLease = nil
	b.termLease = nil
}

func validateRaftWriterOptions(opts RaftWriterOptions) error {
	maxInt := uint64(^uint(0) >> 1)
	if opts.Budget == nil ||
		opts.SegmentTarget < MinRaftSegmentTarget || opts.SegmentTarget > uint64(1<<63-1) ||
		opts.MaxSegments == 0 || opts.MaxSegments > maxInt ||
		opts.MaxJournalBytes < RaftFileHeaderSize ||
		opts.MaxLogicalEntries == 0 || opts.MaxLogicalEntries > maxInt/8 ||
		opts.MaxDirectoryEntries == 0 || opts.MaxDirectoryEntries > maxInt ||
		opts.MaxTemporaryArtifacts == 0 {
		return ErrInvalidRaftWriterOptions
	}
	return nil
}
