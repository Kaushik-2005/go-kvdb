package server

import (
	"errors"
	"reflect"

	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
)

var (
	errRaftLogClosed = errors.New("server: Raft log buffer closed")
	errRaftLogBusy   = errors.New("server: Raft log replacement pending")
	errRaftLogLimit  = errors.New("server: Raft log capacity exhausted")
)

type raftLogSlot struct {
	entry raft.Entry
	lease *resource.Reservation
}

// raftLogBuffer is single-owner and must not be copied.
//
// It owns its slot allocation and command buffers, but borrows its budget.
// Borrowed entry views expire when their entry is replaced or the log closes.
// Workers must copy command bytes before retaining them asynchronously.
type raftLogBuffer struct {
	budget     *resource.Budget
	slots      []raftLogSlot
	slotsLease *resource.Reservation

	count           int
	commandBytes    uint64
	maxCommandBytes uint64
	pending         *raftLogReplacement
	closed          bool

	boundary raft.LogMetadata
}

// raftLogReplacement owns one prepared entry until installation or abort.
// Only its originating buffer may install it.
type raftLogReplacement struct {
	owner *raftLogBuffer
	slot  raftLogSlot
	from  int
	bytes uint64
}

// newRaftLogBuffer constructs an empty, bounded log.
//
// Slot capacity is accounted using its actual Go representation. No unsafe
// operations or payload allocations occur while the budget lock is held.
func newRaftLogBuffer(
	budget *resource.Budget,
	maxEntries uint64,
	maxCommandBytes uint64,
) (*raftLogBuffer, error) {
	slotSize := uint64(reflect.TypeOf(raftLogSlot{}).Size())
	maxInt := uint64(^uint(0) >> 1)

	if budget == nil || maxEntries == 0 ||
		maxCommandBytes == 0 || slotSize == 0 ||
		maxEntries > maxInt/slotSize {
		return nil, errInvalidDriverOptions
	}

	lease, err := budget.Acquire(maxEntries * slotSize)
	if err != nil {
		return nil, err
	}

	return &raftLogBuffer{
		budget:          budget,
		slots:           make([]raftLogSlot, int(maxEntries)),
		slotsLease:      lease,
		maxCommandBytes: maxCommandBytes,
	}, nil
}

func (l *raftLogBuffer) live() bool {
	return l != nil && !l.closed && l.slotsLease != nil
}

// Metadata returns the last retained entry or the snapshot boundary.
func (l *raftLogBuffer) Metadata() raft.LogMetadata {
	if !l.live() {
		return raft.LogMetadata{}
	}
	if l.count == 0 {
		return l.boundary
	}
	entry := l.slots[l.count-1].entry
	return raft.LogMetadata{
		LastIndex: entry.Index,
		LastTerm:  entry.Term,
	}
}

// SnapshotBoundary returns the retained snapshot index and term.
func (l *raftLogBuffer) SnapshotBoundary() raft.LogMetadata {
	if !l.live() {
		return raft.LogMetadata{}
	}
	return l.boundary
}

// TermAt includes the snapshot boundary and virtual zero sentinel.
func (l *raftLogBuffer) TermAt(index raft.LogIndex) (raft.Term, bool) {
	if !l.live() {
		return 0, false
	}
	if index == 0 {
		return 0, true
	}
	if index == l.boundary.LastIndex {
		return l.boundary.LastTerm, true
	}
	entry, found := l.EntryAt(index)
	return entry.Term, found
}

// EntryAt returns a borrowed retained entry. A snapshot boundary is not an entry.
func (l *raftLogBuffer) EntryAt(index raft.LogIndex) (raft.Entry, bool) {
	if !l.live() || index <= l.boundary.LastIndex {
		return raft.Entry{}, false
	}
	distance := index - l.boundary.LastIndex
	if uint64(distance) > uint64(l.count) {
		return raft.Entry{}, false
	}
	entry := l.slots[int(distance)-1].entry
	entry.Command = entry.Command[:len(entry.Command):len(entry.Command)]
	return entry, true
}

// prepare copies one validated replacement without changing confirmed state.
//
// The caller must first establish that replacement is required. In particular,
// an already-matching incoming entry must not cause suffix deletion.
func (l *raftLogBuffer) prepare(
	currentTerm raft.Term,
	committed raft.LogIndex,
	mutation raft.LogMutation,
) (*raftLogReplacement, error) {
	if !l.live() {
		return nil, errRaftLogClosed
	}
	if l.pending != nil {
		return nil, errRaftLogBusy
	}
	if committed < l.boundary.LastIndex {
		return nil, errDriverInvariant
	}

	result, err := raft.ValidateLogMutation(
		l, l.Metadata(), committed, currentTerm, mutation,
	)
	if err != nil {
		return nil, err
	}
	if result.LastIndex <= l.boundary.LastIndex {
		return nil, errDriverInvariant
	}
	retainedCount := result.LastIndex - l.boundary.LastIndex
	if uint64(retainedCount) > uint64(len(l.slots)) {
		return nil, errRaftLogLimit
	}

	// Subtract the boundary before converting to int. Absolute indexes may
	// exceed the platform's int range even when the retained suffix is small.
	from := int(mutation.From - l.boundary.LastIndex - 1)
	retainedBytes := l.commandBytes
	for i := from; i < l.count; i++ {
		size := uint64(len(l.slots[i].entry.Command))
		if size > retainedBytes {
			return nil, errDriverInvariant
		}
		retainedBytes -= size
	}

	entry := mutation.Entries[0]
	size := uint64(len(entry.Command))
	if retainedBytes > l.maxCommandBytes ||
		size > l.maxCommandBytes-retainedBytes {
		return nil, errRaftLogLimit
	}

	var lease *resource.Reservation
	if size != 0 {
		lease, err = l.budget.Acquire(size)
		if err != nil {
			return nil, err
		}

		command := make([]byte, len(entry.Command))
		copy(command, entry.Command)
		entry.Command = command[:len(command):len(command)]
	} else {
		entry.Command = nil
	}

	replacement := &raftLogReplacement{
		owner: l,
		slot: raftLogSlot{
			entry: entry,
			lease: lease,
		},
		from:  from,
		bytes: retainedBytes + size,
	}
	l.pending = replacement
	return replacement, nil
}

// install transfers prepared ownership into the buffer.
//
// For an operational buffer, call only after the disk mutation succeeds,
// immediately before delivering its matching persistence completion.
//
// Recovery may also build a private buffer through installation. That buffer
// must remain unavailable to the core until recovery Finish succeeds.
//
// No allocation is required on the successful path.
func (l *raftLogBuffer) install(
	replacement *raftLogReplacement,
) error {
	if !l.live() {
		return errRaftLogClosed
	}
	if replacement == nil || l.pending != replacement ||
		replacement.owner != l {
		return errDriverInvariant
	}

	for i := replacement.from; i < l.count; i++ {
		lease := l.slots[i].lease
		l.slots[i] = raftLogSlot{}
		lease.Release()
	}

	l.slots[replacement.from] = replacement.slot
	l.count = replacement.from + 1
	l.commandBytes = replacement.bytes
	l.pending = nil

	// Ownership has transferred. A deferred abort is now harmless.
	replacement.slot = raftLogSlot{}
	replacement.owner = nil
	return nil
}

// abort releases a prepared replacement without changing confirmed state.
func (r *raftLogReplacement) abort() {
	if r == nil || r.owner == nil {
		return
	}

	owner := r.owner
	lease := r.slot.lease
	if owner.pending == r {
		owner.pending = nil
	}
	r.slot = raftLogSlot{}
	r.owner = nil
	lease.Release()
}

// Close releases pending and confirmed ownership exactly once.
// The budget itself remains owned by the coordinator.
func (l *raftLogBuffer) Close() {
	if l == nil || l.closed {
		return
	}
	if l.pending != nil {
		l.pending.abort()
	}

	for i := 0; i < l.count; i++ {
		lease := l.slots[i].lease
		l.slots[i] = raftLogSlot{}
		lease.Release()
	}

	lease := l.slotsLease
	l.slots = nil
	l.slotsLease = nil
	l.count = 0
	l.boundary = raft.LogMetadata{}
	l.commandBytes = 0
	l.budget = nil
	l.closed = true
	lease.Release()
}
