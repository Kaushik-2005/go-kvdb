package server

import (
	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
)

var _ raft.SnapshotLogView = (*raftLogBuffer)(nil)

// newRaftLogBufferAt creates a private buffer at an independently validated
// snapshot boundary. It does not restore KV state or establish durability.
//
// Production activation remains disabled by the core's compacted-log guard.
// Capacity counts retained entries, not absolute indexes.
func newRaftLogBufferAt(
	budget *resource.Budget,
	maxEntries uint64,
	maxCommandBytes uint64,
	boundary raft.LogMetadata,
) (*raftLogBuffer, error) {
	if (boundary.LastIndex == 0) != (boundary.LastTerm == 0) {
		return nil, errInvalidDriverOptions
	}
	log, err := newRaftLogBuffer(budget, maxEntries, maxCommandBytes)
	if err != nil {
		return nil, err
	}
	log.boundary = boundary
	return log, nil
}

// compactPrefix releases entries through cut while preserving the suffix.
//
// This is a single-owner in-memory primitive, not compaction authority.
// Before operational use, the coordinator must durably publish the checkpoint
// selecting this exact snapshot and coordinate the core's boundary transition.
// No production caller may use it until those mechanisms are implemented.
//
// applied is trusted owner bookkeeping. No unapplied entry may be discarded.
// Pending replacements prevent compaction. Failures leave ownership unchanged.
// Successful compaction invalidates previously borrowed entry views.
func (l *raftLogBuffer) compactPrefix(
	cut raft.LogMetadata,
	applied raft.LogIndex,
) error {
	if !l.live() {
		return errRaftLogClosed
	}
	if l.pending != nil {
		return errRaftLogBusy
	}
	if l.count < 0 || l.count > len(l.slots) {
		return errDriverInvariant
	}
	last := l.Metadata()
	if last.LastIndex < l.boundary.LastIndex ||
		uint64(last.LastIndex-l.boundary.LastIndex) != uint64(l.count) {
		return errDriverInvariant
	}
	if (cut.LastIndex == 0) != (cut.LastTerm == 0) ||
		cut.LastIndex < l.boundary.LastIndex ||
		cut.LastIndex > applied ||
		applied > last.LastIndex {
		return errDriverInvariant
	}
	term, found := l.TermAt(cut.LastIndex)
	if !found || term != cut.LastTerm {
		return errDriverInvariant
	}
	if cut == l.boundary {
		return nil
	}

	distance := cut.LastIndex - l.boundary.LastIndex
	if uint64(distance) > uint64(l.count) {
		return errDriverInvariant
	}
	drop := int(distance)

	// Complete fallible accounting checks before releasing any ownership.
	remainingBytes := l.commandBytes
	for index := 0; index < drop; index++ {
		size := uint64(len(l.slots[index].entry.Command))
		if size > remainingBytes {
			return errDriverInvariant
		}
		remainingBytes -= size
	}

	for index := 0; index < drop; index++ {
		lease := l.slots[index].lease
		l.slots[index] = raftLogSlot{}
		lease.Release()
	}

	remaining := l.count - drop
	copy(l.slots[:remaining], l.slots[drop:l.count])
	// Moved leases now belong to the leading slots. Clear duplicate references
	// without releasing those leases again.
	clear(l.slots[remaining:l.count])

	l.count = remaining
	l.commandBytes = remainingBytes
	l.boundary = cut
	return nil
}

// resetToSnapshot discards a conflicting suffix only after a durable snapshot
// installation has replaced private KV state. The core authorizes this branch.
func (l *raftLogBuffer) resetToSnapshot(boundary raft.LogMetadata) error {
	if !l.live() {
		return errRaftLogClosed
	}
	if l.pending != nil {
		return errRaftLogBusy
	}
	if boundary.LastIndex == 0 || boundary.LastTerm == 0 {
		return errDriverInvariant
	}
	for i := 0; i < l.count; i++ {
		lease := l.slots[i].lease
		l.slots[i] = raftLogSlot{}
		lease.Release()
	}
	l.count = 0
	l.commandBytes = 0
	l.boundary = boundary
	return nil
}
