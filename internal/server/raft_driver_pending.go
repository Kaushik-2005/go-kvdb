package server

import (
	"bytes"
	"errors"

	"go-kvdb/internal/raft"
)

// raftPendingResult tracks one operation across persistence and application.
// A zero receipt means that the owner has not assigned its log position yet.
//
// Pointers identify individual operations, not reusable slot addresses.
// Neither callers nor outbound workers may access these fields.
type raftPendingResult struct {
	owned   *ownedRaftCommandResult
	receipt raftLocalAppend

	operation *raftResultOperation
	// True only after the synchronous persistence/effect chain has ended.
	waiting bool
}

// raftPendingResults is a bounded, single-owner registry.
// Its fixed metadata capacity does not account for command/results buffers;
// those buffers have their own resource reservations.
type raftPendingResults struct {
	slots []*raftPendingResult
}

// newRaftPendingResults allocates registry metadata only.
// The driver must separately bound operations before queue admission.
func newRaftPendingResults(limit uint64) (*raftPendingResults, error) {
	if limit == 0 || limit > uint64(^uint(0)>>1) {
		return nil, errInvalidDriverOptions
	}
	return &raftPendingResults{
		slots: make([]*raftPendingResult, int(limit)),
	}, nil
}

// insert transfers ownership only on success.
func (p *raftPendingResults) insert(
	owned *ownedRaftCommandResult,
) (*raftPendingResult, error) {
	if p == nil || owned == nil || owned.command == nil ||
		owned.result == nil || owned.commandLease == nil ||
		owned.resultLease == nil {
		return nil, errDriverInvariant
	}

	// One buffer owner cannot represent two independent pending operations.
	for _, pending := range p.slots {
		if pending != nil && pending.owned == owned {
			return nil, errDriverInvariant
		}
	}

	for i, pending := range p.slots {
		if pending == nil {
			registered := &raftPendingResult{owned: owned}
			p.slots[i] = registered
			return registered, nil
		}
	}
	return nil, errDriverBusy
}

// bind records the exact locally assigned position once.
// Registration must precede the persistence operation.
func (p *raftPendingResults) bind(
	pending *raftPendingResult,
	receipt raftLocalAppend,
) error {
	if !p.contains(pending) || receipt.Term == 0 ||
		receipt.Index == 0 ||
		pending.receipt != (raftLocalAppend{}) {
		return errDriverInvariant
	}

	for _, other := range p.slots {
		if other != nil && other != pending && other.receipt == receipt {
			return errDriverInvariant
		}
	}

	pending.receipt = receipt
	return nil
}

// matching finds the operation associated with an applied command.
//
// An unrelated entry is normal and returns nil, nil. Identical term/index
// metadata with different command bytes is an invariant violation.
// This method neither completes the operation nor transforms ownership.
func (p *raftPendingResults) matching(
	entry raft.Entry,
) (*raftPendingResult, error) {
	if p == nil || entry.Index == 0 || entry.Term == 0 ||
		entry.Kind != raft.EntryCommand {
		return nil, errDriverInvariant
	}

	for _, pending := range p.slots {
		if pending == nil || pending.receipt.Index != entry.Index ||
			pending.receipt.Term != entry.Term {
			continue
		}
		if pending.owned == nil ||
			!bytes.Equal(pending.owned.command, entry.Command) {
			return nil, errDriverInvariant
		}
		return pending, nil
	}
	return nil, nil
}

// remove transfers buffer ownership back to the owner for delivery or cleanup.
// It does not close the buffers.
func (p *raftPendingResults) remove(
	pending *raftPendingResult,
) (*ownedRaftCommandResult, error) {
	if p == nil || pending == nil {
		return nil, errDriverInvariant
	}

	for i, registered := range p.slots {
		if registered == pending {
			owned := pending.owned
			if owned == nil {
				return nil, errDriverInvariant
			}
			p.slots[i] = nil
			pending.owned = nil
			return owned, nil
		}
	}
	return nil, errDriverInvariant
}

func (p *raftPendingResults) contains(pending *raftPendingResult) bool {
	if p == nil || pending == nil {
		return false
	}
	for _, registered := range p.slots {
		if registered == pending {
			return true
		}
	}
	return false
}

// close completes operations before releasing their buffers. Each operation
// coordinates cleanup with its possibly canceled caller.
func (p *raftPendingResults) close() error {
	if p == nil {
		return nil
	}
	var result error
	for _, pending := range p.slots {
		if pending == nil {
			continue
		}
		if pending.operation != nil {
			result = errors.Join(result, pending.operation.finish(
				raftAppliedResult{}, errDriverUnavailable,
			))
			continue
		}
		owned, err := p.remove(pending)
		result = errors.Join(result, err)
		owned.Close()
	}
	return result
}

// beginRaftResultInput registers before the proposal transition can run.
func (d *raftDriver) beginRaftResultInput(input raftDriverInput) error {
	if input.inbound == nil || input.inbound.operation == nil {
		return nil
	}
	operation := input.inbound.operation
	pending, err := d.pendingResults.insert(operation.owned)
	if err != nil {
		return errors.Join(errDriverInvariant, err)
	}
	pending.operation = operation
	operation.registry = d.pendingResults
	operation.pending = pending
	return operation.markStarted()
}

// reconcileRaftResults retires abandoned waits and waits from an earlier
// leadership epoch. Active persistence/effect chains retain their buffers.
func (d *raftDriver) reconcileRaftResults(snapshot raft.Snapshot) error {
	if d.pendingResults == nil {
		return nil
	}
	var result error
	for _, pending := range d.pendingResults.slots {
		if pending == nil || pending.operation == nil || !pending.waiting {
			continue
		}
		cause := pending.operation.ctx.Err()
		if cause == nil && (snapshot.Role != raft.RoleLeader ||
			snapshot.WorkingHardState.Term != pending.receipt.Term) {
			cause = raft.ErrNotLeader
		}
		if cause != nil {
			result = errors.Join(result, pending.operation.finish(
				raftAppliedResult{}, cause,
			))
		}
	}
	return result
}
