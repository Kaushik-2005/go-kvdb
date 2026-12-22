package server

import (
	"errors"

	"go-kvdb/internal/raft"
)

// raftEntryApplier consumes one committed command synchronously on the core
// owner. Entry descriptors are values; command bytes are read-only borrowed
// views valid until return. Implementations must copy/account for retained
// data, perform no network/filesystem I/O, and never wait for driver events.
// No-op entries bypass this interface. The driver never closes the applier.
type raftEntryApplier interface {
	ApplyCommitted(raft.Entry) error
}

// raftResultApplier captures outcomes into pre-reserved owner storage.
// It follows the same single-owner and borrowed-entry contract as the applier.
type raftResultApplier interface {
	raftEntryApplier
	ApplyCommittedResult(raft.Entry, []byte) (raftAppliedResult, error)
}

// applyOneRaftEntry executes at most one complete application transaction.
// It is owner-only. Completion bypasses the ordinary queue and must finish
// even if shutdown begins after this operation is admitted.
func (d *raftDriver) applyOneRaftEntry() (bool, error) {
	if d.options.Applier == nil {
		return false, nil
	}
	d.mu.Lock()
	running := d.phase == driverRunning && !d.stopClosed
	d.mu.Unlock()
	if !running {
		return false, nil
	}
	snapshot, err := d.node.Inspect()
	if err != nil {
		return false, d.failRaftInput(raftDriverInput{}, errors.Join(errDriverInvariant, err))
	}
	if snapshot.Lifecycle != raft.LifecycleReady || snapshot.ApplyingIndex != 0 ||
		snapshot.LastApplied > snapshot.CommitIndex || snapshot.CommitIndex > snapshot.Log.LastIndex {
		return false, d.failRaftInput(raftDriverInput{}, errDriverInvariant)
	}
	if snapshot.LastApplied == snapshot.CommitIndex {
		return false, nil
	}
	// Strictly below CommitIndex, so the successor cannot overflow.
	index := snapshot.LastApplied + 1
	effects, stepErr := d.node.Step(raft.Event{Kind: raft.EventApplyReady})
	if stepErr != nil {
		return false, d.failRaftInput(raftDriverInput{}, errors.Join(stepErr, d.publishCoreSnapshot()))
	}

	var entry raft.Entry
	var applyErr error
	if len(effects) != 1 {
		applyErr = errDriverInvariant
	} else {
		effect := effects[0]
		if effect.Kind != raft.EffectApply || effect.Application == nil {
			applyErr = errDriverInvariant
		} else {
			entry = *effect.Application
			effect.Kind, effect.Application = 0, nil
			if effect != (raft.Effect{}) || entry.Index != index || entry.Term == 0 ||
				entry.Term > snapshot.DurableHardState.Term {
				applyErr = errDriverInvariant
			} else {
				switch entry.Kind {
				case raft.EntryCommand:
					if len(entry.Command) == 0 || len(entry.Command) > raft.MaxEntryCommandSize {
						applyErr = errDriverInvariant
					}
				case raft.EntryNoop:
					if len(entry.Command) != 0 {
						applyErr = errDriverInvariant
					}
				default:
					applyErr = errDriverInvariant
				}
			}
		}
	}
	// Inspection remains independent of a blocked applier and exposes the
	// exact pending index. Lifecycle locks never cover the callback.
	applyErr = errors.Join(applyErr, d.publishCoreSnapshot())
	var pending *raftPendingResult
	var outcome raftAppliedResult
	if applyErr == nil && entry.Kind == raft.EntryCommand {
		entry.Command = entry.Command[:len(entry.Command):len(entry.Command)]
		if d.pendingResults != nil {
			pending, applyErr = d.pendingResults.matching(entry)
		}
		if applyErr == nil {
			if pending == nil {
				applyErr = d.options.Applier.ApplyCommitted(entry)
			} else {
				applier, ok := d.options.Applier.(raftResultApplier)
				if !ok || pending.operation == nil {
					applyErr = errDriverInvariant
				} else {
					outcome, applyErr = applier.ApplyCommittedResult(entry, pending.owned.result)
				}
			}
		}
	}
	completion := raft.Event{Kind: raft.EventApplicationSucceeded, ApplicationIndex: index}
	if applyErr != nil {
		completion.Kind = raft.EventApplicationFailed
		completion.ApplicationError = applyErr
	}
	effects, stepErr = d.node.Step(completion)
	publishErr := d.publishCoreSnapshot()
	if applyErr != nil || stepErr != nil || publishErr != nil || len(effects) != 0 {
		cause := errors.Join(applyErr, stepErr, publishErr)
		if len(effects) != 0 {
			cause = errors.Join(cause, errDriverInvariant)
		}
		return false, d.failRaftInput(raftDriverInput{}, cause)
	}
	// Snapshot publication may already have retired a canceled waiter.
	// Otherwise, delivery follows successful Raft application completion.
	if pending != nil && d.pendingResults.contains(pending) {
		if err := pending.operation.finish(outcome, nil); err != nil {
			return false, d.failRaftInput(raftDriverInput{}, err)
		}
	}
	return true, nil
}
