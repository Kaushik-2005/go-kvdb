package server

import (
	"context"
	"errors"

	"go-kvdb/internal/raft"
)

// raftHardStateStore is the persistence boundary consumed by the driver.
//
// The adapter returns the actual confirmed state. Persist must not report
// success until the underlying durability procedure completes.
//
// The driver borrows this dependency and never closes it. Calls are serialized
// by construction and, later, by the driver's single owner.
type raftHardStateStore interface {
	Current() (raft.HardState, error)

	Persist(
		state raft.HardState,
	) (raft.HardState, error)
}

// raftPeerClient is the logical RPC boundary consumed by the driver.
//
// Implementations must honor cancellation and must not automatically replay
// calls. Different peers may be called concurrently.
//
// Successful responses contain immutable original-request association.
// Operational failures return errors, never fabricated negative responses.
//
// The driver borrows this dependency and never closes it.
type raftPeerClient interface {
	RequestVote(
		ctx context.Context,
		request raft.RequestVote,
	) (raft.RequestVoteResponse, error)

	Heartbeat(
		ctx context.Context,
		request raft.AppendEntries,
	) (raft.AppendEntriesResponse, error)
}

// beginRaftPersistence publishes the pending snapshot and closes admission
// under the same lock used by producers. Queued inputs are then rejected.
//
// The active input is retained by the owner and is not in this queue.
func (d *raftDriver) beginRaftPersistence(
	batch raft.PersistenceBatch,
) error {
	snapshot, err := d.node.Inspect()
	if err != nil {
		return errors.Join(errDriverInvariant, err)
	}
	if snapshot.Lifecycle != raft.LifecyclePersistencePending ||
		snapshot.PendingID != batch.ID ||
		snapshot.WorkingHardState != batch.State ||
		batch.ID.Node != d.options.Core.LocalID ||
		batch.ID.Incarnation != d.options.Core.Incarnation ||
		batch.ID.Sequence == 0 {
		return errDriverInvariant
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	d.snapshot = snapshot
	d.persistPending = true
	cause := errDriverBusy
	if d.phase != driverRunning || d.stopClosed {
		cause = errDriverUnavailable
	}
	return d.rejectQueuedRaftInputsLocked(cause)
}

// persistRaftInput executes synchronous persistence outside lifecycle locks.
// Its completion bypasses the ordinary queue.
//
// Capture expected results before invoking storage. Between successful log
// installation and the matching core completion, process no ordinary events.
func (d *raftDriver) persistRaftInput(
	input raftDriverInput,
	batch raft.PersistenceBatch,
) error {
	d.pauseRaftTicks()

	if err := d.beginRaftPersistence(batch); err != nil {
		return d.failRaftInput(input, err)
	}

	d.mu.Lock()
	pending := d.snapshot
	d.mu.Unlock()

	id := batch.ID
	state := batch.State
	expectedLog, persistErr := expectedRaftBatchLog(pending, batch)
	if persistErr == nil {
		input.localAppend, persistErr = captureRaftLocalAppend(input, batch, pending)
	}
	if persistErr == nil && input.inbound != nil && input.inbound.operation != nil {
		operation := input.inbound.operation
		persistErr = operation.registry.bind(operation.pending, input.localAppend)
	}

	var confirmed raft.HardState
	if persistErr == nil {
		if store, ok := d.store.(raftBatchStore); ok {
			var confirmedLog raft.LogMetadata
			confirmed, confirmedLog, persistErr = store.PersistBatch(
				state, batch.Log, pending.CommitIndex,
			)
			if persistErr == nil && confirmedLog != expectedLog {
				persistErr = errors.Join(
					errDriverInvariant,
					errors.New("persistence returned different log metadata"),
				)
			}
		} else if batch.Log != nil {
			persistErr = errors.Join(
				errDriverInvariant,
				errors.New("log persistence requires a batch-capable store"),
			)
		} else {
			confirmed, persistErr = d.store.Persist(state)
		}

		if persistErr == nil && confirmed != state {
			persistErr = errors.Join(
				errDriverInvariant,
				errors.New("persistence returned a different hard state"),
			)
		}
	}

	completion := raft.Event{
		Kind:          raft.EventPersistenceSucceeded,
		PersistenceID: id,
	}
	if persistErr != nil {
		completion.Kind = raft.EventPersistenceFailed
		completion.PersistenceError = persistErr
	}

	// Storage may have installed the confirmed log. Deliver the exact captured
	// completion directly, including when shutdown began during persistence.
	effects, stepErr := d.node.Step(completion)
	publishErr := d.publishCoreSnapshot()
	if persistErr != nil || stepErr != nil || publishErr != nil {
		cause := errors.Join(persistErr, stepErr, publishErr)
		if persistErr != nil && len(effects) != 0 {
			cause = errors.Join(cause, errDriverInvariant)
		}
		return d.failRaftInput(input, cause)
	}

	return d.executeRaftEffects(input, effects, false)
}

// expectedRaftBatchLog derives the expected result before storage can change
// the log. Prefix-term validation remains with the core and storage adapter.
func expectedRaftBatchLog(
	pending raft.Snapshot,
	batch raft.PersistenceBatch,
) (raft.LogMetadata, error) {
	if pending.CommitIndex > pending.Log.LastIndex {
		return raft.LogMetadata{}, errDriverInvariant
	}
	if batch.Log == nil {
		return pending.Log, nil
	}

	mutation := batch.Log
	if mutation.From == 0 || len(mutation.Entries) != 1 {
		return raft.LogMetadata{}, errDriverInvariant
	}
	entry := mutation.Entries[0]
	if entry.Index != mutation.From ||
		entry.Index <= pending.CommitIndex ||
		entry.Index-1 > pending.Log.LastIndex ||
		entry.Term == 0 || entry.Term > batch.State.Term {
		return raft.LogMetadata{}, errDriverInvariant
	}
	switch entry.Kind {
	case raft.EntryCommand:
		if len(entry.Command) == 0 ||
			len(entry.Command) > raft.MaxEntryCommandSize {
			return raft.LogMetadata{}, errDriverInvariant
		}
	case raft.EntryNoop:
		if len(entry.Command) != 0 {
			return raft.LogMetadata{}, errDriverInvariant
		}
	default:
		return raft.LogMetadata{}, errDriverInvariant
	}

	return raft.LogMetadata{
		LastIndex: entry.Index,
		LastTerm:  entry.Term,
	}, nil
}
