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

// persistRaftInput executes one synchronous persistence operation outside all
// lifecycle locks. Its completion bypasses the ordinary queue.
//
// The captured batch and active route remain owned until completion, even
// after request cancellation or shutdown.
func (d *raftDriver) persistRaftInput(
	input raftDriverInput,
	batch raft.PersistenceBatch,
) error {
	d.pauseRaftTicks()

	if err := d.beginRaftPersistence(batch); err != nil {
		return d.failRaftInput(input, err)
	}

	confirmed, persistErr := d.store.Persist(batch.State)
	if persistErr == nil && confirmed != batch.State {
		persistErr = errors.Join(
			errDriverInvariant,
			errors.New("persistence returned a different hard state"),
		)
	}

	completion := raft.Event{
		Kind:          raft.EventPersistenceSucceeded,
		PersistenceID: batch.ID,
	}
	if persistErr != nil {
		completion.Kind = raft.EventPersistenceFailed
		completion.PersistenceError = persistErr
	}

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
