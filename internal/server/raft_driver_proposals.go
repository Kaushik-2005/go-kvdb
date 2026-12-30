package server

import (
	"bytes"
	"context"

	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
)

// raftLocalAppend confirms local durability only. It is not a client write
// acknowledgement: the entry may still be uncommitted and later replaced.
type raftLocalAppend struct {
	Term  raft.Term
	Index raft.LogIndex
}

type ownedRaftProposal struct {
	noCopy      serverNoCopy
	proposal    raft.CommandProposal
	reservation *resource.Reservation
}

func copyRaftProposal(command []byte, budget *resource.Budget) (*ownedRaftProposal, error) {
	if len(command) == 0 || len(command) > raft.MaxEntryCommandSize {
		return nil, raft.ErrInvalidEvent
	}
	lease, err := budget.Acquire(uint64(len(command)))
	if err != nil {
		return nil, err
	}
	owned := make([]byte, len(command))
	copy(owned, command)
	return &ownedRaftProposal{
		proposal: raft.CommandProposal{Command: owned[:len(owned):len(owned)]}, reservation: lease,
	}, nil
}

func (p *ownedRaftProposal) Close() {
	if p == nil {
		return
	}
	p.proposal.Command = nil
	p.reservation.Release()
	p.reservation = nil
}

func (input raftDriverInput) releaseOwnership() {
	input.owned.Close()
	input.proposalOwned.Close()
	input.snapshotData.Close()
}

// AppendLocal admits a copied opaque command through the bounded owner queue.
// Success establishes local durability, not quorum commitment or application.
// Cancellation after processing starts may leave a durable entry despite an
// error return. There is no automatic retry. The caller keeps command stable
// until return; the driver never retains the caller's buffer.
func (d *raftDriver) AppendLocal(ctx context.Context, command []byte) (raftLocalAppend, error) {
	input, err := d.admitRaftInbound(ctx, raft.Event{
		Kind: raft.EventProposeCommand, Proposal: &raft.CommandProposal{Command: command},
	})
	if err != nil {
		return raftLocalAppend{}, err
	}
	reply := d.waitRaftInbound(input)
	if reply.err != nil {
		return raftLocalAppend{}, reply.err
	}
	if reply.localAppend.Term == 0 || reply.localAppend.Index == 0 {
		return raftLocalAppend{}, errDriverInvariant
	}
	return reply.localAppend, nil
}

// Capture before storage or any completion can change the core/log view.
func captureRaftLocalAppend(input raftDriverInput, batch raft.PersistenceBatch, pending raft.Snapshot) (raftLocalAppend, error) {
	if input.event.Kind != raft.EventProposeCommand {
		return raftLocalAppend{}, nil
	}
	if input.inbound == nil || input.proposalOwned == nil || input.event.Proposal == nil ||
		batch.Log == nil || len(batch.Log.Entries) != 1 || pending.Log.LastIndex == raft.LogIndex(^uint64(0)) {
		return raftLocalAppend{}, errDriverInvariant
	}
	entry := batch.Log.Entries[0]
	if batch.Log.From != pending.Log.LastIndex+1 || entry.Index != batch.Log.From ||
		entry.Term != batch.State.Term || entry.Kind != raft.EntryCommand ||
		!bytes.Equal(entry.Command, input.proposalOwned.proposal.Command) {
		return raftLocalAppend{}, errDriverInvariant
	}
	return raftLocalAppend{Term: entry.Term, Index: entry.Index}, nil
}

func (d *raftDriver) deliverRaftLocalAppend(input raftDriverInput, effects []raft.Effect) error {
	if input.localAppend.Term == 0 || input.localAppend.Index == 0 || len(effects) != 2 {
		return d.failRaftInput(input, errDriverInvariant)
	}
	first, second := replicationEffectPeer(effects[0]), replicationEffectPeer(effects[1])
	if first == 0 || second == 0 || first == second {
		return d.failRaftInput(input, errDriverInvariant)
	}
	for _, effect := range effects {
		if _, err := d.tryDispatchRaftRequest(effect); err != nil {
			return d.failRaftInput(input, err)
		}
	}
	d.mu.Lock()
	running := d.phase == driverRunning && !d.stopClosed
	d.mu.Unlock()
	if operation := input.inbound.operation; operation != nil {
		if !running {
			return operation.finish(raftAppliedResult{}, errDriverUnavailable)
		}
		if err := input.inbound.ctx.Err(); err != nil {
			return operation.finish(raftAppliedResult{}, err)
		}
		// Only now can reconciliation retire this operation. The active
		// persistence/effect chain needed its buffers until this point.
		operation.pending.waiting = true
		return nil
	}
	reply := raftDriverReply{localAppend: input.localAppend}
	if !running {
		reply = raftDriverReply{err: errDriverUnavailable}
	} else if err := input.inbound.ctx.Err(); err != nil {
		reply = raftDriverReply{err: err}
	}
	return completeRaftInbound(input.inbound, reply)
}

func replicationEffectPeer(effect raft.Effect) raft.NodeID {
	switch effect.Kind {
	case raft.EffectSendAppendEntries:
		return effect.AppendEntries.To
	case raft.EffectSnapshotRequired:
		return effect.SnapshotRequired.To
	default:
		return 0
	}
}
