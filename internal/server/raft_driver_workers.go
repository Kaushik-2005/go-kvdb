package server

import (
	"context"
	"errors"
	"fmt"

	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
)

// A successful unbuffered handoff transfers owned to exactly one worker.
// Rejected handoffs remain the dispatcher's cleanup responsibility.
type raftDriverPeerJob struct {
	snapshot *snapshotChunkJob
	effect   raft.Effect
	owned    *ownedRaftAppendEntries
}

// Workers borrow their dependencies and never access the core.
func (d *raftDriver) startRaftPeerWorkers() {
	for index := range d.remotePeers {
		d.peerWork.Add(1)
		go func(index int) {
			defer d.peerWork.Done()
			d.runRaftPeerWorker(index)
		}(index)
	}
}

func (d *raftDriver) runRaftPeerWorker(index int) {
	for {
		select {
		case <-d.shutdownCtx.Done():
			return
		default:
		}
		select {
		case <-d.shutdownCtx.Done():
			return
		case job := <-d.peerJobs[index]:
			if job.snapshot != nil {
				d.executeSnapshotChunkJob(index, job.snapshot)
				continue
			}
			event, err := d.executeRaftPeerJob(index, job)
			if err != nil {
				if errors.Is(err, errDriverInvariant) {
					d.failRaftWorker(err)
					return
				}
				continue
			}
			d.offerRaftResponse(event)
		}
	}
}

func (d *raftDriver) executeRaftPeerJob(index int, job raftDriverPeerJob) (raft.Event, error) {
	defer job.owned.Close()
	return d.callRaftPeer(index, job.effect)
}

// The unbuffered handoff never waits or retains an outbound backlog.
func (d *raftDriver) tryDispatchRaftRequest(effect raft.Effect) (bool, error) {
	if effect.Kind == raft.EffectSnapshotRequired {
		remaining := effect
		remaining.Kind = 0
		remaining.SnapshotRequired = raft.SnapshotRequirement{}
		if remaining != (raft.Effect{}) {
			return false, errDriverInvariant
		}
		return d.tryDispatchSnapshot(effect.SnapshotRequired)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.phase != driverRunning || d.stopClosed ||
		d.persistPending || d.capturePending {
		return false, nil
	}
	if d.snapshot.Lifecycle != raft.LifecycleReady ||
		d.snapshot.WorkingHardState != d.snapshot.DurableHardState {
		return false, errDriverInvariant
	}
	remaining := effect
	remaining.Kind = 0
	var target raft.NodeID
	switch effect.Kind {
	case raft.EffectSendRequestVote:
		request := effect.RequestVote
		if request.From != d.snapshot.LocalID || request.Term == 0 ||
			request.Term != d.snapshot.DurableHardState.Term || request.LastLog != d.snapshot.Log {
			return false, errDriverInvariant
		}
		target = request.To
		remaining.RequestVote = raft.RequestVote{}
	case raft.EffectSendAppendEntries:
		request := effect.AppendEntries
		if request.From != d.snapshot.LocalID || request.Term == 0 ||
			request.Term != d.snapshot.DurableHardState.Term {
			return false, errDriverInvariant
		}
		if d.options.Budget == nil {
			// Preserve the existing election-only consuming contract.
			if request.PrevLog != d.snapshot.Log || request.LeaderCommit != 0 || request.Entry != nil {
				return false, errDriverInvariant
			}
		} else if err := validateRaftReplicationEffect(request, d.snapshot); err != nil {
			return false, err
		}
		target = request.To
		remaining.AppendEntries = raft.AppendEntries{}
	default:
		return false, errDriverInvariant
	}
	if remaining != (raft.Effect{}) {
		return false, errDriverInvariant
	}
	for index, peer := range d.remotePeers {
		if peer == target {
			job := raftDriverPeerJob{effect: effect}
			if effect.Kind == raft.EffectSendAppendEntries && effect.AppendEntries.Entry != nil {
				owned, err := copyRaftAppendEntries(effect.AppendEntries, d.options.Budget)
				if errors.Is(err, resource.ErrExhausted) {
					// Local capacity rejection is message loss, not core failure.
					return false, nil
				}
				if err != nil {
					return false, errors.Join(errDriverInvariant, err)
				}
				job.owned = owned
				job.effect.AppendEntries = owned.request
			}
			select {
			case d.peerJobs[index] <- job:
				return true, nil
			default:
				job.owned.Close()
				return false, nil
			}
		}
	}
	return false, errDriverInvariant
}

// Validate bounded metadata against the snapshot from the emitting core step.
// The core owns the exact prefix lookup and command/log-content validation.
func validateRaftReplicationEffect(request raft.AppendEntries, snapshot raft.Snapshot) error {
	previous := request.PrevLog
	if snapshot.Role != raft.RoleLeader || request.LeaderCommit != snapshot.CommitIndex ||
		previous.LastIndex < snapshot.LogBoundary.LastIndex ||
		(previous.LastIndex == 0) != (previous.LastTerm == 0) ||
		previous.LastIndex > snapshot.Log.LastIndex || previous.LastTerm > snapshot.Log.LastTerm ||
		previous.LastTerm > request.Term {
		return errDriverInvariant
	}
	if previous.LastIndex == snapshot.LogBoundary.LastIndex && previous.LastTerm != snapshot.LogBoundary.LastTerm {
		return errDriverInvariant
	}
	if previous.LastIndex == snapshot.Log.LastIndex && previous.LastTerm != snapshot.Log.LastTerm {
		return errDriverInvariant
	}
	if request.Entry == nil {
		return nil
	}
	entry := request.Entry
	if previous.LastIndex == raft.LogIndex(^uint64(0)) || entry.Index != previous.LastIndex+1 ||
		entry.Index > snapshot.Log.LastIndex || entry.Term == 0 || entry.Term > request.Term ||
		entry.Term < previous.LastTerm || entry.Term > snapshot.Log.LastTerm {
		return errDriverInvariant
	}
	if entry.Index == snapshot.Log.LastIndex && entry.Term != snapshot.Log.LastTerm {
		return errDriverInvariant
	}
	return nil
}

func (d *raftDriver) callRaftPeer(index int, effect raft.Effect) (raft.Event, error) {
	ctx, cancel := context.WithTimeout(d.shutdownCtx, d.options.RPCTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return raft.Event{}, err
	}
	remote := d.remotePeers[index]
	switch effect.Kind {
	case raft.EffectSendRequestVote:
		request := effect.RequestVote
		if request.From != d.options.Core.LocalID || request.To != remote {
			return raft.Event{}, errDriverInvariant
		}
		response, err := d.peers.RequestVote(ctx, request)
		if failure := errors.Join(err, ctx.Err()); failure != nil {
			return raft.Event{}, failure
		}
		if response.From != request.To || response.To != request.From ||
			response.Term == 0 || response.RequestTerm != request.Term {
			return raft.Event{}, fmt.Errorf(
				"%w: peer %d returned a mismatched vote response",
				errDriverInvariant, remote,
			)
		}
		return raft.Event{Kind: raft.EventRequestVoteResponse, RequestVoteResponse: response}, nil
	case raft.EffectSendAppendEntries:
		request := effect.AppendEntries
		if request.From != d.options.Core.LocalID || request.To != remote {
			return raft.Event{}, errDriverInvariant
		}
		// Capture association before invoking the peer dependency. The entry
		// descriptor belongs to this job, not to subsequent core transitions.
		lastIndex := request.PrevLog.LastIndex
		if request.Entry != nil {
			lastIndex = request.Entry.Index
		}
		response, err := d.peers.Heartbeat(ctx, request)
		if failure := errors.Join(err, ctx.Err()); failure != nil {
			return raft.Event{}, failure
		}
		if response.From != request.To || response.To != request.From ||
			response.Term == 0 || response.RequestTerm != request.Term ||
			response.RequestPrevLog != request.PrevLog ||
			response.RequestLastIndex != lastIndex {
			return raft.Event{}, fmt.Errorf("%w: peer %d returned a mismatched AppendEntries response", errDriverInvariant, remote)
		}
		return raft.Event{Kind: raft.EventAppendEntriesResponse, AppendEntriesResponse: response}, nil
	default:
		return raft.Event{}, errDriverInvariant
	}
}

func (d *raftDriver) offerRaftResponse(event raft.Event) bool {
	if event.Kind != raft.EventRequestVoteResponse && event.Kind != raft.EventAppendEntriesResponse {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.phase != driverRunning || d.stopClosed ||
		d.persistPending || d.capturePending ||
		d.snapshot.Lifecycle != raft.LifecycleReady {
		return false
	}
	select {
	case d.inputs <- raftDriverInput{event: event}:
		return true
	default:
		return false
	}
}

func (d *raftDriver) failRaftWorker(cause error) {
	d.mu.Lock()
	d.closeErr = errors.Join(d.closeErr, cause)
	if d.phase == driverRunning {
		d.phase = driverFailed
	}
	d.signalStopLocked()
	d.mu.Unlock()
	d.cancel()
}
