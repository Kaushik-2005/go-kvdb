package server

import (
	"context"
	"errors"
	"fmt"

	"go-kvdb/internal/raft"
)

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
		case effect := <-d.peerJobs[index]:
			event, err := d.callRaftPeer(index, effect)
			d.mu.Lock()
			d.peerErrors[index] = err
			d.mu.Unlock()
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

// The unbuffered handoff never waits or retains an outbound backlog.
func (d *raftDriver) tryDispatchRaftRequest(effect raft.Effect) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.phase != driverRunning || d.stopClosed || d.persistPending {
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
			request.Term != d.snapshot.DurableHardState.Term || request.PrevLog != d.snapshot.Log ||
			request.LeaderCommit != 0 {
			return false, errDriverInvariant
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
			select {
			case d.peerJobs[index] <- effect:
				return true, nil
			default:
				return false, nil
			}
		}
	}
	return false, errDriverInvariant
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
			return raft.Event{}, fmt.Errorf("%w: peer %d returned a mismatched vote response", errDriverInvariant, remote)
		}
		return raft.Event{Kind: raft.EventRequestVoteResponse, RequestVoteResponse: response}, nil
	case raft.EffectSendAppendEntries:
		request := effect.AppendEntries
		if request.From != d.options.Core.LocalID || request.To != remote {
			return raft.Event{}, errDriverInvariant
		}
		response, err := d.peers.Heartbeat(ctx, request)
		if failure := errors.Join(err, ctx.Err()); failure != nil {
			return raft.Event{}, failure
		}
		if response.From != request.To || response.To != request.From ||
			response.Term == 0 || response.RequestTerm != request.Term ||
			response.RequestPrevLog != request.PrevLog {
			return raft.Event{}, fmt.Errorf("%w: peer %d returned a mismatched heartbeat response", errDriverInvariant, remote)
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
	if d.phase != driverRunning || d.stopClosed || d.persistPending ||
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
