package raft

import "bytes"

func (n *Node) receiveAppendEntries(
	request AppendEntries,
	nextTimeout uint64,
) ([]Effect, error) {
	current := n.state.WorkingHardState

	if request.Term < current.Term {
		return []Effect{
			n.appendEntriesReply(request, current.Term, false),
		}, nil
	}

	switch n.state.Role {
	case RoleFollower, RoleCandidate:
	case RoleLeader:
		if request.Term == current.Term {
			return n.fail(ErrInvariantViolation)
		}
	default:
		return n.fail(ErrInvariantViolation)
	}

	if nextTimeout == 0 {
		return nil, ErrInvalidEvent
	}
	if n.state.CommitIndex > n.state.Log.LastIndex {
		return n.fail(ErrInvariantViolation)
	}

	term, found, err := n.lookupTerm(request.PrevLog.LastIndex)
	if err != nil {
		return n.fail(err)
	}
	// The virtual zero sentinel does not establish consistency with a
	// follower whose committed prefix has already been compacted.
	matches := request.PrevLog.LastIndex >= n.boundary.LastIndex &&
		found && term == request.PrevLog.LastTerm

	var mutation *LogMutation
	commitAfter := n.state.CommitIndex

	if matches {
		mutation, err = n.followerLogMutation(request)
		if err != nil {
			return n.fail(err)
		}

		// Only this request's matching prefix is confirmed. An unrelated
		// extra local suffix must not become committed.
		confirmedThrough := request.PrevLog.LastIndex
		if request.Entry != nil {
			confirmedThrough = request.Entry.Index
		}

		candidate := request.LeaderCommit
		if candidate > confirmedThrough {
			candidate = confirmedThrough
		}
		if candidate > commitAfter {
			commitAfter = candidate
		}
	}

	// Non-stale leader contact resets the timer even when its
	// previous-log consistency check fails.
	n.becomeFollower()
	n.resetElectionTimer(nextTimeout)

	next := current
	if request.Term > current.Term {
		next = HardState{Term: request.Term}
	}

	reply := n.appendEntriesReply(request, request.Term, matches)

	if mutation == nil && next == current {
		// All confirmed entries are already durable. Matching requests
		// preserve any extra suffix rather than truncating it.
		n.state.CommitIndex = commitAfter
		return []Effect{reply}, nil
	}

	pending := pendingElection{
		count:       1,
		commitAfter: commitAfter,
	}
	pending.effects[0] = reply

	if mutation != nil {
		return n.beginLogPersistence(next, pending, *mutation)
	}
	return n.beginPersistence(next, pending)
}

// followerLogMutation requires a matching PrevLog and a validated request.
// It retains no payloads. Returned command bytes borrow request ownership.
func (n *Node) followerLogMutation(
	request AppendEntries,
) (*LogMutation, error) {
	if request.Entry == nil {
		return nil, nil
	}

	incoming := *request.Entry
	localTerm, found, err := n.lookupTerm(incoming.Index)
	if err != nil {
		return nil, err
	}

	if found && localTerm == incoming.Term {
		// Equal index and term must identify the same entry. A mismatch
		// indicates corruption or a broken provider/protocol invariant.
		view, ok := n.log.(ReplicationLogView)
		if !ok {
			return nil, ErrInvariantViolation
		}
		local, exists := view.EntryAt(incoming.Index)
		if !exists ||
			local.Index != incoming.Index ||
			local.Term != localTerm ||
			local.Kind != incoming.Kind ||
			!bytes.Equal(local.Command, incoming.Command) {
			return nil, ErrInvariantViolation
		}
		return nil, nil
	}

	if incoming.Index <= n.state.CommitIndex {
		return nil, ErrInvariantViolation
	}

	// A different-term entry conflicts. A missing entry extends the log.
	// ValidateLogMutation will check the retained prefix and bounds.
	incoming.Command = incoming.Command[:len(incoming.Command):len(incoming.Command)]

	entries := [1]Entry{incoming}
	return &LogMutation{
		From:    incoming.Index,
		Entries: entries[:],
	}, nil
}

func (n *Node) receiveAppendEntriesResponse(
	response AppendEntriesResponse,
	nextTimeout uint64,
) ([]Effect, error) {
	current := n.state.WorkingHardState.Term

	// Higher-term information takes precedence over request association
	// and whether this node is still leader.
	if response.Term > current {
		return n.persistHigherTerm(response.Term, nextTimeout)
	}

	if n.state.Role != RoleLeader ||
		response.Term != current ||
		response.RequestTerm != current {
		return nil, nil
	}

	if err := n.updateReplicationProgress(response); err != nil {
		return n.fail(err)
	}
	if err := n.advanceLeaderCommit(); err != nil {
		return n.fail(err)
	}
	return nil, nil
}

// persistHigherTerm handles higher-term response information.
//
// Unlike leader contact, a response does not reset an already active
// election timer. A former leader must rearm its disabled timer.
func (n *Node) persistHigherTerm(
	term Term,
	nextTimeout uint64,
) ([]Effect, error) {
	if term <= n.state.WorkingHardState.Term {
		return n.fail(ErrInvariantViolation)
	}

	rearm := n.state.Role == RoleLeader
	if rearm && nextTimeout == 0 {
		return nil, ErrInvalidEvent
	}

	n.becomeFollower()
	if rearm {
		n.resetElectionTimer(nextTimeout)
	}
	return n.beginPersistence(
		HardState{Term: term},
		pendingElection{},
	)
}

func (n *Node) appendEntriesReply(
	request AppendEntries,
	term Term,
	success bool,
) Effect {
	last := request.PrevLog.LastIndex
	if request.Entry != nil {
		last = request.Entry.Index
	}

	return Effect{
		Kind: EffectSendAppendEntriesResponse,
		AppendEntriesResponse: AppendEntriesResponse{
			From:             n.config.LocalID,
			To:               request.From,
			Term:             term,
			RequestTerm:      request.Term,
			RequestPrevLog:   request.PrevLog,
			RequestLastIndex: last,
			Success:          success,
		},
	}
}

// heartbeatEffects constructs per-peer replication or heartbeat requests.
// Command payloads are borrowed until the driver prepares outbound ownership.
func (n *Node) heartbeatEffects() ([]Effect, error) {
	if n.state.Lifecycle != LifecycleReady ||
		n.state.Role != RoleLeader ||
		n.state.WorkingHardState != n.state.DurableHardState ||
		n.state.DurableHardState.Term == 0 ||
		n.state.DurableHardState.VotedFor != n.config.LocalID ||
		n.state.GrantedVoteCount < 2 ||
		n.state.CommitIndex > n.state.Log.LastIndex {
		return n.fail(ErrInvariantViolation)
	}

	term, found, err := n.lookupTerm(n.state.Log.LastIndex)
	if err != nil {
		return n.fail(err)
	}
	if !found || term != n.state.Log.LastTerm {
		return n.fail(ErrInvariantViolation)
	}

	effects := make([]Effect, 0, MaxEffectsPerStep)
	for i, peer := range n.config.Members {
		if peer == n.config.LocalID {
			continue
		}

		progress := n.state.Progress[i]
		if progress.Node != peer {
			return n.fail(ErrInvariantViolation)
		}

		request, err := n.replicationRequest(progress)
		if err == errSnapshotRequired {
			effects = append(effects, Effect{
				Kind: EffectSnapshotRequired,
				SnapshotRequired: SnapshotRequirement{
					From: n.config.LocalID, To: peer,
					Term: n.state.DurableHardState.Term, Boundary: n.boundary,
				},
			})
			continue
		}
		if err != nil {
			return n.fail(err)
		}
		effects = append(effects, Effect{
			Kind:          EffectSendAppendEntries,
			AppendEntries: request,
		})
	}
	return effects, nil
}

// heartbeatTick advances one accepted leader tick.
// Exact interval boundaries emit requests and reset the elapsed counter.
func (n *Node) heartbeatTick() ([]Effect, error) {
	if n.state.Lifecycle != LifecycleReady ||
		n.state.Role != RoleLeader ||
		n.state.WorkingHardState != n.state.DurableHardState {
		return n.fail(ErrInvariantViolation)
	}

	interval := n.config.HeartbeatIntervalTicks
	elapsed := n.state.HeartbeatElapsedTicks
	if interval == 0 || elapsed >= interval {
		return n.fail(ErrInvariantViolation)
	}

	// Avoid elapsed + 1 overflowing at the uint64 boundary.
	if elapsed < interval-1 {
		n.state.HeartbeatElapsedTicks++
		return nil, nil
	}

	n.state.HeartbeatElapsedTicks = 0
	return n.heartbeatEffects()
}
