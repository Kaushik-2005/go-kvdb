package raft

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

	// Every non-stale leader contact resets the election timer.
	// Validate the external choice before lookup or state mutation.
	if nextTimeout == 0 {
		return nil, ErrInvalidEvent
	}

	term, found, err := lookupLogTerm(
		n.log, n.state.Log, request.PrevLog.LastIndex,
	)
	if err != nil {
		return n.fail(err)
	}
	matches := found && term == request.PrevLog.LastTerm

	n.becomeFollower()
	n.resetElectionTimer(nextTimeout)

	reply := n.appendEntriesReply(request, request.Term, matches)
	if request.Term == current.Term {
		// Preserve the durable vote when stepping down in the same term.
		return []Effect{reply}, nil
	}

	pending := pendingElection{count: 1}
	pending.effects[0] = reply
	return n.beginPersistence(
		HardState{Term: request.Term},
		pending,
	)
}

func (n *Node) receiveAppendEntriesResponse(
	response AppendEntriesResponse,
	nextTimeout uint64,
) ([]Effect, error) {
	if response.Term > n.state.WorkingHardState.Term {
		return n.persistHigherTerm(response.Term, nextTimeout)
	}

	// This step does not track replication progress, repair logs,
	// advance commitment or establish read authority.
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
	return Effect{
		Kind: EffectSendAppendEntriesResponse,
		AppendEntriesResponse: AppendEntriesResponse{
			From:           n.config.LocalID,
			To:             request.From,
			Term:           term,
			RequestTerm:    request.Term,
			RequestPrevLog: request.PrevLog,
			Success:        success,
		},
	}
}

// heartbeatEffects constructs independently owned empty AppendEntries effects.
// The caller must hold the core's single execution ownership.
func (n *Node) heartbeatEffects() ([]Effect, error) {
	if n.state.Lifecycle != LifecycleReady ||
		n.state.Role != RoleLeader ||
		n.state.WorkingHardState != n.state.DurableHardState ||
		n.state.DurableHardState.Term == 0 ||
		n.state.DurableHardState.VotedFor != n.config.LocalID ||
		n.state.GrantedVoteCount < 2 {
		return n.fail(ErrInvariantViolation)
	}

	// Detect an invalid provider before releasing requests that claim
	// this final log position.
	term, found, err := lookupLogTerm(
		n.log, n.state.Log, n.state.Log.LastIndex,
	)
	if err != nil {
		return n.fail(err)
	}
	if !found || term != n.state.Log.LastTerm {
		return n.fail(ErrInvariantViolation)
	}

	effects := make([]Effect, 0, MaxEffectsPerStep)
	for _, peer := range n.config.Members {
		if peer == n.config.LocalID {
			continue
		}
		effects = append(effects, Effect{
			Kind: EffectSendAppendEntries,
			AppendEntries: AppendEntries{
				From:    n.config.LocalID,
				To:      peer,
				Term:    n.state.DurableHardState.Term,
				PrevLog: n.state.Log,
			},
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
