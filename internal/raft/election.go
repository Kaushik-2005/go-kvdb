package raft

import "fmt"

// pendingElection retains copied effects behind a persistence barrier.
type pendingElection struct {
	selfVote bool
	effects  [MaxEffectsPerStep]Effect
	count    int
}

// Step processes one logical event.
//
// The caller must serialize calls. Ordinary events are rejected while
// persistence is pending; skipped ticks are not accumulated.
//
// Returned effects belong to the caller. Persistence effects are returned
// alone. Dependent messages require a matching success completion.
//
// The core handles elections and empty AppendEntries, including initial
// and periodic heartbeat requests. Log replication is not implemented.
func (n *Node) Step(event Event) ([]Effect, error) {
	if n == nil || !n.initialized {
		return nil, ErrInvalidNode
	}
	if n.state.Lifecycle == LifecycleFailed {
		return nil, ErrNodeFailed
	}

	completion := event.Kind == EventPersistenceSucceeded ||
		event.Kind == EventPersistenceFailed

	switch n.state.Lifecycle {
	case LifecycleReady:
		if completion {
			return n.fail(ErrInvariantViolation)
		}

	case LifecyclePersistencePending:
		if !completion {
			return nil, ErrPersistencePending
		}
		if !validPersistenceID(n.state.PendingID) ||
			event.PersistenceID != n.state.PendingID {
			return n.fail(ErrInvariantViolation)
		}

	default:
		return n.fail(ErrInvariantViolation)
	}

	if err := validateEventShape(event); err != nil {
		return nil, err
	}

	var (
		effects []Effect
		err     error
	)

	switch event.Kind {
	case EventTick:
		effects, err = n.tick(event.NextElectionTimeoutTicks)

	case EventRequestVote:
		if err := validateVoteRequest(event.RequestVote, n.config); err != nil {
			return nil, err
		}
		effects, err = n.requestVote(
			event.RequestVote,
			event.NextElectionTimeoutTicks,
		)

	case EventRequestVoteResponse:
		if err := validateVoteResponse(
			event.RequestVoteResponse, n.config,
		); err != nil {
			return nil, err
		}
		effects, err = n.voteResponse(
			event.RequestVoteResponse,
			event.NextElectionTimeoutTicks,
		)

	case EventAppendEntries:
		if err := validateAppendEntries(event.AppendEntries, n.config); err != nil {
			return nil, err
		}
		effects, err = n.receiveAppendEntries(
			event.AppendEntries,
			event.NextElectionTimeoutTicks,
		)

	case EventAppendEntriesResponse:
		if err := validateAppendEntriesResponse(
			event.AppendEntriesResponse, n.config,
		); err != nil {
			return nil, err
		}
		effects, err = n.receiveAppendEntriesResponse(
			event.AppendEntriesResponse,
			event.NextElectionTimeoutTicks,
		)

	case EventPersistenceSucceeded, EventPersistenceFailed:
		effects, err = n.finishPersistence(event)

	default:
		return nil, ErrInvalidEvent
	}

	if err != nil {
		return nil, err
	}
	if err := validateEffects(effects); err != nil {
		return n.fail(err)
	}
	return effects, nil
}

func (n *Node) tick(nextTimeout uint64) ([]Effect, error) {
	if n.state.Role == RoleLeader {
		return n.heartbeatTick()
	}
	if n.state.Role != RoleFollower && n.state.Role != RoleCandidate {
		return n.fail(ErrInvariantViolation)
	}

	timeout := n.state.ElectionTimeoutTicks
	elapsed := n.state.ElectionElapsedTicks
	if timeout == 0 || elapsed >= timeout {
		return n.fail(ErrInvariantViolation)
	}

	// Subtraction avoids overflowing elapsed + 1.
	if elapsed < timeout-1 {
		n.state.ElectionElapsedTicks++
		return nil, nil
	}
	if nextTimeout == 0 {
		return nil, ErrInvalidEvent
	}
	if n.state.WorkingHardState.Term == Term(^uint64(0)) {
		return n.fail(ErrTermExhausted)
	}

	next := HardState{
		Term:     n.state.WorkingHardState.Term + 1,
		VotedFor: n.config.LocalID,
	}

	n.state.Role = RoleCandidate
	n.clearVotes()
	n.resetElectionTimer(nextTimeout)

	pending := pendingElection{selfVote: true}
	for _, peer := range n.config.Members {
		if peer == n.config.LocalID {
			continue
		}
		pending.effects[pending.count] = Effect{
			Kind: EffectSendRequestVote,
			RequestVote: RequestVote{
				From:    n.config.LocalID,
				To:      peer,
				Term:    next.Term,
				LastLog: n.state.Log,
			},
		}
		pending.count++
	}

	return n.beginPersistence(next, pending)
}

func (n *Node) requestVote(
	request RequestVote,
	nextTimeout uint64,
) ([]Effect, error) {
	current := n.state.WorkingHardState

	if request.Term < current.Term {
		return []Effect{n.voteReply(request, current.Term, false)}, nil
	}

	next := current
	higher := request.Term > current.Term
	if higher {
		next = HardState{Term: request.Term}
	}

	grant := (next.VotedFor == 0 || next.VotedFor == request.From) &&
		logUpToDate(request.LastLog, n.state.Log)

	rearm := higher && n.state.Role == RoleLeader
	if (grant || rearm) && nextTimeout == 0 {
		return nil, ErrInvalidEvent
	}

	if higher {
		n.becomeFollower()
		if rearm {
			n.resetElectionTimer(nextTimeout)
		}
	}
	if grant {
		next.VotedFor = request.From
		n.resetElectionTimer(nextTimeout)
	}

	reply := n.voteReply(request, next.Term, grant)
	if next == current {
		// This included a repeated grant whose vote is already durable.
		return []Effect{reply}, nil
	}

	pending := pendingElection{count: 1}
	pending.effects[0] = reply
	return n.beginPersistence(next, pending)
}

func (n *Node) voteResponse(
	response RequestVoteResponse,
	nextTimeout uint64,
) ([]Effect, error) {
	current := n.state.WorkingHardState.Term

	// Higher-term information takes precedence over request correlation.
	if response.Term > current {
		return n.persistHigherTerm(response.Term, nextTimeout)
	}

	if response.Term < current ||
		response.RequestTerm != current ||
		n.state.Role != RoleCandidate ||
		!response.VoteGranted {
		return nil, nil
	}

	if n.state.DurableHardState != n.state.WorkingHardState ||
		n.state.WorkingHardState.VotedFor != n.config.LocalID {
		return n.fail(ErrInvariantViolation)
	}

	n.recordVote(response.From)
	if n.state.GrantedVoteCount >= 2 {
		n.state.Role = RoleLeader
		n.state.ElectionElapsedTicks = 0
		n.state.ElectionTimeoutTicks = 0
		n.state.HeartbeatElapsedTicks = 0
		return n.heartbeatEffects()
	}
	return nil, nil
}

func (n *Node) beginPersistence(
	next HardState,
	pending pendingElection,
) ([]Effect, error) {
	if n.state.Lifecycle != LifecycleReady ||
		n.state.PendingID != (PersistenceID{}) ||
		pending.count < 0 ||
		pending.count > MaxEffectsPerStep {
		return n.fail(ErrInvariantViolation)
	}
	if n.sequence == ^uint64(0) {
		return n.fail(ErrPersistenceIDExhausted)
	}

	n.sequence++
	id := PersistenceID{
		Node:        n.config.LocalID,
		Incarnation: n.config.Incarnation,
		Sequence:    n.sequence,
	}

	n.state.WorkingHardState = next
	n.state.PendingID = id
	n.state.Lifecycle = LifecyclePersistencePending
	n.pending = pending

	return []Effect{{
		Kind: EffectPersist,
		Persistence: PersistenceBatch{
			ID:    id,
			State: next,
		},
	}}, nil
}

func (n *Node) finishPersistence(event Event) ([]Effect, error) {
	if event.Kind == EventPersistenceFailed {
		return n.fail(fmt.Errorf(
			"%w: %w", ErrPersistenceFailed, event.PersistenceError,
		))
	}

	pending := n.pending
	if pending.count < 0 || pending.count > MaxEffectsPerStep {
		return n.fail(ErrInvariantViolation)
	}
	if pending.selfVote && (n.state.Role != RoleCandidate ||
		n.state.WorkingHardState.VotedFor != n.config.LocalID ||
		n.state.GrantedVoteCount != 0) {
		return n.fail(ErrInvariantViolation)
	}

	n.state.DurableHardState = n.state.WorkingHardState
	n.state.PendingID = PersistenceID{}
	n.state.Lifecycle = LifecycleReady
	n.pending = pendingElection{}

	if pending.selfVote {
		n.recordVote(n.config.LocalID)
	}

	if pending.count == 0 {
		return nil, nil
	}

	// Do not return a slice into n.pending or another retained array.
	effects := make([]Effect, pending.count)
	copy(effects, pending.effects[:pending.count])
	return effects, nil
}

func (n *Node) voteReply(
	request RequestVote,
	term Term,
	granted bool,
) Effect {
	return Effect{
		Kind: EffectSendRequestVoteResponse,
		RequestVoteResponse: RequestVoteResponse{
			From:        n.config.LocalID,
			To:          request.From,
			Term:        term,
			RequestTerm: request.Term,
			VoteGranted: granted,
		},
	}
}

func (n *Node) clearVotes() {
	n.votes = [3]bool{}
	n.state.GrantedVoteCount = 0
}

func (n *Node) recordVote(peer NodeID) {
	for i, member := range n.config.Members {
		if member == peer && !n.votes[i] {
			n.votes[i] = true
			n.state.GrantedVoteCount++
			return
		}
	}
}

func (n *Node) becomeFollower() {
	n.state.Role = RoleFollower
	n.state.HeartbeatElapsedTicks = 0
	n.clearVotes()
}

func (n *Node) resetElectionTimer(timeout uint64) {
	n.state.ElectionElapsedTicks = 0
	n.state.ElectionTimeoutTicks = timeout
}

func (n *Node) fail(cause error) ([]Effect, error) {
	n.state.Lifecycle = LifecycleFailed
	n.state.PendingID = PersistenceID{}
	n.state.ElectionElapsedTicks = 0
	n.state.ElectionTimeoutTicks = 0
	n.state.HeartbeatElapsedTicks = 0
	n.pending = pendingElection{}
	n.clearVotes()
	return nil, cause
}
