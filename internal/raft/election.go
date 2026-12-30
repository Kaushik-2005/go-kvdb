package raft

import "fmt"

// pendingElection retains copied effects behind a persistence barrier.
type pendingElection struct {
	selfVote bool

	effects [MaxEffectsPerStep]Effect
	count   int

	expectedLog LogMetadata
	commitAfter LogIndex

	// replicateAfter releases fresh replication requests after persistence.
	replicateAfter bool
}

// Step processes one logical event.
//
// The caller must serialize calls. Ordinary events are rejected while
// persistence or application is pending; skipped ticks are not accumulated.
//
// Returned effect descriptors belong to the caller. Command bytes in
// persistence mutations borrow input ownership. Command bytes in outbound
// AppendEntries borrow confirmed-log ownership. The driver must prepare
// owned copies before retaining these effects asynchronously or releasing
// their source ownership. Application effects borrow confirmed-log command
// bytes for synchronous consumption before completion. The core retains no
// input command bytes.
//
// Persistence effects are returned alone. Dependent messages require a
// matching success completion.
func (n *Node) Step(event Event) ([]Effect, error) {
	if n == nil || !n.initialized {
		return nil, ErrInvalidNode
	}
	if n.state.Lifecycle == LifecycleFailed {
		return nil, ErrNodeFailed
	}

	completion := event.Kind == EventPersistenceSucceeded ||
		event.Kind == EventPersistenceFailed
	snapshotCompletion := event.Kind == EventSnapshotStageSucceeded || event.Kind == EventSnapshotStageFailed
	if n.snapshotStage != nil && !snapshotCompletion {
		if completion {
			return n.fail(ErrInvariantViolation)
		}
		return nil, ErrPersistencePending
	}
	if n.snapshotStage == nil && snapshotCompletion {
		return n.fail(ErrInvariantViolation)
	}
	if snapshotCompletion && (event.SnapshotCompletion.TransferID != n.snapshotStage.Request.TransferID || event.SnapshotCompletion.Boundary != n.snapshotStage.Boundary) {
		return n.fail(ErrInvariantViolation)
	}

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

	applicationCompletion := event.Kind == EventApplicationSucceeded ||
		event.Kind == EventApplicationFailed

	if n.state.ApplyingIndex != 0 {
		if !applicationCompletion {
			return nil, ErrApplicationPending
		}
		if event.ApplicationIndex != n.state.ApplyingIndex {
			return n.fail(ErrInvariantViolation)
		}
	} else if applicationCompletion {
		return n.fail(ErrInvariantViolation)
	}

	if err := validateEventShape(event); err != nil {
		return nil, err
	}
	if !completion && !snapshotCompletion {
		if n.state.LastApplied < n.boundary.LastIndex ||
			n.state.CommitIndex < n.boundary.LastIndex {
			return n.fail(ErrInvariantViolation)
		}
		if err := n.verifyConfirmedLog(n.state.Log); err != nil {
			return n.fail(err)
		}
	}

	var (
		effects []Effect
		err     error
	)

	switch event.Kind {
	case EventCompactLog:
		effects, err = n.prepareCompaction()
	case EventInstallSnapshot:
		if err := validateInstallSnapshot(event.InstallSnapshot, n.config); err != nil {
			return nil, err
		}
		effects, err = n.receiveInstallSnapshot(event.InstallSnapshot, event.NextElectionTimeoutTicks)
	case EventInstallSnapshotResponse:
		response := event.SnapshotResponse
		if err := validateSender(response.From, response.To, n.config); err != nil {
			return nil, err
		}
		if response.Term == 0 || response.RequestTerm == 0 || response.TransferID == 0 || response.RequestBoundary.LastIndex == 0 || response.RequestBoundary.LastTerm == 0 || response.RequestBoundary.LastTerm > response.RequestTerm || response.Status > 3 {
			return nil, ErrInvalidEvent
		}
		effects, err = n.receiveSnapshotResponse(response, event.NextElectionTimeoutTicks)
	case EventSnapshotStageSucceeded:
		effects, err = n.completeSnapshotStage(event.SnapshotCompletion)
	case EventSnapshotStageFailed:
		return n.fail(fmt.Errorf("%w: snapshot stage: %w", ErrPersistenceFailed, event.SnapshotError))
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

	case EventApplyReady:
		effects, err = n.prepareApplication()

	case EventApplicationSucceeded, EventApplicationFailed:
		effects, err = n.finishApplication(event)

	case EventProposeCommand:
		effects, err = n.proposeCommand(*event.Proposal)

	default:
		return nil, ErrInvalidEvent
	}

	if err != nil {
		return nil, err
	}
	if err := validateEffects(effects); err != nil {
		return n.fail(err)
	}
	for _, effect := range effects {
		if effect.Kind == EffectStageSnapshot {
			if n.snapshotStage != nil {
				return n.fail(ErrInvariantViolation)
			}
			stage := effect.SnapshotStage
			n.snapshotStage = &stage
			n.state.SnapshotPending = true
		}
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

		if err := n.initializeReplicationProgress(); err != nil {
			return n.fail(err)
		}
		if n.config.AppendNoopOnElection {
			return n.persistLeaderNoop()
		}
		return n.heartbeatEffects()
	}
	return nil, nil
}

func (n *Node) beginPersistence(
	next HardState,
	pending pendingElection,
) ([]Effect, error) {
	return n.beginPersistenceBatch(next, pending, nil)
}

// beginLogPersistence starts a validated one-entry suffix replacement.
//
// The returned mutation owns its entry descriptor, but borrows command
// bytes. The driver must prepare its budgeted copy before releasing the
// input's ownership. The core retains only expected metadata.
func (n *Node) beginLogPersistence(
	next HardState,
	pending pendingElection,
	mutation LogMutation,
) ([]Effect, error) {
	return n.beginPersistenceBatch(next, pending, &mutation)
}

func (n *Node) beginPersistenceBatch(
	next HardState,
	pending pendingElection,
	mutation *LogMutation,
) ([]Effect, error) {
	if n.state.Lifecycle != LifecycleReady ||
		n.state.PendingID != (PersistenceID{}) ||
		n.state.WorkingHardState != n.state.DurableHardState ||
		pending.count < 0 ||
		pending.count > MaxEffectsPerStep {
		return n.fail(ErrInvariantViolation)
	}
	if pending.replicateAfter &&
		(pending.selfVote || pending.count != 0 ||
			mutation == nil || n.state.Role != RoleLeader) {
		return n.fail(ErrInvariantViolation)
	}
	if n.sequence == ^uint64(0) {
		return n.fail(ErrPersistenceIDExhausted)
	}

	// Validates the proposed hard-state transition before creating a barrier.
	current := n.state.DurableHardState
	if next.Term < current.Term ||
		(next.Term == 0 && next.VotedFor != 0) ||
		(next.VotedFor != 0 && !hasMember(n.config.Members, next.VotedFor)) ||
		(next.Term == current.Term && current.VotedFor != 0 && next.VotedFor != current.VotedFor) {
		return n.fail(ErrInvariantViolation)
	}

	// Hard-state-only operations must preserve the confirmed log.
	expectedLog := n.state.Log
	if n.state.CommitIndex > expectedLog.LastIndex ||
		expectedLog.LastTerm > next.Term {
		return n.fail(ErrInvariantViolation)
	}

	if _, found, err := n.lookupTerm(expectedLog.LastIndex); err != nil {
		return n.fail(err)
	} else if !found {
		return n.fail(ErrInvariantViolation)
	}

	var emittedMutation *LogMutation
	if mutation != nil {
		result, err := ValidateLogMutation(
			n.log,
			n.state.Log,
			n.state.CommitIndex,
			next.Term,
			*mutation,
		)
		if err != nil {
			return n.fail(fmt.Errorf(
				"%w: proposed log mutation: %w",
				ErrInvariantViolation, err,
			))
		}

		// Validation currently permits exactly one entry. Copy its
		// descriptor so later caller changes to Entries cannot alter
		// the returned persistence request.
		entry := mutation.Entries[0]
		entry.Command = entry.Command[:len(entry.Command):len(entry.Command)]

		entries := [1]Entry{entry}
		emittedMutation = &LogMutation{
			From:    mutation.From,
			Entries: entries[:],
		}
		expectedLog = result
	}

	// Ordinary hard-state transitions preserve commitment. A follower
	// request may also carry a larger, validated post-persistence value.
	if pending.commitAfter < n.state.CommitIndex {
		pending.commitAfter = n.state.CommitIndex
	}
	if pending.commitAfter > expectedLog.LastIndex {
		return n.fail(ErrInvariantViolation)
	}

	n.sequence++
	id := PersistenceID{
		Node:        n.config.LocalID,
		Incarnation: n.config.Incarnation,
		Sequence:    n.sequence,
	}

	pending.expectedLog = expectedLog

	n.state.WorkingHardState = next
	n.state.PendingID = id
	n.state.Lifecycle = LifecyclePersistencePending
	n.pending = pending

	return []Effect{{
		Kind: EffectPersist,
		Persistence: PersistenceBatch{
			ID:    id,
			State: next,
			Log:   emittedMutation,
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

	// Inspect the provider before confirming durable state or releasing
	// dependent effects. Matching completion IDs are checked by Step.
	confirmedLog := pending.expectedLog
	if err := n.verifyConfirmedLog(confirmedLog); err != nil {
		return n.fail(fmt.Errorf(
			"%w: persistence completion log: %w",
			ErrInvariantViolation, err,
		))
	}
	if confirmedLog.LastTerm > n.state.WorkingHardState.Term {
		return n.fail(fmt.Errorf(
			"%w: persistence completion log metadata mismatch",
			ErrInvariantViolation,
		))
	}

	if pending.commitAfter < n.state.CommitIndex ||
		pending.commitAfter > confirmedLog.LastIndex {
		return n.fail(ErrInvariantViolation)
	}

	n.state.CommitIndex = pending.commitAfter

	n.state.Log = confirmedLog
	n.state.DurableHardState = n.state.WorkingHardState
	n.state.PendingID = PersistenceID{}
	n.state.Lifecycle = LifecycleReady
	n.pending = pendingElection{}

	if pending.selfVote {
		n.recordVote(n.config.LocalID)
	}

	// Future leader appends must count their newly confirmed local entry.
	// Election self-vote completion remains a candidate transition.
	if n.state.Role == RoleLeader {
		if err := n.advanceLeaderCommit(); err != nil {
			return n.fail(err)
		}
	}

	if pending.replicateAfter {
		if pending.selfVote || pending.count != 0 ||
			n.state.Role != RoleLeader {
			return n.fail(ErrInvariantViolation)
		}

		// Construct requests from the newly confirmed log rather than
		// retaining borrowed entry payloads across persistence.
		return n.heartbeatEffects()
	}

	if pending.count == 0 {
		return nil, nil
	}

	// Current dependent effects contain only scalar message fields.
	// Entry-bearing effects will require explicit payload ownership.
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
	n.state.Progress = [3]ReplicationProgress{}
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
	n.state.ApplyingIndex = 0
	n.pending = pendingElection{}
	n.snapshotStage = nil
	n.state.SnapshotPending = false
	n.clearVotes()
	return nil, cause
}
