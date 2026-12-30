package raft

import "errors"

var errSnapshotRequired = errors.New("raft: peer requires snapshot")

// persistLeaderNoop starts one current-term append after election.
// Replication requests are constructed only after persistence succeeds.
func (n *Node) persistLeaderNoop() ([]Effect, error) {
	if !n.config.AppendNoopOnElection ||
		n.state.Role != RoleLeader ||
		n.state.Lifecycle != LifecycleReady ||
		n.state.WorkingHardState != n.state.DurableHardState ||
		n.state.DurableHardState.Term == 0 ||
		n.state.DurableHardState.VotedFor != n.config.LocalID ||
		n.state.GrantedVoteCount < 2 {
		return n.fail(ErrInvariantViolation)
	}
	if n.state.Log.LastIndex == LogIndex(^uint64(0)) {
		return n.fail(ErrLogIndexExhausted)
	}

	entry := Entry{
		Index: n.state.Log.LastIndex + 1,
		Term:  n.state.DurableHardState.Term,
		Kind:  EntryNoop,
	}
	entries := [1]Entry{entry}

	return n.beginLogPersistence(
		n.state.DurableHardState,
		pendingElection{replicateAfter: true},
		LogMutation{
			From:    entry.Index,
			Entries: entries[:],
		},
	)
}

// initializeReplicationProgress runs once on becoming leader.
// Remote match indexes start unknown. Local entries are already durable.
func (n *Node) initializeReplicationProgress() error {
	if n.state.Role != RoleLeader ||
		n.state.Lifecycle != LifecycleReady ||
		n.state.WorkingHardState != n.state.DurableHardState {
		return ErrInvariantViolation
	}

	last := n.state.Log.LastIndex
	next := last
	exhausted := last == LogIndex(^uint64(0))
	if !exhausted {
		next++
	}

	for i, member := range n.config.Members {
		progress := ReplicationProgress{
			Node:          member,
			NextIndex:     next,
			NextExhausted: exhausted,
		}
		if member == n.config.LocalID {
			progress.MatchIndex = last
		}
		n.state.Progress[i] = progress
	}
	return nil
}

// updateReplicationProgress requires a structurally validated response from
// this leadership term. The driver supplies original-request association.
func (n *Node) updateReplicationProgress(
	response AppendEntriesResponse,
) error {
	if n.state.Role != RoleLeader ||
		n.state.Lifecycle != LifecycleReady ||
		n.state.WorkingHardState != n.state.DurableHardState {
		return ErrInvariantViolation
	}

	var progress *ReplicationProgress
	for i, member := range n.config.Members {
		if member == response.From {
			progress = &n.state.Progress[i]
			break
		}
	}
	if progress == nil || progress.Node != response.From ||
		progress.Node == n.config.LocalID ||
		progress.NextIndex == 0 {
		return ErrInvariantViolation
	}

	// During one leadership term the leader's log is append-only.
	// An association request cannot name a position absent from that log.
	if response.RequestLastIndex > n.state.Log.LastIndex {
		return ErrInvariantViolation
	}
	// Higher terms were handled by receiveAppendEntriesResponse before this
	// point. An old request can no longer establish progress using a prefix
	// that this leader has compacted away.
	if response.RequestPrevLog.LastIndex < n.boundary.LastIndex {
		return nil
	}
	term, found, err := n.lookupTerm(response.RequestPrevLog.LastIndex)
	if err != nil {
		return err
	}
	if !found || term != response.RequestPrevLog.LastTerm {
		return ErrInvariantViolation
	}

	if response.Success {
		confirmed := response.RequestLastIndex

		// Duplicate or older successes cannot decrease confirmed progress.
		if confirmed <= progress.MatchIndex {
			return nil
		}
		progress.MatchIndex = confirmed

		if confirmed == LogIndex(^uint64(0)) {
			progress.NextIndex = confirmed
			progress.NextExhausted = true
		} else if !progress.NextExhausted &&
			progress.NextIndex < confirmed+1 {
			progress.NextIndex = confirmed + 1
		}
		return nil
	}

	previous := response.RequestPrevLog.LastIndex

	// A delayed rejection cannot invalidate an already confirmed prefix.
	if previous <= progress.MatchIndex {
		return nil
	}

	// Backtrack only if this rejection still corresponds to the current
	// probe position. A rejection for an obsolete probe is ignored.
	if progress.NextExhausted {
		if previous != LogIndex(^uint64(0)) {
			return nil
		}
	} else if previous != progress.NextIndex-1 {
		return nil
	}

	// previous is greater than MatchIndex, so it is positive and cannot
	// move NextIndex below the confirmed prefix plus one.
	progress.NextIndex = previous
	progress.NextExhausted = false
	return nil
}

// replicationRequest constructs one peer's next request.
//
// Entry descriptors are independently owned. Command bytes borrow confirmed
// log storage and must be copied before asynchronous dispatch.
func (n *Node) replicationRequest(
	progress ReplicationProgress,
) (AppendEntries, error) {
	last := n.state.Log.LastIndex

	if progress.Node == 0 ||
		progress.Node == n.config.LocalID ||
		!hasMember(n.config.Members, progress.Node) ||
		progress.MatchIndex > last ||
		progress.NextIndex == 0 {
		return AppendEntries{}, ErrInvariantViolation
	}

	var previous LogIndex
	if progress.NextExhausted {
		maximum := LogIndex(^uint64(0))
		if last != maximum || progress.NextIndex != maximum {
			return AppendEntries{}, ErrInvariantViolation
		}
		previous = maximum
	} else {
		previous = progress.NextIndex - 1
		if previous > last || progress.MatchIndex >= progress.NextIndex {
			return AppendEntries{}, ErrInvariantViolation
		}
	}

	if previous < n.boundary.LastIndex {
		return AppendEntries{}, errSnapshotRequired
	}
	previousTerm, found, err := n.lookupTerm(previous)
	if err != nil {
		return AppendEntries{}, err
	}
	if !found {
		return AppendEntries{}, ErrInvariantViolation
	}

	request := AppendEntries{
		From: n.config.LocalID,
		To:   progress.Node,
		Term: n.state.DurableHardState.Term,
		PrevLog: LogMetadata{
			LastIndex: previous,
			LastTerm:  previousTerm,
		},
		LeaderCommit: n.state.CommitIndex,
	}

	if !progress.NextExhausted && progress.NextIndex <= last {
		view, ok := n.log.(ReplicationLogView)
		if !ok {
			return AppendEntries{}, ErrInvariantViolation
		}

		entry, exists := view.EntryAt(progress.NextIndex)
		if !exists || entry.Index != progress.NextIndex {
			return AppendEntries{}, ErrInvariantViolation
		}
		if err := validateEntry(entry, request.Term); err != nil {
			return AppendEntries{}, ErrInvariantViolation
		}

		entryTerm, found, err := n.lookupTerm(entry.Index)
		if err != nil {
			return AppendEntries{}, err
		}
		if !found || entry.Term != entryTerm ||
			entry.Term < previousTerm {
			return AppendEntries{}, ErrInvariantViolation
		}

		entry.Command = entry.Command[:len(entry.Command):len(entry.Command)]
		request.Entry = &entry
	}

	// Outbound routing was established above: From is local and the progress
	// target is a configured remote member. Do not apply inbound routing here.
	if err := validateAppendEntriesFields(request); err != nil {
		return AppendEntries{}, ErrInvariantViolation
	}
	return request, nil
}

// advanceLeaderCommit advances commit knowledge using the fixed
// three-member majority and Raft's current-term restriction.
//
// It performs no application, storage I/O or network I/O.
func (n *Node) advanceLeaderCommit() error {
	if n.state.Role != RoleLeader ||
		n.state.Lifecycle != LifecycleReady ||
		n.state.WorkingHardState != n.state.DurableHardState ||
		n.state.DurableHardState.Term == 0 ||
		n.state.CommitIndex > n.state.Log.LastIndex {
		return ErrInvariantViolation
	}

	last := n.state.Log.LastIndex
	lastTerm, found, err := n.lookupTerm(last)
	if err != nil {
		return err
	}
	if !found || lastTerm != n.state.Log.LastTerm {
		return ErrInvariantViolation
	}

	var matches [3]LogIndex
	localPosition := -1

	for i, member := range n.config.Members {
		progress := n.state.Progress[i]
		if progress.Node != member || progress.MatchIndex > last {
			return ErrInvariantViolation
		}

		if member == n.config.LocalID {
			localPosition = i

			// Only the confirmed durable local log counts toward quorum.
			matches[i] = last
		} else {
			matches[i] = progress.MatchIndex
		}
	}
	if localPosition < 0 {
		return ErrInvariantViolation
	}

	// Sort three scalar values. The middle value is replicated on
	// at least two members.
	if matches[0] > matches[1] {
		matches[0], matches[1] = matches[1], matches[0]
	}
	if matches[1] > matches[2] {
		matches[1], matches[2] = matches[2], matches[1]
	}
	if matches[0] > matches[1] {
		matches[0], matches[1] = matches[1], matches[0]
	}

	candidate := matches[1]
	if candidate > n.state.CommitIndex {
		term, found, err := n.lookupTerm(candidate)
		if err != nil {
			return err
		}
		if !found || term > n.state.DurableHardState.Term {
			return ErrInvariantViolation
		}

		// Replica count alone cannot directly commit an older-term entry.
		// Committing a current-term entry also commits its preceding prefix.
		if term == n.state.DurableHardState.Term {
			n.state.CommitIndex = candidate
		}
	}

	// Refresh local progress after any successful local persistence.
	local := &n.state.Progress[localPosition]
	local.MatchIndex = last
	local.NextIndex = last
	local.NextExhausted = last == LogIndex(^uint64(0))
	if !local.NextExhausted {
		local.NextIndex++
	}

	return nil
}
