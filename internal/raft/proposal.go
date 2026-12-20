package raft

// CommandProposal requests a local append of opaque command bytes. The core
// assigns index and term; callers cannot supply either. Command is borrowed
// during Step and by the resulting persistence effect until its consumer has
// acquired ownership or completed persistence. The core retains no payload.
// A proposal does not establish commitment, application or client success.
type CommandProposal struct {
	Command []byte
}

func (n *Node) proposeCommand(proposal CommandProposal) ([]Effect, error) {
	if len(proposal.Command) == 0 || len(proposal.Command) > MaxEntryCommandSize {
		return nil, ErrInvalidEvent
	}
	if n.state.Role != RoleLeader {
		return nil, ErrNotLeader
	}
	if n.state.Lifecycle != LifecycleReady ||
		n.state.WorkingHardState != n.state.DurableHardState ||
		n.state.DurableHardState.Term == 0 ||
		n.state.DurableHardState.VotedFor != n.config.LocalID ||
		n.state.GrantedVoteCount < 2 {
		return n.fail(ErrInvariantViolation)
	}
	if n.state.Log.LastIndex == LogIndex(^uint64(0)) {
		// This optional append cannot be represented. Existing leadership,
		// heartbeats and replication of confirmed entries remain usable.
		return nil, ErrLogIndexExhausted
	}
	entry := Entry{
		Index:   n.state.Log.LastIndex + 1,
		Term:    n.state.DurableHardState.Term,
		Kind:    EntryCommand,
		Command: proposal.Command[:len(proposal.Command):len(proposal.Command)],
	}
	entries := [1]Entry{entry}
	return n.beginLogPersistence(n.state.DurableHardState,
		pendingElection{replicateAfter: true},
		LogMutation{From: entry.Index, Entries: entries[:]},
	)
}
