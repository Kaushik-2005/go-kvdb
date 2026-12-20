package raft

import "fmt"

// prepareApplication exposes exactly the next committed entry.
//
// The returned descriptor is independent. Its command bytes borrow the
// confirmed log and must be consumed synchronously before completion.
func (n *Node) prepareApplication() ([]Effect, error) {
	if n.state.Lifecycle != LifecycleReady ||
		n.state.ApplyingIndex != 0 ||
		n.state.LastApplied > n.state.CommitIndex ||
		n.state.CommitIndex > n.state.Log.LastIndex {
		return n.fail(ErrInvariantViolation)
	}

	if n.state.LastApplied == n.state.CommitIndex {
		return nil, nil
	}

	// LastApplied is strictly below CommitIndex, so increment cannot wrap.
	index := n.state.LastApplied + 1

	view, ok := n.log.(ReplicationLogView)
	if !ok {
		return n.fail(ErrInvariantViolation)
	}

	term, found, err := lookupLogTerm(n.log, n.state.Log, index)
	if err != nil {
		return n.fail(err)
	}
	if !found {
		return n.fail(ErrInvariantViolation)
	}

	entry, found := view.EntryAt(index)
	if !found || entry.Index != index || entry.Term != term {
		return n.fail(ErrInvariantViolation)
	}
	if err := validateEntry(entry, n.state.DurableHardState.Term); err != nil {
		return n.fail(fmt.Errorf(
			"%w: committed entry: %w", ErrInvariantViolation, err,
		))
	}

	entry.Command = entry.Command[:len(entry.Command):len(entry.Command)]
	n.state.ApplyingIndex = index

	return []Effect{{
		Kind:        EffectApply,
		Application: &entry,
	}}, nil
}

// finishApplication confirms one application or permanently fails the node.
// Step has already checked completion association and event shape.
func (n *Node) finishApplication(event Event) ([]Effect, error) {
	if n.state.Lifecycle != LifecycleReady ||
		n.state.ApplyingIndex == 0 ||
		event.ApplicationIndex != n.state.ApplyingIndex ||
		n.state.LastApplied >= n.state.CommitIndex ||
		n.state.CommitIndex > n.state.Log.LastIndex ||
		n.state.ApplyingIndex != n.state.LastApplied+1 ||
		n.state.ApplyingIndex > n.state.CommitIndex {
		return n.fail(ErrInvariantViolation)
	}

	if event.Kind == EventApplicationFailed {
		return n.fail(fmt.Errorf(
			"%w: %w", ErrApplicationFailed, event.ApplicationError,
		))
	}
	if event.Kind != EventApplicationSucceeded {
		return n.fail(ErrInvariantViolation)
	}

	// The provider must remain unchanged throughout synchronous application.
	if _, found, err := lookupLogTerm(
		n.log, n.state.Log, n.state.ApplyingIndex,
	); err != nil {
		return n.fail(err)
	} else if !found {
		return n.fail(ErrInvariantViolation)
	}

	n.state.LastApplied = n.state.ApplyingIndex
	n.state.ApplyingIndex = 0
	return nil, nil
}
