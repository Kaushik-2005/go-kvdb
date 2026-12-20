package server

import (
	"errors"
	"fmt"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/raft"
)

var errInvalidCommittedCommand = errors.New("server: invalid committed KV command")

// raftKVApplier borrows an initialized KV state under single-owner access.
// The driver supplies committed command entries in log order, with no-ops
// handled separately. This adapter performs no I/O and owns no source buffers.
// It is permanently unavailable after any application error.
type raftKVApplier struct {
	noCopy  serverNoCopy
	state   *kv.State
	failure error
}

var _ raftEntryApplier = (*raftKVApplier)(nil)

func newRaftKVApplier(state *kv.State) (*raftKVApplier, error) {
	if state == nil {
		return nil, errInvalidDriverOptions
	}
	return &raftKVApplier{state: state}, nil
}

// ApplyCommitted processes one command's deterministic outcome. Successful
// rejections and duplicates do not mutate KV state. Rejections retain the
// existing profile's semantics: they are not stored in session deduplication.
// Operation results are not exposed by this application-only boundary.
func (a *raftKVApplier) ApplyCommitted(entry raft.Entry) error {
	if a == nil || a.state == nil {
		return errDriverUnavailable
	}
	if a.failure != nil {
		return errors.Join(errDriverUnavailable, a.failure)
	}
	if entry.Index == 0 || entry.Term == 0 || entry.Kind != raft.EntryCommand {
		return a.fail(errDriverInvariant)
	}
	// A malformed encoding is invalid committed history, rather than an
	// ordinary state-dependent rejection from evaluating a canonical command.
	if _, rejection := kv.DecodeCommandView(entry.Command); rejection.Code != "" {
		return a.fail(fmt.Errorf("%w: %s", errInvalidCommittedCommand, rejection.Code))
	}
	decision, err := a.state.Evaluate(entry.Command)
	if err != nil {
		return a.fail(fmt.Errorf("evaluate committed KV command: %w", err))
	}
	if decision == nil {
		return a.fail(errDriverInvariant)
	}
	defer decision.Close()
	switch decision.Kind() {
	case kv.DecisionPrepared:
		prepared, ok := decision.Prepared()
		if !ok || prepared == nil {
			return a.fail(errDriverInvariant)
		}
		if err := a.state.Apply(prepared); err != nil {
			return a.fail(fmt.Errorf("apply committed KV command: %w", err))
		}
		if _, err := decision.ResultSize(); err != nil {
			return a.fail(errors.Join(errDriverInvariant, err))
		}
		return nil
	case kv.DecisionDuplicate:
		if _, err := decision.ResultSize(); err != nil {
			return a.fail(errors.Join(errDriverInvariant, err))
		}
		return nil
	case kv.DecisionRejected:
		rejection, ok := decision.Rejection()
		if !ok {
			return a.fail(errDriverInvariant)
		}
		switch rejection.Code {
		case kv.CodeRequestIDConflict, kv.CodeStaleRequest, kv.CodeOutOfSequence,
			kv.CodeSessionCapacityExceeded, kv.CodeResourceLimitExceeded:
			return nil
		default:
			return a.fail(errDriverInvariant)
		}
	default:
		return a.fail(errDriverInvariant)
	}
}

func (a *raftKVApplier) fail(cause error) error {
	a.failure = cause
	return cause
}
