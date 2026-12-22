package server

import (
	"errors"
	"fmt"
	"io"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/raft"
)

var errInvalidCommittedCommand = errors.New("server: invalid committed KV command")

// raftAppliedResult describes one successfully processed command.
// Size identifies completed-result bytes in the supplied destination.
// A nonempty Rejection instead identifies a deterministic rejection.
type raftAppliedResult struct {
	Size      int
	Rejection kv.Rejection
}

// raftKVApplier borrows an initialized KV state under single-owner access.
// Command bytes are borrowed only during application. The adapter performs
// no I/O and permanently fails after an application or invariant error.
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

// ApplyCommitted preserves application-only operation without returning bytes.
func (a *raftKVApplier) ApplyCommitted(entry raft.Entry) error {
	_, err := a.applyCommitted(entry, nil, false)
	return err
}

// ApplyCommittedResult processes a committed command and captures its outcome.
//
// dst is caller-owned and must have length at least kv.MaxResultSize.
// Insufficient length returns io.ErrShortBuffer before evaluation.
// Success preserves the destination suffix beyond the completed result.
// Rejections do not modify dst. No destination references are retained.
//
// The outcome does not itself confirm the driver's Raft application completion.
// The driver must finish that completion before delivering a client response.
func (a *raftKVApplier) ApplyCommittedResult(
	entry raft.Entry,
	dst []byte,
) (raftAppliedResult, error) {
	return a.applyCommitted(entry, dst, true)
}

func (a *raftKVApplier) applyCommitted(
	entry raft.Entry,
	dst []byte,
	capture bool,
) (raftAppliedResult, error) {
	if a == nil || a.state == nil {
		return raftAppliedResult{}, errDriverUnavailable
	}
	if a.failure != nil {
		return raftAppliedResult{}, errors.Join(errDriverUnavailable, a.failure)
	}
	if entry.Index == 0 || entry.Term == 0 || entry.Kind != raft.EntryCommand {
		return raftAppliedResult{}, a.fail(errDriverInvariant)
	}

	if capture && len(dst) < kv.MaxResultSize {
		return raftAppliedResult{}, io.ErrShortBuffer
	}

	// Malformed committed history is fatal, rather than a normal rejection.
	if _, rejection := kv.DecodeCommandView(entry.Command); rejection.Code != "" {
		return raftAppliedResult{}, a.fail(fmt.Errorf(
			"%w: %s", errInvalidCommittedCommand, rejection.Code,
		))
	}

	decision, err := a.state.Evaluate(entry.Command)
	if err != nil {
		return raftAppliedResult{}, a.fail(fmt.Errorf(
			"evaluate committed KV command: %w", err,
		))
	}
	if decision == nil {
		return raftAppliedResult{}, a.fail(errDriverInvariant)
	}
	defer decision.Close()

	switch decision.Kind() {
	case kv.DecisionPrepared:
		prepared, ok := decision.Prepared()
		if !ok || prepared == nil {
			return raftAppliedResult{}, a.fail(errDriverInvariant)
		}
		if err := a.state.Apply(prepared); err != nil {
			return raftAppliedResult{}, a.fail(fmt.Errorf(
				"apply committed KV command: %w", err,
			))
		}

	case kv.DecisionDuplicate:
		// The decision owns the original completed result.

	case kv.DecisionRejected:
		rejection, ok := decision.Rejection()
		if !ok {
			return raftAppliedResult{}, a.fail(errDriverInvariant)
		}
		switch rejection.Code {
		case kv.CodeRequestIDConflict, kv.CodeStaleRequest,
			kv.CodeOutOfSequence, kv.CodeSessionCapacityExceeded,
			kv.CodeResourceLimitExceeded:
			return raftAppliedResult{Rejection: rejection}, nil
		default:
			return raftAppliedResult{}, a.fail(errDriverInvariant)
		}

	default:
		return raftAppliedResult{}, a.fail(errDriverInvariant)
	}

	size, err := decision.ResultSize()
	if err != nil {
		return raftAppliedResult{}, a.fail(errors.Join(errDriverInvariant, err))
	}
	if size < kv.ResultPrefixSize || size > kv.MaxResultSize {
		return raftAppliedResult{}, a.fail(errDriverInvariant)
	}

	if capture {
		n, err := decision.CopyResult(dst)
		if err != nil {
			return raftAppliedResult{}, a.fail(errors.Join(errDriverInvariant, err))
		}
		if n != size {
			return raftAppliedResult{}, a.fail(errDriverInvariant)
		}
	}

	return raftAppliedResult{Size: size}, nil
}

func (a *raftKVApplier) fail(cause error) error {
	a.failure = cause
	return cause
}
