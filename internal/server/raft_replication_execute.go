package server

import (
	"context"
	"errors"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
)

// ErrKVApplicationDisabled identifies a replica without result-capable KV
// application. Replication-only nodes cannot execute database commands.
var ErrKVApplicationDisabled = errors.New("server: KV application disabled")

// CommandOutcome describes a completed operation or deterministic rejection.
// ResultSize identifies canonical completed-result bytes in the caller's dst.
// A nonempty Rejection instead identifies a rejection with no result bytes.
// Neither outcome contains a borrowed reference to internal server state.
type CommandOutcome struct {
	ResultSize int
	Rejection  kv.Rejection
}

// Execute submits one canonical KV command and waits for committed application.
// GET is logged just like PUT, DELETE and CAS; no direct map read is performed.
// EnableKVApplication must be true when constructing the node.
//
// command must remain unchanged until return. dst must have length at least
// kv.MaxResultSize and must not overlap command. Success preserves its unused
// suffix. Operational failures and deterministic rejections preserve dst.
// No caller buffer is retained after return.
//
// Completed exact retries return the retained original result under the KV
// session contract. Deterministic rejections are not retained session results.
// Cancellation after submission stops waiting, not execution. An uncertain
// outcome requires retrying the same identity and canonical command; this
// method never retries automatically.
//
// Operational failures return an ExecutionError. CodeOutcomeUnknown takes
// precedence over its underlying cause, including leadership loss. A known
// rejection of this attempt cannot resolve an earlier uncertain attempt.
func (n *ReplicationNode) Execute(
	ctx context.Context,
	command []byte,
	dst []byte,
) (CommandOutcome, error) {
	if ctx == nil {
		return CommandOutcome{}, operationalFailure(CodeUnavailable, ErrInvalidExecutionContext)
	}
	if err := ctx.Err(); err != nil {
		return CommandOutcome{}, operationalFailure(CodeUnavailable, err)
	}
	if n == nil || n.driver == nil {
		return CommandOutcome{}, operationalFailure(CodeUnavailable, errDriverUnavailable)
	}
	applier, ok := n.driver.options.Applier.(raftResultApplier)
	if !ok || nilRaftDriverDependency(applier) {
		return CommandOutcome{}, operationalFailure(CodeUnavailable, ErrKVApplicationDisabled)
	}

	outcome, err := n.driver.Submit(ctx, command, dst)
	if err != nil {
		return CommandOutcome{}, replicationExecutionFailure(err)
	}
	return CommandOutcome{ResultSize: outcome.Size, Rejection: outcome.Rejection}, nil
}

// Classify uncertainty before examining lower-level causes. A busy or
// nonleader error is definitive only when submission was known not to begin.
func replicationExecutionFailure(err error) *ExecutionError {
	var submission *raftSubmissionError
	if errors.As(err, &submission) && submission != nil && submission.MayHaveExecuted {
		return operationalFailure(CodeOutcomeUnknown, err)
	}
	if errors.Is(err, raft.ErrNotLeader) {
		return operationalFailure(CodeNotLeader, err)
	}
	if errors.Is(err, errDriverBusy) || errors.Is(err, resource.ErrExhausted) {
		return operationalFailure(CodeOverloaded, err)
	}
	return operationalFailure(CodeUnavailable, err)
}
