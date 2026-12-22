package server

import (
	"context"
	"errors"
	"io"
	"sync"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
)

// ownedRaftCommandResults owns the command identity and response storage for
// one pending client operation.
//
// It is single-owner and must not be copied. Transfer its pointer between
// owners only at explicit handoff boundaries. Caller cancellation must not
// close it while the driver still owns the operation.
type ownedRaftCommandResult struct {
	noCopy serverNoCopy

	command []byte
	result  []byte

	commandLease *resource.Reservation
	resultLease  *resource.Reservation
}

// prepareRaftCommandResult validates and copies a canonical command and
// reserves the maximum completed-result capacity.
//
// A deterministic validation rejection returns no object and a nil error.
// Local resource failure instead returns an error and an empty rejection.
// Both reservations are acquired before either backing buffer is allocated.
//
// The caller must keep command unchanged until return. No source references
// are retained. This function does not admit or propose the operation.
func prepareRaftCommandResult(
	command []byte,
	budget *resource.Budget,
) (*ownedRaftCommandResult, kv.Rejection, error) {
	if budget == nil {
		return nil, kv.Rejection{}, errInvalidDriverOptions
	}

	if _, rejection := kv.DecodeCommandView(command); rejection.Code != "" {
		return nil, rejection, nil
	}

	commandLease, err := budget.Acquire(uint64(len(command)))
	if err != nil {
		return nil, kv.Rejection{}, err
	}

	resultLease, err := budget.Acquire(uint64(kv.MaxResultSize))
	if err != nil {
		commandLease.Release()
		return nil, kv.Rejection{}, err
	}

	commandCopy := make([]byte, len(command))
	copy(commandCopy, command)

	result := make([]byte, kv.MaxResultSize)

	return &ownedRaftCommandResult{
		command:      commandCopy[:len(commandCopy):len(commandCopy)],
		result:       result[:len(result):len(result)],
		commandLease: commandLease,
		resultLease:  resultLease,
	}, kv.Rejection{}, nil
}

// Close release both buffers exactly once. Previously borrowed views become
// invalid by contract. A nil receiver and repeated closure are harmless.
//
// Close must run under the operation's current owner; it is not safe to race
// it against application, result copying, or another Close.
func (o *ownedRaftCommandResult) Close() {
	if o == nil {
		return
	}

	o.command = nil
	o.result = nil

	if o.commandLease != nil {
		o.commandLease.Release()
		o.commandLease = nil
	}
	if o.resultLease != nil {
		o.resultLease.Release()
		o.resultLease = nil
	}
}

// raftSubmissionError distinguishes a known local rejection from an
// uncertain outcome. MayHaveExecuted does not establish commitment.
type raftSubmissionError struct {
	MayHaveExecuted bool
	Err             error
}

func (e *raftSubmissionError) Error() string {
	if e == nil || e.Err == nil {
		return "server: submission failed"
	}
	if e.MayHaveExecuted {
		return "server: submission outcome unknown: " + e.Err.Error()
	}
	return e.Err.Error()
}

func (e *raftSubmissionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// raftResultOperation coordinates one waiting caller with the driver owner.
//
// The owner exclusively accesses owned until complete returns. After
// completion, only wait may read the result. Caller cancellation merely
// marks abandonment while owner processing remains active.
//
// Exactly one caller invokes wait. Only the owner invokes markStarted and
// complete. No method performs I/O or calls back into the driver.
type raftResultOperation struct {
	mu sync.Mutex

	ctx   context.Context
	ready chan struct{}
	slots chan struct{}

	owned *ownedRaftCommandResult

	// Accessed only by the owner before completion publishes readiness.
	registry *raftPendingResults
	pending  *raftPendingResult

	started   bool
	completed bool
	abandoned bool
	released  bool

	outcome raftAppliedResult
	err     error
}

// newRaftResultOperation reserves a total-operation slot before allocating
// command/result buffers. slots must be a driver-owned buffered channel.
//
// The token covers preparation, queuing, processing, commitment waiting,
// and completed results not yet consumed by their caller.
func newRaftResultOperation(
	ctx context.Context,
	command []byte,
	budget *resource.Budget,
	slots chan struct{},
) (*raftResultOperation, kv.Rejection, error) {
	if ctx == nil || slots == nil || cap(slots) == 0 {
		return nil, kv.Rejection{}, errInvalidDriverOptions
	}
	if err := ctx.Err(); err != nil {
		return nil, kv.Rejection{}, err
	}

	select {
	case slots <- struct{}{}:
	default:
		return nil, kv.Rejection{}, errDriverBusy
	}

	owned, rejection, err := prepareRaftCommandResult(command, budget)
	if err != nil || rejection.Code != "" {
		<-slots
		return nil, rejection, err
	}
	if err := ctx.Err(); err != nil {
		owned.Close()
		<-slots
		return nil, kv.Rejection{}, err
	}

	return &raftResultOperation{
		ctx:   ctx,
		ready: make(chan struct{}),
		slots: slots,
		owned: owned,
	}, kv.Rejection{}, nil
}

// markStarted runs immediately before beginning the proposal transition.
// From this point, cancellation conservatively reports an uncertain outcome.
func (o *raftResultOperation) markStarted() error {
	if o == nil {
		return errDriverInvariant
	}
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.completed || o.started {
		return errDriverInvariant
	}
	o.started = true
	return nil
}

// complete ends all owner access to the operation's buffers.
//
// The owner must first remove any registry reference. Successful application
// outcomes may be supplied only after matching Raft application completion.
// Error completions carry no application outcome.
func (o *raftResultOperation) complete(
	outcome raftAppliedResult,
	cause error,
) error {
	if o == nil {
		return errDriverInvariant
	}
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.completed {
		return errDriverInvariant
	}

	var invariantErr error
	if cause == nil {
		completed := outcome.Size >= kv.ResultPrefixSize &&
			outcome.Size <= kv.MaxResultSize &&
			outcome.Rejection.Code == ""
		rejected := outcome.Size == 0 && supportedRaftResultRejection(
			outcome.Rejection.Code,
		)
		if !completed && !rejected {
			invariantErr = errDriverInvariant
			cause = invariantErr
		}
	}
	if cause != nil {
		outcome = raftAppliedResult{}
	}

	o.outcome = outcome
	o.err = cause
	o.completed = true
	close(o.ready)

	if o.abandoned {
		o.releaseLocked()
	}
	return invariantErr
}

// wait copies a successful outcome into caller-owned storage.
//
// Failure leaves dst unchanged. Cancellation or shutdown abandons waiting,
// but cannot release buffers before owner completion.
func (o *raftResultOperation) wait(
	stop <-chan struct{},
	dst []byte,
) (raftAppliedResult, error) {
	if o == nil {
		return raftAppliedResult{}, errDriverInvariant
	}

	var cause error
	if len(dst) < kv.MaxResultSize {
		cause = io.ErrShortBuffer
	} else {
		select {
		case <-o.ready:
		case <-o.ctx.Done():
			cause = o.ctx.Err()
		case <-stop:
			cause = errDriverUnavailable
		}
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	if cause == nil {
		cause = o.ctx.Err()
	}
	if cause == nil {
		select {
		case <-stop:
			cause = errDriverUnavailable
		default:
		}
	}

	o.abandoned = true
	if cause == nil {
		if !o.completed || o.owned == nil {
			cause = errDriverInvariant
		} else {
			cause = o.err
		}
	}

	if cause != nil {
		if o.completed {
			o.releaseLocked()
		}
		return raftAppliedResult{}, &raftSubmissionError{
			MayHaveExecuted: o.started,
			Err:             cause,
		}
	}

	outcome := o.outcome
	if outcome.Size != 0 {
		copy(dst[:outcome.Size], o.owned.result[:outcome.Size])
	}
	o.releaseLocked()
	return outcome, nil
}

// Called with mu held, only after both owner completion and caller departure.
func (o *raftResultOperation) releaseLocked() {
	if o.released {
		return
	}
	o.released = true
	o.owned.Close()
	o.owned = nil

	// Construction inserted exactly one token. No other path removes it.
	<-o.slots
}

func supportedRaftResultRejection(code kv.RejectionCode) bool {
	switch code {
	case kv.CodeRequestIDConflict, kv.CodeStaleRequest,
		kv.CodeOutOfSequence, kv.CodeSessionCapacityExceeded,
		kv.CodeResourceLimitExceeded:
		return true
	default:
		return false
	}
}

// Keep the error wrapper inspectable through errors.As.
var _ error = (*raftSubmissionError)(nil)
var _ interface{ Unwrap() error } = (*raftSubmissionError)(nil)

// Submit waits for the exact command's committed application outcome.
//
// command must remain unchanged until return. dst must have length at least
// kv.MaxResultSize and must not overlap command. Failure preserves dst.
// Cancellation abandons waiting rather than undoing an admitted transition.
func (d *raftDriver) Submit(
	ctx context.Context,
	command []byte,
	dst []byte,
) (raftAppliedResult, error) {
	if ctx == nil {
		return raftAppliedResult{}, &raftSubmissionError{Err: errInvalidDriverOptions}
	}
	if err := ctx.Err(); err != nil {
		return raftAppliedResult{}, &raftSubmissionError{Err: err}
	}
	if d == nil {
		return raftAppliedResult{}, &raftSubmissionError{Err: errDriverUnavailable}
	}
	if _, rejection := kv.DecodeCommandView(command); rejection.Code != "" {
		return raftAppliedResult{Rejection: rejection}, nil
	}
	if len(dst) < kv.MaxResultSize {
		return raftAppliedResult{}, &raftSubmissionError{Err: io.ErrShortBuffer}
	}

	input, err := d.admitRaftInboundWithResult(ctx, raft.Event{
		Kind:     raft.EventProposeCommand,
		Proposal: &raft.CommandProposal{Command: command},
	}, true)
	if err != nil {
		return raftAppliedResult{}, &raftSubmissionError{Err: err}
	}
	defer d.resultWait.Done()
	return input.inbound.operation.wait(d.stop, dst)
}

// discard ends preparation that was never published to the owner queue.
func (o *raftResultOperation) discard(cause error) error {
	o.mu.Lock()
	o.abandoned = true
	o.mu.Unlock()
	return o.complete(raftAppliedResult{}, cause)
}

// finish removes the owner's registry reference before publishing completion.
// After completion the caller may release the result buffers immediately.
func (o *raftResultOperation) finish(outcome raftAppliedResult, cause error) error {
	if o == nil {
		return errDriverInvariant
	}
	var cleanupErr error
	if o.pending != nil {
		owned, err := o.registry.remove(o.pending)
		if err != nil {
			cleanupErr = err
		} else if owned != o.owned {
			cleanupErr = errDriverInvariant
		}
		o.pending = nil
	}
	cause = errors.Join(cause, cleanupErr)
	return errors.Join(cleanupErr, o.complete(outcome, cause))
}
