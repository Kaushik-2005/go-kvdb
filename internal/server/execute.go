package server

import (
	"context"
	"errors"
	"fmt"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage"
)

// OperationalCode identifies client-visible operational outcomes.
// Numeric wire identifiers remain outside this package's current scope.
type OperationalCode string

const (
	// CodeNotLeader identifies a known nonleader rejection before proposal.
	CodeNotLeader OperationalCode = "NOT_LEADER"
	// CodeOverloaded identifies temporary local admission exhaustion.
	CodeOverloaded OperationalCode = "OVERLOADED"
	// CodeUnavailable identifies an operation the server cannot process.
	CodeUnavailable OperationalCode = "UNAVAILABLE"
	// CodeOutcomeUnknown identifies uncertain persistence or completion.
	CodeOutcomeUnknown OperationalCode = "OUTCOME_UNKNOWN"
)

var (
	// ErrExecutionBusy identifies occupied execution ownership.
	ErrExecutionBusy = errors.New("server: execution busy")

	// ErrStandaloneUnavailable identifies a server not accepting commands.
	ErrStandaloneUnavailable = errors.New("server: execution unavailable")

	// ErrInvalidExecutionContext identifies a nil execution context.
	ErrInvalidExecutionContext = errors.New("server: nil execution context")
)

// ExecutionError separates an operational outcome from local diagnostics.
//
// A valid ExecutionError contains a nonnil cause. Err must not be serialized
// directly into a client response.
type ExecutionError struct {
	Code OperationalCode
	Err  error
}

// Error describes the operational failure and its local cause.
func (e *ExecutionError) Error() string {
	if e == nil {
		return "server: nil execution error"
	}
	return fmt.Sprintf("server: %s: %v", e.Code, e.Err)
}

// Unwrap preserves inspection of the underlying cause.
func (e *ExecutionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// These narrow boundaries permit orchestration failure injection.
// Production uses the concrete deterministic KV methods.
type executionAccess struct {
	evaluate    func([]byte) (*kv.Decision, error)
	apply       func(*kv.Prepared) error
	copyCommand func(*kv.Prepared, []byte) (int, error)
	copyResult  func(*kv.Decision, []byte) (int, error)
}

// Execute evaluates and executes one canonical standalone command.
//
// command must remain unchanged during this call. No caller buffer is retained.
// Admission is nonblocking. Returned responses must eventually be closed.
//
// Cancellation is checked before storage submission. Once storage is invoked,
// persistence outcomes are processed to completion. Successful persistence is
// followed by application even if ctx has subsequently been canceled.
//
// A failed server requires Close and construction of a new instance.
func (s *Standalone) Execute(
	ctx context.Context,
	command []byte,
) (*Response, error) {
	return s.execute(ctx, command, nil)
}

func (s *Standalone) execute(
	ctx context.Context,
	command []byte,
	access *executionAccess,
) (*Response, error) {
	if err := s.admitExecution(ctx); err != nil {
		return nil, err
	}
	defer s.executionMu.Unlock()

	if s.state == nil || s.persistence == nil || s.budget == nil ||
		s.responses == nil {
		return nil, s.failExecutionLocked(CodeUnavailable, ErrStandaloneInvariant)
	}
	hasSlot := false
	for _, response := range s.responses {
		if response == nil {
			hasSlot = true
			break
		}
	}
	if !hasSlot {
		return nil, operationalFailure(CodeOverloaded, ErrResponseCapacity)
	}

	if access == nil {
		access = &executionAccess{
			evaluate:    s.state.Evaluate,
			apply:       s.state.Apply,
			copyCommand: (*kv.Prepared).CopyCommand,
			copyResult:  (*kv.Decision).CopyResult,
		}
	}
	if access.evaluate == nil || access.apply == nil ||
		access.copyCommand == nil || access.copyResult == nil {
		return nil, s.failExecutionLocked(CodeUnavailable, ErrStandaloneInvariant)
	}

	decision, err := access.evaluate(command)
	if decision != nil {
		defer decision.Close()
	}
	if err != nil {
		if decision != nil {
			return nil, s.failExecutionLocked(
				CodeUnavailable, errors.Join(ErrStandaloneInvariant, err),
			)
		}
		return nil, s.preparationFailureLocked(ctx, err)
	}
	if decision == nil {
		return nil, s.failExecutionLocked(CodeUnavailable, ErrStandaloneInvariant)
	}
	if err := ctx.Err(); err != nil {
		return nil, operationalFailure(CodeUnavailable, err)
	}

	var response *Response
	published := false
	defer func() {
		if !published {
			s.releaseResponseLocked(response)
		}
	}()

	if decision.Kind() == kv.DecisionRejected {
		rejection, ok := decision.Rejection()
		if !ok || rejection.Code == "" {
			return nil, s.failExecutionLocked(CodeUnavailable, ErrStandaloneInvariant)
		}
		response, err = s.allocateResponseLocked(ResponseRejected, rejection, 0)
		if err != nil {
			return nil, s.preparationFailureLocked(ctx, err)
		}
		if err := ctx.Err(); err != nil {
			return nil, operationalFailure(CodeUnavailable, err)
		}
		if err := s.publishResponseLocked(response); err != nil {
			return nil, s.failExecutionLocked(CodeUnavailable, err)
		}
		published = true
		return response, nil
	}

	kind := decision.Kind()
	if kind != kv.DecisionDuplicate && kind != kv.DecisionPrepared {
		return nil, s.failExecutionLocked(CodeUnavailable, ErrStandaloneInvariant)
	}
	size, err := decision.ResultSize()
	if err != nil {
		return nil, s.failExecutionLocked(CodeUnavailable, err)
	}
	response, err = s.allocateResponseLocked(ResponseCompleted, kv.Rejection{}, size)
	if err != nil {
		return nil, s.preparationFailureLocked(ctx, err)
	}

	durable := false
	if kind == kv.DecisionPrepared {
		prepared, ok := decision.Prepared()
		if !ok || prepared == nil {
			return nil, s.failExecutionLocked(CodeUnavailable, ErrStandaloneInvariant)
		}
		commandSize, err := prepared.CommandSize()
		if err != nil || commandSize < kv.CommandPrefixSize+1 ||
			commandSize > kv.MaxCommandSize {
			return nil, s.failExecutionLocked(
				CodeUnavailable, errors.Join(ErrStandaloneInvariant, err),
			)
		}
		lease, err := s.budget.Acquire(uint64(commandSize))
		if err != nil {
			return nil, s.preparationFailureLocked(ctx, err)
		}
		persistenceCommand := make([]byte, commandSize)
		defer func() {
			persistenceCommand = nil
			lease.Release()
		}()

		n, err := access.copyCommand(prepared, persistenceCommand)
		if err != nil || n != commandSize {
			return nil, s.failExecutionLocked(
				CodeUnavailable, errors.Join(ErrStandaloneInvariant, err),
			)
		}
		if err := ctx.Err(); err != nil {
			return nil, operationalFailure(CodeUnavailable, err)
		}

		// Submission boundary. Cancellation no longer changes how this
		// operation's persistence outcome is processed.
		index, appendErr := s.persistence.AppendAndSync(persistenceCommand)
		if appendErr != nil {
			if index != 0 {
				return nil, s.failExecutionLocked(
					CodeOutcomeUnknown,
					errors.Join(ErrStandaloneInvariant, appendErr),
				)
			}
			return nil, s.storageFailureLocked(appendErr)
		}
		if index == 0 {
			return nil, s.failExecutionLocked(
				CodeOutcomeUnknown, ErrStandaloneInvariant,
			)
		}
		durable = true
		if err := access.apply(prepared); err != nil {
			return nil, s.failExecutionLocked(
				CodeOutcomeUnknown, errors.Join(ErrStandaloneInvariant, err),
			)
		}
	}

	failureCode := CodeUnavailable
	if durable {
		failureCode = CodeOutcomeUnknown
	} else if err := ctx.Err(); err != nil {
		return nil, operationalFailure(CodeUnavailable, err)
	}

	n, err := access.copyResult(decision, response.data)
	if err != nil || n != size {
		return nil, s.failExecutionLocked(
			failureCode, errors.Join(ErrStandaloneInvariant, err),
		)
	}
	if !durable {
		if err := ctx.Err(); err != nil {
			return nil, operationalFailure(CodeUnavailable, err)
		}
	}
	if err := s.publishResponseLocked(response); err != nil {
		return nil, s.failExecutionLocked(failureCode, err)
	}
	published = true
	return response, nil
}

// Success returns with executionMu held.
func (s *Standalone) admitExecution(ctx context.Context) error {
	if s == nil {
		return operationalFailure(CodeUnavailable, ErrStandaloneUnavailable)
	}
	if ctx == nil {
		return operationalFailure(CodeUnavailable, ErrInvalidExecutionContext)
	}
	if err := ctx.Err(); err != nil {
		return operationalFailure(CodeUnavailable, err)
	}

	s.lifecycleMu.Lock()
	if s.phase != standaloneReady {
		s.lifecycleMu.Unlock()
		return operationalFailure(CodeUnavailable, ErrStandaloneUnavailable)
	}
	acquired := s.executionMu.TryLock()
	s.lifecycleMu.Unlock()
	if !acquired {
		return operationalFailure(CodeOverloaded, ErrExecutionBusy)
	}

	s.lifecycleMu.Lock()
	ready := s.phase == standaloneReady
	s.lifecycleMu.Unlock()
	if !ready {
		s.executionMu.Unlock()
		return operationalFailure(CodeUnavailable, ErrStandaloneUnavailable)
	}
	if err := ctx.Err(); err != nil {
		s.executionMu.Unlock()
		return operationalFailure(CodeUnavailable, err)
	}
	return nil
}

func operationalFailure(code OperationalCode, err error) *ExecutionError {
	if err == nil {
		err = ErrStandaloneInvariant
	}
	return &ExecutionError{Code: code, Err: err}
}

// Caller owns executionMu. Do not overwrite an in-progress shutdown.
func (s *Standalone) failExecutionLocked(
	code OperationalCode,
	err error,
) *ExecutionError {
	s.lifecycleMu.Lock()
	if s.phase == standaloneReady {
		s.phase = standaloneFailed
	}
	s.lifecycleMu.Unlock()
	return operationalFailure(code, err)
}

func (s *Standalone) preparationFailureLocked(
	ctx context.Context,
	err error,
) *ExecutionError {
	if errors.Is(err, resource.ErrExhausted) ||
		errors.Is(err, ErrResponseCapacity) {
		if canceled := ctx.Err(); canceled != nil {
			return operationalFailure(CodeUnavailable, errors.Join(canceled, err))
		}
		return operationalFailure(CodeOverloaded, err)
	}
	if errors.Is(err, kv.ErrRevisionExhausted) {
		// Keep retained duplicates and deterministic rejections available.
		return operationalFailure(CodeUnavailable, err)
	}
	return s.failExecutionLocked(
		CodeUnavailable, errors.Join(ErrStandaloneInvariant, err),
	)
}

func (s *Standalone) storageFailureLocked(err error) *ExecutionError {
	var failure *storage.AppendError
	if !errors.As(err, &failure) || failure == nil || failure.Err == nil ||
		(failure.MayHavePersisted && failure.StorageUsable) {
		return s.failExecutionLocked(
			CodeOutcomeUnknown, errors.Join(ErrStandaloneInvariant, err),
		)
	}
	if failure.MayHavePersisted {
		return s.failExecutionLocked(CodeOutcomeUnknown, err)
	}
	if !failure.StorageUsable || errors.Is(err, storage.ErrStorageInvariant) {
		return s.failExecutionLocked(CodeUnavailable, err)
	}
	return operationalFailure(CodeUnavailable, err)
}
