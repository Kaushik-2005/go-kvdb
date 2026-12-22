package client

import (
	"errors"
	"fmt"

	"go-kvdb/internal/kv"
)

var (
	// ErrInvalidOptions identifies an invalid client configuration.
	ErrInvalidOptions = errors.New("client: invalid options")
	// ErrInvalidArgument identifies an invalid local API argument.
	ErrInvalidArgument = errors.New("client: invalid argument")
	// ErrBusy identifies an occupied call gate; there is no request queue.
	ErrBusy = errors.New("client: another call is active")
	// ErrClosed identifies a client that cannot admit new calls.
	ErrClosed = errors.New("client: closed")
	// ErrCorrelationExhausted prevents wrapping or reusing an exchange ID.
	ErrCorrelationExhausted = errors.New("client: correlation IDs exhausted")
	// ErrUnresolvedRequest rejects different command bytes while an earlier
	// operation remains uncertain. It does not establish nonexecution of that
	// earlier operation. Closing the client does not resolve it either.
	ErrUnresolvedRequest = errors.New("client: unresolved request must be retried unchanged")
	// ErrResponseMismatch identifies incorrect response association or content.
	ErrResponseMismatch = errors.New("client: response mismatch")
	// ErrRetryExhausted identifies an operation that reached its attempt limit.
	ErrRetryExhausted = errors.New("client: retry attempts exhausted")
)

// Outcome contains either completed-result bytes in the caller's destination
// or a deterministic rejection. ResultSize is zero for a rejection. It contains
// no borrowed buffer references. Operational failures instead return an Error.
type Outcome struct {
	ResultSize int
	Rejection  kv.Rejection
}

// FailureCode describes a client-visible operational outcome. These strings
// are API values, not additional numeric wire assignments.
type FailureCode string

const (
	// CodeNotLeader identifies a nonleader rejection without prior uncertainty.
	CodeNotLeader FailureCode = "NOT_LEADER"
	// CodeOverloaded means known admission exhaustion prevented submission.
	CodeOverloaded FailureCode = "OVERLOADED"
	// CodeUnavailable means the command is known not to have been submitted
	// by any attempt in this operation.
	CodeUnavailable FailureCode = "UNAVAILABLE"
	// CodeOutcomeUnknown means execution cannot be ruled out.
	CodeOutcomeUnknown FailureCode = "OUTCOME_UNKNOWN"
)

// Error preserves an operational failure and its inspectable local cause.
// Valid library-produced errors have a nonnil Err. Uncertainty takes precedence
// over later known rejections: MayHaveExecuted requires CodeOutcomeUnknown.
// A matching completed response can resolve the logical operation; a later
// rejection cannot prove that an earlier uncertain attempt never executed.
// MayHaveExecuted also preserves the client's unresolved logical request
// across later calls; rejecting a new call does not resolve that request.
//
// LastRejection optionally reports a rejection received while resolving an
// uncertain operation. It is diagnostic context, not a definitive Outcome.
// Err may contain local/network details and must not be serialized directly.
type Error struct {
	Code            FailureCode
	MayHaveExecuted bool
	LastRejection   kv.Rejection
	Err             error
}

func (e *Error) Error() string {
	if e == nil {
		return "client: nil error"
	}
	if e.LastRejection.Code != "" {
		return fmt.Sprintf("client: %s (last rejection %s): %v", e.Code, e.LastRejection.Code, e.Err)
	}
	return fmt.Sprintf("client: %s: %v", e.Code, e.Err)
}

// Unwrap preserves errors.Is/errors.As inspection through client failures.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}
