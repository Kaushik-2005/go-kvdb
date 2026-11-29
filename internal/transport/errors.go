package transport

import (
	"errors"
	"fmt"
)

var (
	// ErrInvalidOptions identifies invalid endpoint configuration.
	ErrInvalidOptions = errors.New("transport: invalid endpoint options")

	// ErrUnknownPeer identifies a node absent from static configuration.
	ErrUnknownPeer = errors.New("transport: unknown peer")

	// ErrBusy identifies an occupied outbound peer execution gate.
	ErrBusy = errors.New("transport: peer busy")

	// ErrReconnectBackoff identifies a peer awaiting reconnect eligibility.
	ErrReconnectBackoff = errors.New("transport: reconnect backoff")

	// ErrCorrelationExhausted identifies exhausted correlation identifiers.
	ErrCorrelationExhausted = errors.New("transport: correlation IDs exhausted")

	// ErrUnexpectedMessage identifies an invalid message direction or type.
	ErrUnexpectedMessage = errors.New("transport: unexpected message")

	// ErrResponseMismatch identifies a response inconsistent with its request.
	ErrResponseMismatch = errors.New("transport: response mismatch")

	// ErrPeerIdentityMismatch identifies invalid connection routing identity.
	ErrPeerIdentityMismatch = errors.New("transport: peer identity mismatch")

	// ErrEndpointClosed identifies an endpoint that cannot admit operations.
	ErrEndpointClosed = errors.New("transport: endpoint closed")
)

// ExchangeError describes transmission uncertainty for the current call.
//
// A valid ExchangeError has a nonnil Err. MayHaveReachedPeer does not
// establish remote execution, Raft commitment, or a client command outcome.
type ExchangeError struct {
	MayHaveReachedPeer bool
	Err                error
}

// Error describes the exchange failure for local diagnostics.
func (e *ExchangeError) Error() string {
	if e == nil || e.Err == nil {
		return "transport: invalid exchange error"
	}
	return fmt.Sprintf(
		"transport: exchange failed (may have reached peer=%t): %v",
		e.MayHaveReachedPeer, e.Err,
	)
}

// Unwrap preserves inspection of the underlying cause.
func (e *ExchangeError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}
