package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"time"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/protocol"
	"go-kvdb/internal/resource"
)

var errRejectedAfterUncertainty = errors.New("client: rejection cannot resolve an earlier uncertain attempt")

type pendingCommand struct {
	noCopy clientNoCopy
	data   []byte
	lease  *resource.Reservation
}

func (p *pendingCommand) close() {
	if p == nil {
		return
	}
	p.data = nil
	p.lease.Release()
	p.lease = nil
}

// Do executes a canonical command with bounded discovery and retries. Each
// attempt preserves its session ID, request number and exact command bytes,
// while using a fresh correlation ID. Caller IDs are never generated/advanced.
//
// command must remain unchanged until return; dst must not overlap it and must
// have length at least kv.MaxResultSize for a valid command. Success copies the
// canonical result and preserves the suffix. Errors and rejections preserve dst.
// A returned rejection does not consume the session request number.
//
// After an uncertain outcome, the client owns a budgeted copy of the unresolved
// command across calls. Only exactly matching bytes may be submitted until a
// matching completed response resolves it. A later rejection is diagnostic in
// Error.LastRejection, not a definitive Outcome. Closing releases that buffer
// without undoing or resolving the operation. No request queue exists.
func (c *Client) Do(ctx context.Context, command, dst []byte) (Outcome, error) {
	call, err := c.beginCall(ctx)
	if err != nil {
		return Outcome{}, c.failure(knownFailureCode(err), err)
	}
	defer call.close()
	// Cleanup precedes releasing admission. Close can then safely release any
	// unresolved buffer after joining this call.
	defer func() {
		uncertain, _ := c.uncertainty()
		if !uncertain {
			c.releasePending()
		}
	}()
	if c.pending != nil {
		if !bytes.Equal(c.pending.data, command) {
			return Outcome{}, c.failure(CodeUnavailable, ErrUnresolvedRequest)
		}
	} else {
		if uncertain, _ := c.uncertainty(); uncertain {
			return Outcome{}, c.failure(CodeUnavailable, ErrUnresolvedRequest)
		}
		if _, rejection := kv.DecodeCommandView(command); rejection.Code != "" {
			return Outcome{Rejection: rejection}, nil
		}
	}
	if len(dst) < kv.MaxResultSize {
		return Outcome{}, c.failure(CodeUnavailable, io.ErrShortBuffer)
	}
	if c.pending == nil {
		lease, err := c.opts.Budget.Acquire(uint64(len(command)))
		if err != nil {
			return Outcome{}, c.failure(knownFailureCode(err), err)
		}
		owned := make([]byte, len(command))
		copy(owned, command)
		c.pending = &pendingCommand{data: owned[:len(owned):len(owned)], lease: lease}
	}
	index := c.preferred
	lastCode := CodeUnavailable
	var lastCause error
	for attempt := uint64(0); attempt < c.opts.MaxAttempts; attempt++ {
		if err := c.contextCause(call.ctx, nil); err != nil {
			return Outcome{}, c.failure(CodeUnavailable, err)
		}
		result, err := call.singleAttempt(index, c.pending.data)
		if err != nil {
			if result != nil {
				result.close()
			}
			var failed *attemptFailure
			if !errors.As(err, &failed) || failed == nil {
				c.markUncertain()
				return Outcome{}, c.failure(CodeUnavailable, err)
			}
			if failed.MayHaveExecuted {
				c.markUncertain()
			}
			if !failed.Retryable {
				return Outcome{}, c.failure(knownFailureCode(err), err)
			}
			lastCode, lastCause = CodeUnavailable, err
			index = (index + 1) % len(c.opts.Addresses)
		} else {
			if result == nil {
				c.markUncertain()
				return Outcome{}, c.failure(CodeUnavailable, ErrResponseMismatch)
			}
			if result.status == protocol.ClientStatusCompleted {
				c.preferred = index
				if err := c.contextCause(call.ctx, nil); err != nil {
					c.markUncertain()
					result.close()
					return Outcome{}, c.failure(CodeUnavailable, err)
				}
				size := len(result.result)
				copy(dst[:size], result.result)
				result.close()
				c.releasePending()
				c.mu.Lock()
				c.uncertain, c.lastRejection = false, kv.Rejection{}
				c.mu.Unlock()
				return Outcome{ResultSize: size}, nil
			}
			status := result.status
			result.close()
			if rejection, ok := clientRejection(status); ok {
				if uncertain, _ := c.uncertainty(); uncertain {
					c.mu.Lock()
					c.lastRejection = rejection
					c.mu.Unlock()
					return Outcome{}, c.failure(CodeUnavailable, errRejectedAfterUncertainty)
				}
				return Outcome{Rejection: rejection}, nil
			}
			lastCause = nil
			switch status {
			case protocol.ClientStatusNotLeader:
				lastCode = CodeNotLeader
				index = (index + 1) % len(c.opts.Addresses)
			case protocol.ClientStatusUnavailable:
				lastCode = CodeUnavailable
				index = (index + 1) % len(c.opts.Addresses)
			case protocol.ClientStatusOverloaded:
				lastCode = CodeOverloaded // Stay on the same node.
			case protocol.ClientStatusOutcomeUnknown:
				c.markUncertain()
				lastCode = CodeOutcomeUnknown
				index = (index + 1) % len(c.opts.Addresses)
			default:
				c.markUncertain()
				return Outcome{}, c.failure(CodeUnavailable, ErrResponseMismatch)
			}
		}
		c.preferred = index
		if attempt+1 < c.opts.MaxAttempts {
			if err := c.waitRetry(call.ctx, c.opts.RetryBackoff); err != nil {
				return Outcome{}, c.failure(CodeUnavailable, c.contextCause(call.ctx, err))
			}
		}
	}
	return Outcome{}, c.failure(lastCode, errors.Join(ErrRetryExhausted, lastCause))
}

// releasePending is call-owner-only, or used by Close after all calls joined.
// It deliberately does not clear uncertainty: memory cleanup is not resolution.
func (c *Client) releasePending() {
	pending := c.pending
	c.pending = nil
	pending.close()
}

func (c *Client) markUncertain() {
	c.mu.Lock()
	c.uncertain = true
	c.mu.Unlock()
}

func (c *Client) uncertainty() (bool, kv.Rejection) {
	if c == nil {
		return false, kv.Rejection{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.uncertain, c.lastRejection
}

func (c *Client) failure(code FailureCode, cause error) *Error {
	uncertain, rejection := c.uncertainty()
	if uncertain {
		code = CodeOutcomeUnknown
	}
	if cause == nil {
		cause = ErrInvalidArgument
	}
	return &Error{Code: code, MayHaveExecuted: uncertain, LastRejection: rejection, Err: cause}
}

func knownFailureCode(err error) FailureCode {
	if errors.Is(err, ErrBusy) || errors.Is(err, resource.ErrExhausted) {
		return CodeOverloaded
	}
	return CodeUnavailable
}

func clientRejection(status protocol.ClientStatus) (kv.Rejection, bool) {
	var code kv.RejectionCode
	switch status {
	case protocol.ClientStatusInvalidArgument:
		code = kv.CodeInvalidArgument
	case protocol.ClientStatusCommandTooLarge:
		code = kv.CodeCommandTooLarge
	case protocol.ClientStatusRequestIDConflict:
		code = kv.CodeRequestIDConflict
	case protocol.ClientStatusStaleRequest:
		code = kv.CodeStaleRequest
	case protocol.ClientStatusOutOfSequence:
		code = kv.CodeOutOfSequence
	case protocol.ClientStatusSessionCapacityExceeded:
		code = kv.CodeSessionCapacityExceeded
	case protocol.ClientStatusResourceLimitExceeded:
		code = kv.CodeResourceLimitExceeded
	default:
		return kv.Rejection{}, false
	}
	return kv.Rejection{Code: code}, true
}

func waitClientRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
