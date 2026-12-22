package client

import (
	"context"
	"errors"
	"io"
	"time"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/protocol"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/transport"
)

var errConnectionCleanup = errors.New("client: connection cleanup failed")

// attemptResult owns received storage. result is borrowed until close and must
// be consumed before ending the call. Noncompleted statuses carry no result.
type attemptResult struct {
	noCopy   clientNoCopy
	status   protocol.ClientStatus
	result   []byte
	received *transport.ReceivedClientFrame
}

func (r *attemptResult) close() {
	if r == nil {
		return
	}
	r.result = nil
	r.received.Close()
	r.received = nil
}

// attemptFailure classifies this attempt only. The retry layer must accumulate
// uncertainty across attempts and across calls resolving the same command.
type attemptFailure struct {
	Err             error
	MayHaveExecuted bool
	Retryable       bool
}

func (e *attemptFailure) Error() string {
	if e == nil || e.Err == nil {
		return "client: attempt failed"
	}
	return e.Err.Error()
}
func (e *attemptFailure) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// singleAttempt borrows a stable canonical command and never replays it.
// The call retains admission through all cancellation and cache cleanup.
func (call *clientCall) singleAttempt(index int, command []byte) (*attemptResult, error) {
	if call == nil || call.ended || call.client == nil {
		return nil, &attemptFailure{Err: ErrInvalidArgument}
	}
	c := call.client
	if index < 0 || index >= len(c.opts.Addresses) {
		return nil, &attemptFailure{Err: ErrInvalidArgument}
	}
	decoded, rejection := kv.DecodeCommandView(command)
	if rejection.Code != "" {
		return nil, &attemptFailure{Err: ErrInvalidArgument}
	}
	ctx, cancel := context.WithTimeout(call.ctx, c.opts.AttemptTimeout)
	defer cancel()
	if err := c.contextCause(ctx, nil); err != nil {
		return nil, call.attemptFailure(err, false)
	}
	correlation, err := c.assignCorrelation()
	if err != nil {
		return nil, call.attemptFailure(err, false)
	}
	conn, err := call.connectionFor(ctx, index)
	if err != nil {
		return nil, call.attemptFailure(c.contextCause(ctx, err), false)
	}
	stopCancel := afterClientContext(ctx, func() { c.closeConnection(conn) })
	defer stopCancel()
	deadline, _ := ctx.Deadline()
	err = conn.SetDeadline(deadline)
	tracked := &clientAttemptWriter{writer: conn}
	var received *transport.ReceivedClientFrame
	var response protocol.ClientResponsePayload
	if err == nil {
		_, err = transport.WriteClientFrame(tracked, c.opts.Budget, protocol.ClientFrame{
			Type: protocol.ClientMessageExecuteRequest, CorrelationID: correlation, Payload: command,
		})
	}
	if err == nil {
		received, err = transport.ReadClientFrame(conn, c.opts.Budget, protocol.ClientMessageExecuteResponse)
		if errors.Is(err, transport.ErrUnexpectedMessage) {
			err = errors.Join(ErrResponseMismatch, err)
		}
	}
	if err == nil {
		var frame protocol.ClientFrame
		frame, err = received.View()
		if err == nil && frame.CorrelationID != correlation {
			err = ErrResponseMismatch
		}
		if err == nil {
			response, err = protocol.DecodeClientResponsePayloadView(frame.Payload)
			if err != nil {
				err = errors.Join(ErrResponseMismatch, err)
			}
		}
		if err == nil && response.Status == protocol.ClientStatusCompleted {
			result, decodeErr := kv.DecodeResultView(response.Result)
			if decodeErr != nil || result.Operation != decoded.Operation {
				err = errors.Join(ErrResponseMismatch, decodeErr)
			}
		}
	}
	stopCancel()
	err = c.contextCause(ctx, err)
	if err == nil {
		err = conn.SetDeadline(time.Time{})
	}
	if err == nil {
		err = c.contextCause(ctx, nil)
	}
	if err != nil {
		if received != nil {
			received.Close()
		}
		err = errors.Join(err, c.discardConnection(conn))
		return nil, call.attemptFailure(err, tracked.attempted)
	}
	return &attemptResult{status: response.Status, result: response.Result, received: received}, nil
}

func (call *clientCall) connectionFor(ctx context.Context, index int) (*clientConn, error) {
	c := call.client
	c.mu.Lock()
	if c.stopping {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	if c.conn != nil && c.connIndex == index {
		conn := c.conn
		c.mu.Unlock()
		return conn, nil
	}
	old := c.conn
	c.conn = nil
	c.mu.Unlock()
	if err := c.closeConnection(old); err != nil {
		return nil, errors.Join(errConnectionCleanup, err)
	}
	dialCtx, cancel := context.WithTimeout(ctx, c.opts.DialTimeout)
	raw, err := c.dial(dialCtx, "tcp", c.opts.Addresses[index])
	err = errors.Join(err, clientContextError(dialCtx))
	cancel()
	if err != nil {
		if raw != nil {
			err = errors.Join(err, c.closeConnection(&clientConn{Conn: raw}))
		}
		return nil, err
	}
	if raw == nil {
		return nil, ErrInvalidArgument
	}
	owned := &clientConn{Conn: raw}
	c.mu.Lock()
	if c.stopping || clientContextError(ctx) != nil {
		c.mu.Unlock()
		cause := c.contextCause(ctx, nil)
		return nil, errors.Join(cause, c.closeConnection(owned))
	}
	c.conn, c.connIndex = owned, index
	c.mu.Unlock()
	return owned, nil
}

func (call *clientCall) attemptFailure(err error, attempted bool) *attemptFailure {
	retryable := true
	for _, local := range []error{
		ErrInvalidArgument, ErrClosed, ErrCorrelationExhausted, ErrResponseMismatch, errConnectionCleanup,
		resource.ErrExhausted, resource.ErrInvalidLimits, resource.ErrInvalidReservation,
		protocol.ErrInvalidEncoding, protocol.ErrUnsupportedVersion, protocol.ErrUnsupportedType, protocol.ErrFrameTooLarge,
		transport.ErrInvalidArgument, transport.ErrInvalidWriteCount, transport.ErrUnexpectedMessage, transport.ErrFrameClosed,
	} {
		if errors.Is(err, local) {
			retryable = false
			break
		}
	}
	if call.client.contextCause(call.ctx, nil) != nil {
		retryable = false
	}
	return &attemptFailure{Err: err, MayHaveExecuted: attempted, Retryable: retryable}
}

type clientAttemptWriter struct {
	writer    io.Writer
	attempted bool
}

func (w *clientAttemptWriter) Write(p []byte) (int, error) {
	w.attempted = true
	return w.writer.Write(p)
}
