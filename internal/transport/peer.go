package transport

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"go-kvdb/internal/protocol"
	"go-kvdb/internal/resource"
)

// outboundPeer configuration is immutable. Mutable fields below are
// protected by gate, except final shutdown cleanup after all calls finish.
type outboundPeer struct {
	config PeerConfig
	gate   sync.Mutex

	conn    *endpointConn
	backoff time.Duration
	retryAt time.Time
}

type peerDialFunc func(context.Context, string, string) (net.Conn, error)

// Echo sends one diagnostic request and validates its complete response.
//
// Admission is nonblocking per peer. Calls to different peers may overlap.
// payload must remain unchanged throughout the call and must not overlap dst.
// Success copies exactly len(payload) bytes and preserves the dst suffix.
// Failure returns zero and leaves dst unchanged.
//
// No automatic RPC replay occurs. Every failure is an ExchangeError.
func (e *Endpoint) Echo(
	ctx context.Context,
	peerID uint64,
	payload []byte,
	dst []byte,
) (int, error) {
	return e.echo(ctx, peerID, payload, dst, nil)
}

// echo permits dial fault injection without exposing a public dial hook.
// An injected dial function must honor its context.
func (e *Endpoint) echo(
	ctx context.Context,
	peerID uint64,
	payload []byte,
	dst []byte,
	dial peerDialFunc,
) (int, error) {
	return e.exchange(ctx, peerID, protocol.MessageEchoRequest,
		protocol.MessageEchoResponse, payload, dst, dial)
}

// Exchange executes one explicitly paired peer RPC without replay. Payload and
// dst are borrowed until return and must not overlap. Failure preserves dst.
// Routing, correlation and canonical payloads are checked before cache reuse.
func (e *Endpoint) Exchange(ctx context.Context, peerID uint64,
	requestType, responseType protocol.MessageType, payload, dst []byte,
) (int, error) {
	return e.exchange(ctx, peerID, requestType, responseType, payload, dst, nil)
}

func (e *Endpoint) exchange(ctx context.Context, peerID uint64,
	requestType, responseType protocol.MessageType, payload, dst []byte,
	dial peerDialFunc,
) (int, error) {
	if ctx == nil {
		return exchangeFailure(ErrInvalidArgument, false)
	}
	if err := ctx.Err(); err != nil {
		return exchangeFailure(err, false)
	}
	if e == nil {
		return exchangeFailure(ErrEndpointClosed, false)
	}

	e.mu.Lock()
	if e.done == nil || e.stopping || e.closed {
		e.mu.Unlock()
		return exchangeFailure(ErrEndpointClosed, false)
	}
	peer, exists := e.outbound[peerID]
	if !exists {
		e.mu.Unlock()
		return exchangeFailure(ErrUnknownPeer, false)
	}
	if len(payload) > protocol.MaxPayloadSize {
		e.mu.Unlock()
		return exchangeFailure(protocol.ErrFrameTooLarge, false)
	}
	responseLength, validationErr := validateExchange(requestType, responseType, payload)
	if validationErr != nil {
		e.mu.Unlock()
		return exchangeFailure(validationErr, false)
	}
	if len(dst) < responseLength {
		e.mu.Unlock()
		return exchangeFailure(io.ErrShortBuffer, false)
	}
	if !peer.gate.TryLock() {
		e.mu.Unlock()
		return exchangeFailure(ErrBusy, false)
	}
	admittedAt := time.Now()
	e.work.Add(1)
	e.mu.Unlock()
	defer e.work.Done()
	defer peer.gate.Unlock()

	callCtx, cancel := context.WithDeadline(ctx, admittedAt.Add(e.opts.ExchangeTimeout))
	defer cancel()
	stopShutdown := afterContext(e.shutdownCtx, cancel)
	defer stopShutdown()
	if err := callContextError(callCtx); err != nil {
		return exchangeFailure(e.exchangeCause(callCtx, err), false)
	}
	if time.Now().Before(peer.retryAt) {
		return exchangeFailure(ErrReconnectBackoff, false)
	}
	correlation, err := e.assignCorrelation()
	if err != nil {
		return exchangeFailure(err, false)
	}

	if peer.conn == nil {
		if dial == nil {
			dialer := &net.Dialer{}
			dial = dialer.DialContext
		}
		dialCtx, cancelDial := context.WithTimeout(callCtx, e.opts.DialTimeout)
		raw, dialErr := dial(dialCtx, "tcp", peer.config.Address)
		dialContextErr := dialCtx.Err()
		cancelDial()
		if dialErr == nil {
			dialErr = dialContextErr
		}
		if dialErr != nil {
			if raw != nil {
				e.closeConnection(&endpointConn{Conn: raw})
			}
			e.noteNetworkFailure(peer)
			return exchangeFailure(
				e.exchangeCause(callCtx, errors.Join(dialErr, dialContextErr)), false,
			)
		}
		if raw == nil {
			return exchangeFailure(ErrInvalidArgument, false)
		}
		owned := &endpointConn{Conn: raw}
		e.mu.Lock()
		if e.stopping {
			e.mu.Unlock()
			e.closeConnection(owned)
			return exchangeFailure(ErrEndpointClosed, false)
		}
		e.outboundConns[owned] = struct{}{}
		peer.conn = owned
		e.mu.Unlock()
	}

	conn := peer.conn
	stopConnectionCancel := afterContext(callCtx, func() {
		// Capture this call's exact connection, never a later cache entry.
		e.closeConnection(conn)
	})
	defer stopConnectionCancel()
	deadline, _ := callCtx.Deadline()
	err = conn.SetDeadline(deadline)
	tracked := &attemptWriter{writer: conn}
	var received *ReceivedFrame
	var response protocol.Frame
	if err == nil {
		_, err = WriteFrame(tracked, e.opts.Budget, protocol.Frame{
			Type: requestType, CorrelationID: correlation,
			SenderID: e.opts.LocalID, RecipientID: peerID, Payload: payload,
		})
	}
	if err == nil {
		received, err = readFrame(conn, e.opts.Budget, func(header protocol.Header) error {
			if header.Type != responseType ||
				header.CorrelationID != correlation ||
				header.SenderID != peerID || header.RecipientID != e.opts.LocalID ||
				header.TotalLength != uint32(protocol.FrameHeaderSize+responseLength) {
				return ErrResponseMismatch
			}
			return nil
		})
		if received != nil {
			defer received.Close()
		}
	}
	if err == nil {
		response, err = received.View()
		if err == nil {
			if requestType == protocol.MessageEchoRequest {
				if !bytes.Equal(response.Payload, payload) {
					err = ErrResponseMismatch
				}
			} else {
				err = validateRaftPayload(response.Type, response.Payload)
			}
		}
	}

	// Join any already-started cancellation callback before cache reuse.
	stopConnectionCancel()
	if contextErr := callContextError(callCtx); contextErr != nil {
		err = errors.Join(err, contextErr)
	}
	retainOnFailure := err != nil && !tracked.attempted &&
		callContextError(callCtx) == nil &&
		(errors.Is(err, resource.ErrExhausted) || errors.Is(err, resource.ErrInvalidLimits))
	if err == nil || retainOnFailure {
		if clearErr := conn.SetDeadline(time.Time{}); clearErr != nil {
			err = errors.Join(err, clearErr)
			retainOnFailure = false
		}
	}
	if err == nil {
		// Establish completion relative to shutdown before copying.
		// Close still waits for this admitted call to return.
		e.mu.Lock()
		stopping := e.stopping
		e.mu.Unlock()
		if stopping {
			err = ErrEndpointClosed
		}
	}
	if err != nil {
		if !retainOnFailure {
			e.discardOutbound(peer)
			e.noteNetworkFailure(peer)
		}
		return exchangeFailure(e.exchangeCause(callCtx, err), tracked.attempted)
	}
	peer.backoff = 0
	peer.retryAt = time.Time{}
	copy(dst, response.Payload)
	return len(response.Payload), nil
}

func (e *Endpoint) assignCorrelation() (uint64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stopping {
		return 0, ErrEndpointClosed
	}
	if e.lastCorrelation == ^uint64(0) {
		return 0, ErrCorrelationExhausted
	}
	e.lastCorrelation++
	return e.lastCorrelation, nil
}

func (e *Endpoint) discardOutbound(peer *outboundPeer) {
	conn := peer.conn
	if conn == nil {
		return
	}
	e.closeConnection(conn)
	e.mu.Lock()
	delete(e.outboundConns, conn)
	e.mu.Unlock()
	peer.conn = nil
}

func (e *Endpoint) exchangeCause(ctx context.Context, cause error) error {
	cause = errors.Join(cause, callContextError(ctx))
	e.mu.Lock()
	stopping := e.stopping
	e.mu.Unlock()
	if stopping {
		cause = errors.Join(cause, ErrEndpointClosed)
	}
	return cause
}

// The caller owns peer.gate. Classify failures against the lifecycle
// transition, which precedes cancellation of shutdownCtx.
func (e *Endpoint) noteNetworkFailure(peer *outboundPeer) {
	e.mu.Lock()
	stopping := e.stopping
	e.mu.Unlock()
	if !stopping {
		peer.networkFailure(e.opts, time.Now())
	}
}

func callContextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

func (p *outboundPeer) networkFailure(opts Options, now time.Time) {
	switch {
	case p.backoff == 0:
		p.backoff = opts.ReconnectInitialBackoff
	case p.backoff > opts.ReconnectMaxBackoff/2:
		p.backoff = opts.ReconnectMaxBackoff
	default:
		p.backoff *= 2
	}
	if p.backoff > opts.ReconnectMaxBackoff {
		p.backoff = opts.ReconnectMaxBackoff
	}
	p.retryAt = now.Add(p.backoff)
}

func exchangeFailure(cause error, uncertain bool) (int, error) {
	return 0, &ExchangeError{MayHaveReachedPeer: uncertain, Err: cause}
}

// afterContext returns an idempotent stop-and-wait operation.
// It waits only if its callback has already started.
func afterContext(ctx context.Context, callback func()) func() {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		callback()
	})
	var once sync.Once
	return func() {
		once.Do(func() {
			if !stop() {
				<-done
			}
		})
	}
}

type attemptWriter struct {
	writer    io.Writer
	attempted bool
}

func (w *attemptWriter) Write(src []byte) (int, error) {
	w.attempted = true
	return w.writer.Write(src)
}
