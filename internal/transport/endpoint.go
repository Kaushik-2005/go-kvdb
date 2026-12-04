package transport

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"go-kvdb/internal/protocol"
)

// Endpoint owns its listener, inbound workers, and outbound peer connections.
//
// Endpoint must not be copied. Its budget is borrowed. Closing releases
// only endpoint-owned resources, leaving other budget owners unaffected.
type Endpoint struct {
	noCopy frameNoCopy
	mu     sync.Mutex

	opts     Options
	peers    map[uint64]PeerConfig
	listener net.Listener
	address  string

	shutdownCtx context.Context
	cancel      context.CancelFunc

	inbound map[*endpointConn]struct{}
	work    sync.WaitGroup

	outbound        map[uint64]*outboundPeer
	outboundConns   map[*endpointConn]struct{}
	lastCorrelation uint64

	stopping bool
	closed   bool
	done     chan struct{}
	closeErr error

	// Immutable after construction; nil retains the Echo-only policy.
	handler RequestHandler
}

// endpointConn prevents concurrent cleanup paths from closing a socket twice.
type endpointConn struct {
	net.Conn
	once sync.Once
}

// Listen validates configuration and binds before starting the accept loop.
//
// No caller-owned listener is consumed. Constructor failure returns nil.
// Budget checks establish current availability, not a permanent reservation
// for future connections.
func Listen(opts Options) (*Endpoint, error) {
	return listenWith(opts, net.Listen)
}

// listenWith is a narrow constructor boundary for listener fault tests.
func listenWith(
	opts Options,
	bind func(string, string) (net.Listener, error),
) (*Endpoint, error) {
	return listenWithHandler(opts, bind, nil)
}

func listenWithHandler(opts Options, bind func(string, string) (net.Listener, error), handler RequestHandler) (*Endpoint, error) {
	if bind == nil {
		return nil, ErrInvalidArgument
	}
	prepared, err := prepareOptions(opts)
	if err != nil {
		return nil, err
	}

	// Workers reserve their own buffers later. This checks the accounting
	// domain and current header capacity before opening a listener.
	check, err := prepared.Budget.Acquire(protocol.FrameHeaderSize)
	if err != nil {
		return nil, err
	}
	check.Release()

	listener, err := bind("tcp", prepared.ListenAddress)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	e := &Endpoint{
		handler:       handler,
		opts:          prepared,
		peers:         make(map[uint64]PeerConfig, len(prepared.Peers)),
		listener:      listener,
		address:       listener.Addr().String(),
		shutdownCtx:   ctx,
		cancel:        cancel,
		inbound:       make(map[*endpointConn]struct{}),
		done:          make(chan struct{}),
		outbound:      make(map[uint64]*outboundPeer, len(prepared.Peers)),
		outboundConns: make(map[*endpointConn]struct{}),
	}
	for _, peer := range prepared.Peers {
		e.peers[peer.NodeID] = peer
		e.outbound[peer.NodeID] = &outboundPeer{config: peer}
	}
	e.work.Add(1)
	go e.acceptLoop()
	return e, nil
}

// Addr returns the bound listener address while the endpoint is operational.
func (e *Endpoint) Addr() (string, error) {
	if e == nil {
		return "", ErrEndpointClosed
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.done == nil || e.stopping || e.closed {
		return "", ErrEndpointClosed
	}
	return e.address, nil
}

func (e *Endpoint) acceptLoop() {
	defer e.work.Done()
	for {
		raw, err := e.listener.Accept()
		if err != nil {
			e.mu.Lock()
			stopping := e.stopping
			e.mu.Unlock()
			if !stopping {
				// Wait asynchronously so the accept loop can unregister.
				e.beginShutdown(err)
			}
			return
		}
		if !e.registerInbound(raw) {
			if err := raw.Close(); err != nil {
				e.beginShutdown(err)
			}
		}
	}
}

// registerInbound transfers raw ownership only on success.
func (e *Endpoint) registerInbound(raw net.Conn) bool {
	conn := &endpointConn{Conn: raw}
	e.mu.Lock()
	if e.stopping || uint64(len(e.inbound)) >= e.opts.MaxInboundConnections {
		e.mu.Unlock()
		return false
	}
	e.inbound[conn] = struct{}{}
	e.work.Add(1)
	e.mu.Unlock()
	go e.runInbound(conn)
	return true
}

func (e *Endpoint) runInbound(conn *endpointConn) {
	defer e.work.Done()
	defer func() {
		e.closeConnection(conn)
		e.mu.Lock()
		delete(e.inbound, conn)
		e.mu.Unlock()
	}()

	var sender uint64
	for {
		select {
		case <-e.shutdownCtx.Done():
			return
		default:
		}
		if err := conn.SetReadDeadline(time.Now().Add(e.opts.HeaderTimeout)); err != nil {
			return
		}
		received, err := readFrame(conn, e.opts.Budget, func(header protocol.Header) error {
			if header.Type != protocol.MessageEchoRequest &&
				(e.handler == nil || (header.Type != protocol.MessageRequestVote &&
					header.Type != protocol.MessageHeartbeatRequest)) {
				return ErrUnexpectedMessage
			}
			if header.RecipientID != e.opts.LocalID {
				return ErrPeerIdentityMismatch
			}
			if _, exists := e.peers[header.SenderID]; !exists {
				return ErrPeerIdentityMismatch
			}
			if sender != 0 && sender != header.SenderID {
				return ErrPeerIdentityMismatch
			}
			sender = header.SenderID
			return conn.SetReadDeadline(time.Now().Add(e.opts.PayloadTimeout))
		})
		if err != nil {
			return
		}
		err = e.respondRequest(conn, received)
		received.Close()
		if err != nil {
			return
		}
	}
}

func (e *Endpoint) respondEcho(conn net.Conn, received *ReceivedFrame) error {
	request, err := received.View()
	if err != nil {
		return err
	}
	if err := conn.SetWriteDeadline(time.Now().Add(e.opts.ResponseWriteTimeout)); err != nil {
		return err
	}
	_, err = WriteFrame(conn, e.opts.Budget, protocol.Frame{
		Type:          protocol.MessageEchoResponse,
		CorrelationID: request.CorrelationID,
		SenderID:      e.opts.LocalID,
		RecipientID:   request.SenderID,
		Payload:       request.Payload,
	})
	return err
}

// Close stops admission, interrupts socket I/O, and waits for all workers.
// Concurrent callers observe the same completed cleanup result.
// It is harmless on nil or zero-value endpoints.
func (e *Endpoint) Close() error {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	done := e.done
	e.mu.Unlock()
	if done == nil {
		return nil
	}
	e.beginShutdown(nil)
	<-done
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.closeErr
}

func (e *Endpoint) beginShutdown(cause error) {
	e.mu.Lock()
	if e.stopping {
		e.mu.Unlock()
		return
	}
	e.stopping = true
	e.closeErr = errors.Join(e.closeErr, cause)
	connections := make([]*endpointConn, 0, len(e.inbound)+len(e.outboundConns))
	for conn := range e.inbound {
		connections = append(connections, conn)
	}
	for conn := range e.outboundConns {
		connections = append(connections, conn)
	}
	e.mu.Unlock()
	go e.finishShutdown(connections)
}

func (e *Endpoint) finishShutdown(connections []*endpointConn) {
	e.cancel()
	if err := e.listener.Close(); err != nil {
		e.recordCloseError(err)
	}
	for _, conn := range connections {
		e.closeConnection(conn)
	}
	e.work.Wait()
	e.mu.Lock()
	clear(e.outboundConns)
	for _, peer := range e.outbound {
		// All admitted calls have released peer ownership before Done.
		peer.conn = nil
	}
	e.closed = true
	close(e.done)
	e.mu.Unlock()
}

func (e *Endpoint) closeConnection(conn *endpointConn) {
	conn.once.Do(func() {
		if err := conn.Conn.Close(); err != nil {
			e.recordCloseError(err)
		}
	})
}

func (e *Endpoint) recordCloseError(err error) {
	e.mu.Lock()
	e.closeErr = errors.Join(e.closeErr, err)
	e.mu.Unlock()
}
