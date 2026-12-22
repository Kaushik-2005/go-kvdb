package transport

import (
	"context"
	"errors"
	"net"
	"reflect"
	"sync"
	"time"

	"go-kvdb/internal/protocol"
)

// ErrInvalidClientResponse identifies a handler's unsupported status, invalid
// result count, or invalid status/result relationship. No response is sent.
var ErrInvalidClientResponse = errors.New("transport: invalid client handler response")

// ClientHandler processes one database command. Both slices are borrowed until
// return and must not be retained. dst has length protocol.MaxClientResultSize.
// Successful completion returns ClientStatusCompleted and the exact result size;
// other supported statuses return zero result bytes. Errors close the connection
// without fabricating a response. Implementations must honor cancellation and
// may be invoked concurrently on different connections. Shutdown waits for every
// handler to return, including cleanup already started when cancellation occurs.
type ClientHandler interface {
	HandleCommand(context.Context, []byte, []byte) (protocol.ClientStatus, int, error)
}

// ClientServer owns a listener, bounded accepted sockets and one sequential
// worker per admitted connection. It borrows its handler and shared budget,
// never closes either, and must not be copied. It performs no automatic replay.
type ClientServer struct {
	noCopy frameNoCopy

	mu          sync.Mutex
	opts        ClientServerOptions
	handler     ClientHandler
	listener    net.Listener
	address     string
	connections map[*endpointConn]struct{}
	work        sync.WaitGroup
	shutdownCtx context.Context
	cancel      context.CancelFunc
	stopping    bool
	done        chan struct{}
	closeErr    error
}

// ListenClient validates options and binds TCP synchronously before returning.
// The accept loop starts on success. Budget initialization and current header
// capacity are checked before binding, without reserving future worker capacity.
// Constructor failure returns nil and retains no owned resources.
func ListenClient(opts ClientServerOptions, handler ClientHandler) (*ClientServer, error) {
	return listenClientWith(opts, handler, net.Listen)
}

func listenClientWith(
	opts ClientServerOptions,
	handler ClientHandler,
	bind func(string, string) (net.Listener, error),
) (*ClientServer, error) {
	if handler == nil || bind == nil {
		return nil, ErrInvalidArgument
	}
	value := reflect.ValueOf(handler)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		if value.IsNil() {
			return nil, ErrInvalidArgument
		}
	}
	prepared, err := prepareClientServerOptions(opts)
	if err != nil {
		return nil, err
	}
	check, err := prepared.Budget.Acquire(protocol.ClientFrameHeaderSize)
	if err != nil {
		return nil, err
	}
	check.Release()
	listener, err := bind("tcp", prepared.ListenAddress)
	if err != nil {
		return nil, err
	}
	if listener == nil {
		return nil, ErrInvalidArgument
	}
	ctx, cancel := context.WithCancel(context.Background())
	server := &ClientServer{
		opts: prepared, handler: handler, listener: listener,
		address:     listener.Addr().String(),
		connections: make(map[*endpointConn]struct{}),
		shutdownCtx: ctx, cancel: cancel, done: make(chan struct{}),
	}
	server.work.Add(1)
	go server.acceptClientConnections()
	return server, nil
}

// Addr returns the bound client address until shutdown begins. This is separate
// from any peer listener. Nil, zero-value and stopping servers reject access.
func (s *ClientServer) Addr() (string, error) {
	if s == nil {
		return "", ErrEndpointClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done == nil || s.stopping {
		return "", ErrEndpointClosed
	}
	return s.address, nil
}

func (s *ClientServer) acceptClientConnections() {
	defer s.work.Done()
	for {
		raw, err := s.listener.Accept()
		if err != nil {
			s.mu.Lock()
			stopping := s.stopping
			s.mu.Unlock()
			if !stopping {
				s.beginClientShutdown(err)
			}
			return
		}
		if !s.registerClientConnection(raw) {
			if err := raw.Close(); err != nil {
				s.beginClientShutdown(err)
			}
		}
	}
}

// Admission and Add share the lock that transitions to stopping, so shutdown
// cannot begin waiting while a new worker is being registered.
func (s *ClientServer) registerClientConnection(raw net.Conn) bool {
	conn := &endpointConn{Conn: raw}
	s.mu.Lock()
	if s.stopping || uint64(len(s.connections)) >= s.opts.MaxConnections {
		s.mu.Unlock()
		return false
	}
	s.connections[conn] = struct{}{}
	s.work.Add(1)
	s.mu.Unlock()
	go s.runClientConnection(conn)
	return true
}

func (s *ClientServer) runClientConnection(conn *endpointConn) {
	defer s.work.Done()
	defer func() {
		s.closeClientConnection(conn)
		s.mu.Lock()
		delete(s.connections, conn)
		s.mu.Unlock()
	}()
	for {
		if s.shutdownCtx.Err() != nil {
			return
		}
		if err := conn.SetReadDeadline(time.Now().Add(s.opts.HeaderTimeout)); err != nil {
			return
		}
		received, err := readClientFrame(conn, s.opts.Budget, protocol.ClientMessageExecuteRequest, func(protocol.ClientHeader) error {
			return conn.SetReadDeadline(time.Now().Add(s.opts.PayloadTimeout))
		})
		if err != nil {
			return
		}
		if err := conn.SetReadDeadline(time.Time{}); err != nil {
			received.Close()
			return
		}
		err = s.respondClient(conn, received)
		received.Close()
		if err != nil {
			return
		}
	}
}

func (s *ClientServer) respondClient(conn net.Conn, received *ReceivedClientFrame) error {
	request, err := received.View()
	if err != nil {
		return err
	}
	correlation := request.CorrelationID
	if err := s.shutdownCtx.Err(); err != nil {
		return err
	}
	capacity := protocol.ClientResponsePrefixSize + protocol.MaxClientResultSize
	lease, err := s.opts.Budget.Acquire(uint64(capacity))
	if err != nil {
		return err
	}
	defer lease.Release()
	response := make([]byte, capacity)
	ctx, cancel := context.WithTimeout(s.shutdownCtx, s.opts.ExecutionTimeout)
	status, count, err := s.handler.HandleCommand(ctx, request.Payload, response[protocol.ClientResponsePrefixSize:capacity:capacity])
	cancel()
	// The handler's final consumer has returned; retain only scalar routing.
	received.Close()
	if err != nil {
		return err
	}
	if count < 0 || count > protocol.MaxClientResultSize {
		return ErrInvalidClientResponse
	}
	if _, err := protocol.EncodeClientResponsePrefix(response[:protocol.ClientResponsePrefixSize], status, uint32(count)); err != nil {
		return errors.Join(ErrInvalidClientResponse, err)
	}
	if err := conn.SetWriteDeadline(time.Now().Add(s.opts.ResponseWriteTimeout)); err != nil {
		return err
	}
	total := protocol.ClientResponsePrefixSize + count
	_, err = WriteClientFrame(conn, s.opts.Budget, protocol.ClientFrame{
		Type: protocol.ClientMessageExecuteResponse, CorrelationID: correlation,
		Payload: response[:total:total],
	})
	return err
}

// Close stops admission, cancels handler contexts, closes all sockets and joins
// the accept loop and handlers. It does not return while a handler still uses
// borrowed buffers. No lifecycle lock covers cancellation, I/O or handler calls.
// Concurrent/repeated callers observe the same preserved cleanup result.
// Nil and zero-value servers close harmlessly.
func (s *ClientServer) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	done := s.done
	s.mu.Unlock()
	if done == nil {
		return nil
	}
	s.beginClientShutdown(nil)
	<-done
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeErr
}

func (s *ClientServer) beginClientShutdown(cause error) {
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return
	}
	s.stopping = true
	s.closeErr = errors.Join(s.closeErr, cause)
	connections := make([]*endpointConn, 0, len(s.connections))
	for conn := range s.connections {
		connections = append(connections, conn)
	}
	s.mu.Unlock()
	// An accept failure can initiate shutdown without waiting on itself.
	go s.finishClientShutdown(connections)
}

func (s *ClientServer) finishClientShutdown(connections []*endpointConn) {
	s.cancel()
	if err := s.listener.Close(); err != nil {
		s.recordClientCloseError(err)
	}
	for _, conn := range connections {
		s.closeClientConnection(conn)
	}
	s.work.Wait()
	s.mu.Lock()
	close(s.done)
	s.mu.Unlock()
}

func (s *ClientServer) closeClientConnection(conn *endpointConn) {
	conn.once.Do(func() {
		if err := conn.Conn.Close(); err != nil {
			s.recordClientCloseError(err)
		}
	})
}

func (s *ClientServer) recordClientCloseError(err error) {
	s.mu.Lock()
	s.closeErr = errors.Join(s.closeErr, err)
	s.mu.Unlock()
}
