package transport

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go-kvdb/internal/protocol"
)

func TestEndpointUnexpectedAcceptFailureStopsWorkers(t *testing.T) {
	opts := validOptionsForTest(t)
	unrelated, err := opts.Budget.Acquire(7)
	if err != nil {
		t.Fatal(err)
	}
	defer unrelated.Release()
	listener := newFaultEndpointListener(nil)
	endpoint, err := listenWith(opts, func(string, string) (net.Listener, error) {
		return listener, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer endpoint.Close()
	server, client := net.Pipe()
	defer client.Close()
	conn := &closeErrorEndpointConn{Conn: server}
	if !endpoint.registerInbound(conn) {
		server.Close()
		t.Fatal("inbound registration rejected")
	}
	failure := errors.New("injected accept failure")
	listener.fail <- failure
	waitPeerSignal(t, endpoint.done, "shutdown after accept failure")
	if err := endpoint.Close(); !errors.Is(err, failure) {
		t.Fatalf("accept failure not retained: %v", err)
	}
	if listener.closes.Load() != 1 || conn.closes.Load() != 1 {
		t.Fatal("listener or registered socket was not closed exactly once")
	}
	if _, err := endpoint.Addr(); !errors.Is(err, ErrEndpointClosed) {
		t.Fatal("failed endpoint still exposes an operational address")
	}
	n, err := endpoint.Echo(context.Background(), 2, nil, nil)
	assertExchangeFailure(t, n, err, ErrEndpointClosed, false)
	endpoint.mu.Lock()
	inbound := len(endpoint.inbound)
	outbound := len(endpoint.outboundConns)
	endpoint.mu.Unlock()
	if inbound != 0 || outbound != 0 {
		t.Fatal("failed endpoint retained registered connections")
	}
	assertFrameBudget(t, opts.Budget, 7, 1)
	unrelated.Release()
	assertFrameBudget(t, opts.Budget, 0, 0)
}

func TestEndpointConcurrentClosePreservesCleanupErrors(t *testing.T) {
	opts := validOptionsForTest(t)
	listenerFailure := errors.New("injected listener close failure")
	socketFailure := errors.New("injected socket close failure")
	listener := newFaultEndpointListener(listenerFailure)
	endpoint, err := listenWith(opts, func(string, string) (net.Listener, error) {
		return listener, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer endpoint.Close()
	server, client := net.Pipe()
	defer client.Close()
	conn := &closeErrorEndpointConn{Conn: server, err: socketFailure}
	if !endpoint.registerInbound(conn) {
		server.Close()
		t.Fatal("inbound registration rejected")
	}
	const callers = 8
	start := make(chan struct{})
	results := make(chan error, callers)
	for i := 0; i < callers; i++ {
		go func() {
			<-start
			results <- endpoint.Close()
		}()
	}
	close(start)
	var first error
	for i := 0; i < callers; i++ {
		select {
		case err := <-results:
			if !errors.Is(err, listenerFailure) || !errors.Is(err, socketFailure) {
				t.Fatalf("cleanup errors were not aggregated: %v", err)
			}
			if i == 0 {
				first = err
			} else if err != first {
				t.Fatal("concurrent Close calls returned different results")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("concurrent shutdown did not finish")
		}
	}
	if err := endpoint.Close(); err != first {
		t.Fatal("repeated Close did not preserve the shutdown result")
	}
	if listener.closes.Load() != 1 || conn.closes.Load() != 1 {
		t.Fatal("cleanup retried raw listener or socket closure")
	}
	waitInboundCount(t, endpoint, 0)
	assertFrameBudget(t, opts.Budget, 0, 0)
}

func TestEndpointAcceptAndListenerCloseErrorsAreBothRetained(t *testing.T) {
	opts := validOptionsForTest(t)
	acceptFailure := errors.New("injected accept failure")
	closeFailure := errors.New("injected listener close failure")
	listener := newFaultEndpointListener(closeFailure)
	endpoint, err := listenWith(opts, func(string, string) (net.Listener, error) {
		return listener, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer endpoint.Close()
	listener.fail <- acceptFailure
	waitPeerSignal(t, endpoint.done, "failed-listener shutdown")
	err = endpoint.Close()
	if !errors.Is(err, acceptFailure) || !errors.Is(err, closeFailure) {
		t.Fatalf("primary or cleanup error concealed: %v", err)
	}
	if listener.closes.Load() != 1 {
		t.Fatal("listener close was attempted more than once")
	}
	assertFrameBudget(t, opts.Budget, 0, 0)
}

func TestEndpointResponseWriteTimeoutReleasesRequest(t *testing.T) {
	opts := validOptionsForTest(t)
	opts.ResponseWriteTimeout = 100 * time.Millisecond
	endpoint := startEndpointForTest(t, opts)
	server, client := net.Pipe()
	defer client.Close()
	conn := &writeTimeoutEndpointConn{
		Conn: server, deadlines: make(chan time.Time, 1), writes: make(chan error, 1),
	}
	if !endpoint.registerInbound(conn) {
		server.Close()
		t.Fatal("inbound registration rejected")
	}
	if err := client.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	payload := []byte{0, 0xff, 1}
	request := protocol.Frame{
		Type: protocol.MessageEchoRequest, CorrelationID: 42,
		SenderID: 2, RecipientID: 1, Payload: payload,
	}
	wire := make([]byte, protocol.FrameHeaderSize+len(payload))
	if _, err := protocol.EncodeFrame(wire, request); err != nil {
		t.Fatal(err)
	}
	if n, err := client.Write(wire); err != nil || n != len(wire) {
		t.Fatalf("request write n=%d error=%v", n, err)
	}
	select {
	case deadline := <-conn.deadlines:
		if deadline.IsZero() {
			t.Fatal("response write has no deadline")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("response write deadline was not established")
	}
	// No response read: net.Pipe leaves the worker's write blocked.
	select {
	case err := <-conn.writes:
		var networkError net.Error
		if !errors.As(err, &networkError) || !networkError.Timeout() {
			t.Fatalf("expected response-write timeout, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("response writing did not time out")
	}
	waitInboundCount(t, endpoint, 0)
	if conn.closes.Load() != 1 {
		t.Fatal("timed-out inbound connection was not closed exactly once")
	}
	assertFrameBudget(t, opts.Budget, 0, 0)
	// One slow client must not stop the endpoint.
	address, err := endpoint.Addr()
	if err != nil || address == "" {
		t.Fatalf("endpoint stopped after one slow client: %v", err)
	}
	healthy := dialEndpointForTest(t, endpoint)
	clientBudget := frameBudget(t, 1024, 4)
	if _, err := WriteFrame(healthy, clientBudget, request); err != nil {
		t.Fatal(err)
	}
	reply, err := ReadFrame(healthy, clientBudget)
	if err != nil {
		t.Fatal(err)
	}
	view, err := reply.View()
	if err != nil || view.Type != protocol.MessageEchoResponse ||
		view.CorrelationID != 42 || view.SenderID != 1 || view.RecipientID != 2 ||
		!bytes.Equal(view.Payload, payload) {
		reply.Close()
		t.Fatalf("healthy response=%+v error=%v", view, err)
	}
	reply.Close()
	if err := endpoint.Close(); err != nil {
		t.Fatal(err)
	}
	assertFrameBudget(t, opts.Budget, 0, 0)
	assertFrameBudget(t, clientBudget, 0, 0)
}

// Close always unblocks Accept, even when reporting an injected error.
type faultEndpointListener struct {
	fail     chan error
	closed   chan struct{}
	closeErr error

	once   sync.Once
	closes atomic.Int32
}

func newFaultEndpointListener(closeErr error) *faultEndpointListener {
	return &faultEndpointListener{
		fail: make(chan error, 1), closed: make(chan struct{}), closeErr: closeErr,
	}
}

func (l *faultEndpointListener) Accept() (net.Conn, error) {
	select {
	case err := <-l.fail:
		return nil, err
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *faultEndpointListener) Close() error {
	l.closes.Add(1)
	l.once.Do(func() { close(l.closed) })
	return l.closeErr
}

func (l *faultEndpointListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9001}
}

// Release the real socket before reporting an injected close error.
type closeErrorEndpointConn struct {
	net.Conn
	err    error
	closes atomic.Int32
}

func (c *closeErrorEndpointConn) Close() error {
	c.closes.Add(1)
	return errors.Join(c.Conn.Close(), c.err)
}

type writeTimeoutEndpointConn struct {
	net.Conn
	deadlines chan time.Time
	writes    chan error
	closes    atomic.Int32
}

func (c *writeTimeoutEndpointConn) SetWriteDeadline(deadline time.Time) error {
	err := c.Conn.SetWriteDeadline(deadline)
	select {
	case c.deadlines <- deadline:
	default:
	}
	return err
}

func (c *writeTimeoutEndpointConn) Write(src []byte) (int, error) {
	n, err := c.Conn.Write(src)
	select {
	case c.writes <- err:
	default:
	}
	return n, err
}

func (c *writeTimeoutEndpointConn) Close() error {
	c.closes.Add(1)
	return c.Conn.Close()
}
