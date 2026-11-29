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
	"go-kvdb/internal/resource"
)

type peerCallResult struct {
	n   int
	err error
}

func TestEchoDifferentPeersProceedConcurrently(t *testing.T) {
	opts := validOptionsForTest(t)
	opts.Peers = append(opts.Peers, PeerConfig{
		NodeID: 3, Address: "127.0.0.1:9003",
	})
	local := startEndpointForTest(t, opts)
	client2, server2 := net.Pipe()
	client3, server3 := net.Pipe()
	arrived := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	script2 := startPeerScript(t, server2, 1, func(int) {
		close(arrived)
		<-release
	})
	script3 := startPeerScript(t, server3, 1, nil)
	firstResult := make(chan peerCallResult, 1)
	firstDst := make([]byte, 1)
	go func() {
		n, err := local.echo(context.Background(), 2, []byte{2}, firstDst,
			func(context.Context, string, string) (net.Conn, error) {
				return client2, nil
			})
		firstResult <- peerCallResult{n, err}
	}()
	waitPeerSignal(t, arrived, "first peer request")
	n, err := local.Echo(context.Background(), 2, nil, nil)
	assertExchangeFailure(t, n, err, ErrBusy, false)
	// Peer 2 stays blocked while peer 3 completes independently.
	dst := []byte{0xcc, 0xcc}
	n, err = local.echo(context.Background(), 3, []byte{3}, dst,
		func(context.Context, string, string) (net.Conn, error) {
			return client3, nil
		})
	if err != nil || n != 1 || !bytes.Equal(dst, []byte{3, 0xcc}) {
		t.Fatalf("different-peer call: n=%d dst=%x error=%v", n, dst, err)
	}
	unblock()
	result := awaitPeerCall(t, firstResult)
	if result.err != nil || result.n != 1 || firstDst[0] != 2 {
		t.Fatalf("first call: %+v dst=%x", result, firstDst)
	}
	awaitPeerScript(t, script2)
	awaitPeerScript(t, script3)
	if err := local.Close(); err != nil {
		t.Fatal(err)
	}
	assertFrameBudget(t, opts.Budget, 0, 0)
}

func TestEchoWaitsForCancellationCallbackBeforeReleasingPeer(t *testing.T) {
	local := startEndpointForTest(t, validOptionsForTest(t))
	client, server := net.Pipe()
	defer server.Close()
	closeEntered := make(chan struct{})
	allowClose := make(chan struct{})
	unblockClose := sync.OnceFunc(func() { close(allowClose) })
	defer unblockClose()
	oldConn := &faultPeerConn{
		Conn: client, closeEntered: closeEntered, closeRelease: allowClose,
	}
	requestRead := make(chan struct{})
	serverDone := make(chan struct{})
	serverBudget := frameBudget(t, 1024, 4)
	go func() {
		defer close(serverDone)
		request, err := ReadFrame(server, serverBudget)
		if err == nil {
			request.Close()
		}
		close(requestRead)
		// Cancellation closes the client; no response is sent.
		var scratch [1]byte
		_, _ = server.Read(scratch[:])
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resultChannel := make(chan peerCallResult, 1)
	firstDst := []byte{0xcc}
	go func() {
		n, err := local.echo(ctx, 2, []byte{1}, firstDst,
			func(context.Context, string, string) (net.Conn, error) {
				return oldConn, nil
			})
		resultChannel <- peerCallResult{n, err}
	}()
	waitPeerSignal(t, requestRead, "request before cancellation")
	cancel()
	waitPeerSignal(t, closeEntered, "cancellation callback close")
	// The socket is closed, but the cancellation callback is held open.
	n, err := local.Echo(context.Background(), 2, nil, nil)
	assertExchangeFailure(t, n, err, ErrBusy, false)
	select {
	case result := <-resultChannel:
		t.Fatalf("call returned before its cancellation callback: %+v", result)
	default:
	}
	unblockClose()
	result := awaitPeerCall(t, resultChannel)
	assertExchangeFailure(t, result.n, result.err, context.Canceled, true)
	if firstDst[0] != 0xcc || oldConn.closes.Load() != 1 {
		t.Fatal("canceled call changed destination or closed twice")
	}
	waitPeerSignal(t, serverDone, "canceled scripted peer")
	assertFrameBudget(t, serverBudget, 0, 0)
	// Simulate elapsed backoff without sleeping.
	peer := local.outbound[2]
	peer.gate.Lock()
	peer.retryAt = time.Time{}
	peer.gate.Unlock()
	nextClient, nextServer := net.Pipe()
	nextConn := &faultPeerConn{Conn: nextClient}
	script := startPeerScript(t, nextServer, 1, nil)
	dst := make([]byte, 1)
	n, err = local.echo(context.Background(), 2, []byte{9}, dst,
		func(context.Context, string, string) (net.Conn, error) {
			return nextConn, nil
		})
	if err != nil || n != 1 || dst[0] != 9 {
		t.Fatalf("replacement call: n=%d error=%v", n, err)
	}
	if nextConn.closes.Load() != 0 {
		t.Fatal("old cancellation affected the replacement connection")
	}
	awaitPeerScript(t, script)
	if err := local.Close(); err != nil {
		t.Fatal(err)
	}
	if nextConn.closes.Load() != 1 {
		t.Fatal("replacement socket cleanup was not exactly once")
	}
	assertFrameBudget(t, local.opts.Budget, 0, 0)
}

func TestEchoDeadlineClearFailure(t *testing.T) {
	for _, mode := range []string{"after response", "before write"} {
		t.Run(mode, func(t *testing.T) {
			opts := validOptionsForTest(t)
			local := startEndpointForTest(t, opts)
			client, server := net.Pipe()
			defer server.Close()
			failure := errors.New("injected deadline-clear failure")
			conn := &faultPeerConn{Conn: client, clearErr: failure}
			var occupied *resource.Reservation
			var script <-chan error
			if mode == "before write" {
				var err error
				occupied, err = opts.Budget.Acquire(1 << 20)
				if err != nil {
					t.Fatal(err)
				}
				defer occupied.Release()
			} else {
				script = startPeerScript(t, server, 1, nil)
			}
			dst := []byte{0xcc, 0xcc}
			n, err := local.echo(context.Background(), 2, []byte{1}, dst,
				func(context.Context, string, string) (net.Conn, error) {
					return conn, nil
				})
			uncertain := mode == "after response"
			assertExchangeFailure(t, n, err, failure, uncertain)
			if mode == "before write" && !errors.Is(err, resource.ErrExhausted) {
				t.Fatal("deadline-clear failure concealed budget failure")
			}
			if !bytes.Equal(dst, []byte{0xcc, 0xcc}) {
				t.Fatal("failed deadline clearing changed destination")
			}
			if local.outbound[2].conn != nil ||
				local.outbound[2].backoff == 0 || conn.closes.Load() != 1 {
				t.Fatal("failed deadline clearing did not invalidate connection")
			}
			if script != nil {
				awaitPeerScript(t, script)
			}
			occupied.Release()
			if err := local.Close(); err != nil {
				t.Fatal(err)
			}
			assertFrameBudget(t, opts.Budget, 0, 0)
		})
	}
}

func TestEchoReconnectResetsBackoffAndReusesConnection(t *testing.T) {
	local := startEndpointForTest(t, validOptionsForTest(t))
	client, server := net.Pipe()
	conn := &faultPeerConn{Conn: client}
	script := startPeerScript(t, server, 2, nil)
	var attempts atomic.Int32
	failure := errors.New("first dial failed")
	dial := func(context.Context, string, string) (net.Conn, error) {
		if attempts.Add(1) == 1 {
			return nil, failure
		}
		return conn, nil
	}
	n, err := local.echo(context.Background(), 2, nil, nil, dial)
	assertExchangeFailure(t, n, err, failure, false)
	n, err = local.echo(context.Background(), 2, nil, nil, dial)
	assertExchangeFailure(t, n, err, ErrReconnectBackoff, false)
	if attempts.Load() != 1 {
		t.Fatal("backoff performed an automatic retry")
	}
	peer := local.outbound[2]
	peer.gate.Lock()
	peer.retryAt = time.Time{}
	peer.gate.Unlock()
	for _, value := range []byte{4, 5} {
		dst := make([]byte, 1)
		n, err := local.echo(context.Background(), 2, []byte{value}, dst, dial)
		if err != nil || n != 1 || dst[0] != value {
			t.Fatalf("reconnected exchange: n=%d error=%v", n, err)
		}
	}
	if attempts.Load() != 2 || local.lastCorrelation != 3 {
		t.Fatal("unexpected dial count or correlation consumption")
	}
	if peer.backoff != 0 || !peer.retryAt.IsZero() {
		t.Fatal("successful exchange did not reset backoff")
	}
	awaitPeerScript(t, script)
	if err := local.Close(); err != nil {
		t.Fatal(err)
	}
	if conn.closes.Load() != 1 {
		t.Fatal("reconnected socket cleanup was not exactly once")
	}
	assertFrameBudget(t, local.opts.Budget, 0, 0)
}

func TestEchoLateDialSocketIsClosedDuringShutdown(t *testing.T) {
	local := startEndpointForTest(t, validOptionsForTest(t))
	client, server := net.Pipe()
	defer server.Close()
	conn := &faultPeerConn{Conn: client}
	dialEntered := make(chan struct{})
	results := make(chan peerCallResult, 1)
	go func() {
		n, err := local.echo(context.Background(), 2, nil, nil,
			func(ctx context.Context, _, _ string) (net.Conn, error) {
				close(dialEntered)
				<-ctx.Done()
				// A socket becomes available concurrently with cancellation.
				return conn, nil
			})
		results <- peerCallResult{n, err}
	}()
	waitPeerSignal(t, dialEntered, "dial admission")
	closed := make(chan error, 1)
	go func() { closed <- local.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown waited indefinitely for late dial")
	}
	result := awaitPeerCall(t, results)
	assertExchangeFailure(t, result.n, result.err, ErrEndpointClosed, false)
	if conn.closes.Load() != 1 {
		t.Fatal("late dial socket was not closed exactly once")
	}
	local.mu.Lock()
	registered := len(local.outboundConns)
	local.mu.Unlock()
	if registered != 0 || local.outbound[2].conn != nil {
		t.Fatal("late socket remained registered or cached")
	}
	assertFrameBudget(t, local.opts.Budget, 0, 0)
}

// faultPeerConn configuration is immutable after publication.
type faultPeerConn struct {
	net.Conn
	clearErr     error
	closeEntered chan struct{}
	closeRelease <-chan struct{}

	closes atomic.Int32
	signal sync.Once
}

func (c *faultPeerConn) SetDeadline(deadline time.Time) error {
	if deadline.IsZero() && c.clearErr != nil {
		return c.clearErr
	}
	return c.Conn.SetDeadline(deadline)
}

func (c *faultPeerConn) Close() error {
	c.closes.Add(1)
	err := c.Conn.Close()
	if c.closeEntered != nil {
		c.signal.Do(func() { close(c.closeEntered) })
	}
	if c.closeRelease != nil {
		<-c.closeRelease
	}
	return err
}

// Keep the socket open after the last response so deadline clearing does
// not race with net.Pipe remote closure. Cleanup bounds the worker lifetime.
func startPeerScript(
	t *testing.T,
	conn net.Conn,
	count int,
	beforeReply func(int),
) <-chan error {
	t.Helper()
	budget := frameBudget(t, protocol.MaxFrameSize, 4)
	result := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer conn.Close()
		run := func() error {
			for i := 0; i < count; i++ {
				received, err := ReadFrame(conn, budget)
				if err != nil {
					return err
				}
				view, err := received.View()
				if err != nil {
					received.Close()
					return err
				}
				if beforeReply != nil {
					beforeReply(i)
				}
				_, err = WriteFrame(conn, budget, protocol.Frame{
					Type: protocol.MessageEchoResponse, CorrelationID: view.CorrelationID,
					SenderID: view.RecipientID, RecipientID: view.SenderID,
					Payload: view.Payload,
				})
				received.Close()
				if err != nil {
					return err
				}
			}
			return nil
		}
		err := run()
		result <- err
		if err == nil {
			var scratch [1]byte
			_, _ = conn.Read(scratch[:])
		}
	}()
	t.Cleanup(func() {
		_ = conn.Close()
		waitPeerSignal(t, done, "script cleanup")
		assertFrameBudget(t, budget, 0, 0)
	})
	return result
}

func awaitPeerScript(t *testing.T, result <-chan error) {
	t.Helper()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("scripted peer: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("scripted peer did not finish its exchanges")
	}
}

func awaitPeerCall(t *testing.T, result <-chan peerCallResult) peerCallResult {
	t.Helper()
	select {
	case value := <-result:
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("peer call did not finish")
		return peerCallResult{}
	}
}

func waitPeerSignal(t *testing.T, signal <-chan struct{}, operation string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", operation)
	}
}
