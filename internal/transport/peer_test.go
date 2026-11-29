package transport

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"go-kvdb/internal/protocol"
	"go-kvdb/internal/resource"
)

func TestEchoPersistentConnectionAndCorrelationExhaustion(t *testing.T) {
	remoteOpts := validOptionsForTest(t)
	remoteOpts.LocalID = 2
	remoteOpts.Peers = []PeerConfig{{NodeID: 1, Address: "127.0.0.1:9001"}}
	remoteOpts.Budget = frameBudget(t, 2*protocol.MaxFrameSize, 16)
	remote := startEndpointForTest(t, remoteOpts)
	address, err := remote.Addr()
	if err != nil {
		t.Fatal(err)
	}
	opts := validOptionsForTest(t)
	opts.Peers[0].Address = address
	opts.Budget = frameBudget(t, 2*protocol.MaxFrameSize, 16)
	local := startEndpointForTest(t, opts)
	var firstConnection *endpointConn
	for i, payload := range [][]byte{
		nil, {0, 0xff, 1}, bytes.Repeat([]byte{7}, protocol.MaxPayloadSize),
	} {
		dst := bytes.Repeat([]byte{0xcc}, len(payload)+3)
		ctx, cancel := context.WithCancel(context.Background())
		n, err := local.Echo(ctx, 2, payload, dst)
		cancel()
		if err != nil || n != len(payload) || !bytes.Equal(dst[:n], payload) ||
			!bytes.Equal(dst[n:], []byte{0xcc, 0xcc, 0xcc}) {
			t.Fatalf("n=%d error=%v", n, err)
		}
		conn := local.outbound[2].conn
		if i == 0 {
			firstConnection = conn
		} else if conn != firstConnection {
			t.Fatal("successful calls did not reuse the connection")
		}
	}
	if local.lastCorrelation != 3 {
		t.Fatal("incorrect correlation sequence")
	}
	local.mu.Lock()
	local.lastCorrelation = ^uint64(0) - 1
	local.mu.Unlock()
	if _, err := local.Echo(context.Background(), 2, nil, nil); err != nil {
		t.Fatal(err)
	}
	n, err := local.Echo(context.Background(), 2, nil, nil)
	assertExchangeFailure(t, n, err, ErrCorrelationExhausted, false)
	if err := local.Close(); err != nil {
		t.Fatal(err)
	}
	if err := remote.Close(); err != nil {
		t.Fatal(err)
	}
	assertFrameBudget(t, opts.Budget, 0, 0)
	assertFrameBudget(t, remoteOpts.Budget, 0, 0)
}

func TestEchoResponseMismatch(t *testing.T) {
	for _, field := range []string{
		"type", "correlation", "sender", "recipient", "length", "payload",
	} {
		t.Run(field, func(t *testing.T) {
			local := startEndpointForTest(t, validOptionsForTest(t))
			client, server := net.Pipe()
			defer server.Close()
			budget := frameBudget(t, 1024, 8)
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				defer server.Close()
				request, err := ReadFrame(server, budget)
				if err != nil {
					return
				}
				view, err := request.View()
				if err != nil {
					request.Close()
					return
				}
				reply := protocol.Frame{
					Type: protocol.MessageEchoResponse, CorrelationID: view.CorrelationID,
					SenderID: view.RecipientID, RecipientID: view.SenderID,
					Payload: bytes.Clone(view.Payload),
				}
				request.Close()
				switch field {
				case "type":
					reply.Type = protocol.MessageEchoRequest
				case "correlation":
					reply.CorrelationID++
				case "sender":
					reply.SenderID++
				case "recipient":
					reply.RecipientID++
				case "length":
					reply.Payload = append(reply.Payload, 0)
				case "payload":
					reply.Payload[0] ^= 0xff
				}
				_, _ = WriteFrame(server, budget, reply)
			}()
			dst := []byte{0xcc, 0xcc, 0xcc}
			n, err := local.echo(context.Background(), 2, []byte{1}, dst,
				func(context.Context, string, string) (net.Conn, error) {
					return client, nil
				})
			assertExchangeFailure(t, n, err, ErrResponseMismatch, true)
			if !bytes.Equal(dst, []byte{0xcc, 0xcc, 0xcc}) {
				t.Fatal("failed exchange modified destination")
			}
			if local.outbound[2].conn != nil {
				t.Fatal("mismatched response left a cached connection")
			}
			select {
			case <-finished:
			case <-time.After(3 * time.Second):
				t.Fatal("scripted peer did not stop")
			}
			if err := local.Close(); err != nil {
				t.Fatal(err)
			}
			assertFrameBudget(t, local.opts.Budget, 0, 0)
			assertFrameBudget(t, budget, 0, 0)
		})
	}
}

func TestEchoAttemptedZeroByteWriteIsUncertain(t *testing.T) {
	local := startEndpointForTest(t, validOptionsForTest(t))
	client, server := net.Pipe()
	defer server.Close()
	failure := errors.New("write attempted")
	n, err := local.echo(context.Background(), 2, nil, nil,
		func(context.Context, string, string) (net.Conn, error) {
			return &zeroFailureConn{Conn: client, err: failure}, nil
		})
	assertExchangeFailure(t, n, err, failure, true)
	if err := local.Close(); err != nil {
		t.Fatal(err)
	}
	assertFrameBudget(t, local.opts.Budget, 0, 0)
}

func TestEchoPreWriteBudgetFailureRetainsConnection(t *testing.T) {
	opts := validOptionsForTest(t)
	opts.Budget = frameBudget(t, 40, 1)
	local := startEndpointForTest(t, opts)
	occupied, err := opts.Budget.Acquire(40)
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Release()
	client, server := net.Pipe()
	defer server.Close()
	n, err := local.echo(context.Background(), 2, nil, nil,
		func(context.Context, string, string) (net.Conn, error) {
			return client, nil
		})
	assertExchangeFailure(t, n, err, resource.ErrExhausted, false)
	if local.outbound[2].conn == nil || local.outbound[2].backoff != 0 {
		t.Fatal("local budget failure discarded connection or increased backoff")
	}
	occupied.Release()
	if err := local.Close(); err != nil {
		t.Fatal(err)
	}
	assertFrameBudget(t, opts.Budget, 0, 0)
}

func TestEchoCancellationAndExchangeDeadline(t *testing.T) {
	for _, mode := range []string{"cancel", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			opts := validOptionsForTest(t)
			if mode == "deadline" {
				opts.ExchangeTimeout = 100 * time.Millisecond
			}
			local := startEndpointForTest(t, opts)
			client, server := net.Pipe()
			defer server.Close()
			budget := frameBudget(t, 1024, 4)
			requestRead := make(chan struct{})
			go func() {
				frame, err := ReadFrame(server, budget)
				if err == nil {
					frame.Close()
				}
				close(requestRead)
			}()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			results := make(chan error, 1)
			go func() {
				_, err := local.echo(ctx, 2, nil, nil,
					func(context.Context, string, string) (net.Conn, error) {
						return client, nil
					})
				results <- err
			}()
			select {
			case <-requestRead:
			case <-time.After(3 * time.Second):
				t.Fatal("request was not read")
			}
			want := context.DeadlineExceeded
			if mode == "cancel" {
				cancel()
				want = context.Canceled
			}
			select {
			case err := <-results:
				assertExchangeFailure(t, 0, err, want, true)
			case <-time.After(3 * time.Second):
				t.Fatal("exchange did not stop")
			}
			if err := local.Close(); err != nil {
				t.Fatal(err)
			}
			assertFrameBudget(t, opts.Budget, 0, 0)
			assertFrameBudget(t, budget, 0, 0)
		})
	}
}

func TestEchoShutdownCancelsAdmittedDial(t *testing.T) {
	local := startEndpointForTest(t, validOptionsForTest(t))
	entered := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		_, err := local.echo(context.Background(), 2, nil, nil,
			func(ctx context.Context, _, _ string) (net.Conn, error) {
				close(entered)
				<-ctx.Done()
				return nil, ctx.Err()
			})
		result <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("dial was not entered")
	}
	closed := make(chan error, 1)
	go func() { closed <- local.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown did not interrupt dialing")
	}
	assertExchangeFailure(t, 0, <-result, ErrEndpointClosed, false)
	if local.outbound[2].backoff != 0 {
		t.Fatal("endpoint shutdown increased reconnect backoff")
	}
	assertFrameBudget(t, local.opts.Budget, 0, 0)
}

func TestEchoAdmissionAndReconnectBackoff(t *testing.T) {
	local := startEndpointForTest(t, validOptionsForTest(t))
	peer := local.outbound[2]
	peer.gate.Lock()
	n, err := local.Echo(context.Background(), 2, nil, nil)
	peer.gate.Unlock()
	assertExchangeFailure(t, n, err, ErrBusy, false)
	for _, test := range []struct {
		peer    uint64
		payload []byte
		dst     []byte
		want    error
	}{
		{99, nil, nil, ErrUnknownPeer},
		{2, []byte{1}, nil, io.ErrShortBuffer},
		{2, make([]byte, protocol.MaxPayloadSize+1), nil, protocol.ErrFrameTooLarge},
	} {
		n, err := local.Echo(context.Background(), test.peer, test.payload, test.dst)
		assertExchangeFailure(t, n, err, test.want, false)
	}
	var attempts atomic.Int32
	failure := errors.New("dial failed")
	dial := func(context.Context, string, string) (net.Conn, error) {
		attempts.Add(1)
		return nil, failure
	}
	n, err = local.echo(context.Background(), 2, nil, nil, dial)
	assertExchangeFailure(t, n, err, failure, false)
	n, err = local.echo(context.Background(), 2, nil, nil, dial)
	assertExchangeFailure(t, n, err, ErrReconnectBackoff, false)
	if attempts.Load() != 1 || local.lastCorrelation != 1 {
		t.Fatal("backoff attempted a dial or consumed another ID")
	}
	now := time.Now()
	policy := local.opts
	isolated := &outboundPeer{}
	for _, want := range []time.Duration{
		250 * time.Millisecond, 500 * time.Millisecond, time.Second,
		2 * time.Second, 4 * time.Second, 5 * time.Second, 5 * time.Second,
	} {
		isolated.networkFailure(policy, now)
		if isolated.backoff != want || !isolated.retryAt.Equal(now.Add(want)) {
			t.Fatalf("backoff=%v want=%v", isolated.backoff, want)
		}
	}
	policy.ReconnectMaxBackoff = time.Duration(1<<63 - 1)
	isolated.backoff = policy.ReconnectMaxBackoff/2 + 1
	isolated.networkFailure(policy, now)
	if isolated.backoff != policy.ReconnectMaxBackoff {
		t.Fatal("backoff overflowed instead of saturating")
	}
	// An odd duration must still double exactly when that fits.
	policy.ReconnectInitialBackoff = time.Nanosecond
	policy.ReconnectMaxBackoff = 5 * time.Nanosecond
	isolated.backoff = 2 * time.Nanosecond
	isolated.networkFailure(policy, now)
	if isolated.backoff != 4*time.Nanosecond {
		t.Fatal("backoff saturated prematurely for an odd maximum")
	}
}

func assertExchangeFailure(t *testing.T, n int, err, want error, uncertain bool) {
	t.Helper()
	var failure *ExchangeError
	if n != 0 || !errors.As(err, &failure) || failure.Err == nil ||
		failure.MayHaveReachedPeer != uncertain || !errors.Is(err, want) {
		t.Fatalf("n=%d error=%v want=%v uncertain=%t", n, err, want, uncertain)
	}
}

type zeroFailureConn struct {
	net.Conn
	err error
}

func (c *zeroFailureConn) Write([]byte) (int, error) {
	return 0, c.err
}
