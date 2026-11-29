package transport

import (
	"bytes"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"go-kvdb/internal/protocol"
	"go-kvdb/internal/resource"
)

func TestEndpointPersistentInboundEcho(t *testing.T) {
	opts := validOptionsForTest(t)
	opts.Budget = frameBudget(t, 2*protocol.MaxFrameSize, 16)
	endpoint := startEndpointForTest(t, opts)
	opts.Peers[0].NodeID = 99
	conn := dialEndpointForTest(t, endpoint)
	clientBudget := frameBudget(t, protocol.MaxFrameSize, 4)
	for i, payload := range [][]byte{
		nil, {0, 0xff, 1}, bytes.Repeat([]byte{0xa5}, protocol.MaxPayloadSize),
	} {
		request := sampleFrame(protocol.MessageEchoRequest, payload)
		request.CorrelationID = uint64(i + 1)
		request.SenderID, request.RecipientID = 2, 1
		if _, err := WriteFrame(conn, clientBudget, request); err != nil {
			t.Fatal(err)
		}
		received, err := ReadFrame(conn, clientBudget)
		if err != nil {
			t.Fatal(err)
		}
		view, err := received.View()
		if err != nil || view.Type != protocol.MessageEchoResponse ||
			view.CorrelationID != request.CorrelationID ||
			view.SenderID != 1 || view.RecipientID != 2 ||
			!bytes.Equal(view.Payload, payload) {
			received.Close()
			t.Fatalf("response=%+v error=%v", view, err)
		}
		received.Close()
	}
	if err := endpoint.Close(); err != nil {
		t.Fatal(err)
	}
	assertFrameBudget(t, opts.Budget, 0, 0)
	assertFrameBudget(t, clientBudget, 0, 0)
}

func TestEndpointRejectsIdentityBeforePayloadAllocation(t *testing.T) {
	for _, test := range []struct {
		name      string
		kind      protocol.MessageType
		sender    uint64
		recipient uint64
	}{
		{"unknown sender", protocol.MessageEchoRequest, 99, 1},
		{"wrong recipient", protocol.MessageEchoRequest, 2, 99},
		{"wrong direction", protocol.MessageEchoResponse, 2, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			opts := validOptionsForTest(t)
			opts.Budget = frameBudget(t, 2*protocol.MaxFrameSize, 8)
			endpoint := startEndpointForTest(t, opts)
			conn := dialEndpointForTest(t, endpoint)
			header := make([]byte, protocol.FrameHeaderSize)
			_, err := protocol.EncodeHeader(header, protocol.Header{
				TotalLength: protocol.MaxFrameSize, Type: test.kind,
				CorrelationID: 1, SenderID: test.sender, RecipientID: test.recipient,
			})
			if err != nil {
				t.Fatal(err)
			}
			// No payload is sent: invalid identity must close before the
			// five-second payload deadline, without allocating the payload.
			if _, err := conn.Write(header); err != nil {
				t.Fatal(err)
			}
			expectConnectionClosed(t, conn)
			if err := endpoint.Close(); err != nil {
				t.Fatal(err)
			}
			assertFrameBudget(t, opts.Budget, 0, 0)
			peak, count := opts.Budget.PeakUsage()
			if peak != protocol.FrameHeaderSize || count != 1 {
				t.Fatalf("unexpected allocation peak=(%d,%d)", peak, count)
			}
		})
	}
}

func TestEndpointBindsInboundSender(t *testing.T) {
	opts := validOptionsForTest(t)
	opts.Peers = append(opts.Peers, PeerConfig{NodeID: 3, Address: "127.0.0.1:9003"})
	endpoint := startEndpointForTest(t, opts)
	conn := dialEndpointForTest(t, endpoint)
	budget := frameBudget(t, 1024, 8)
	request := sampleFrame(protocol.MessageEchoRequest, nil)
	request.SenderID, request.RecipientID = 2, 1
	if _, err := WriteFrame(conn, budget, request); err != nil {
		t.Fatal(err)
	}
	reply, err := ReadFrame(conn, budget)
	if err != nil {
		t.Fatal(err)
	}
	reply.Close()
	request.SenderID = 3
	request.CorrelationID++
	if _, err := WriteFrame(conn, budget, request); err != nil {
		t.Fatal(err)
	}
	expectConnectionClosed(t, conn)
	if err := endpoint.Close(); err != nil {
		t.Fatal(err)
	}
	assertFrameBudget(t, opts.Budget, 0, 0)
}

func TestEndpointInboundCapacity(t *testing.T) {
	opts := validOptionsForTest(t)
	opts.MaxInboundConnections = 1
	endpoint := startEndpointForTest(t, opts)
	first := dialEndpointForTest(t, endpoint)
	waitInboundCount(t, endpoint, 1)
	second := dialEndpointForTest(t, endpoint)
	expectConnectionClosed(t, second)
	budget := frameBudget(t, 1024, 4)
	request := sampleFrame(protocol.MessageEchoRequest, nil)
	request.SenderID, request.RecipientID = 2, 1
	if _, err := WriteFrame(first, budget, request); err != nil {
		t.Fatal(err)
	}
	reply, err := ReadFrame(first, budget)
	if err != nil {
		t.Fatal(err)
	}
	reply.Close()
	if err := endpoint.Close(); err != nil {
		t.Fatal(err)
	}
	assertFrameBudget(t, opts.Budget, 0, 0)
}

func TestEndpointHeaderAndPayloadTimeouts(t *testing.T) {
	for _, stage := range []string{"header", "payload"} {
		t.Run(stage, func(t *testing.T) {
			opts := validOptionsForTest(t)
			opts.HeaderTimeout = 100 * time.Millisecond
			opts.PayloadTimeout = 100 * time.Millisecond
			endpoint := startEndpointForTest(t, opts)
			conn := dialEndpointForTest(t, endpoint)
			if stage == "payload" {
				header := make([]byte, protocol.FrameHeaderSize)
				_, err := protocol.EncodeHeader(header, protocol.Header{
					TotalLength: 43, Type: protocol.MessageEchoRequest,
					CorrelationID: 1, SenderID: 2, RecipientID: 1,
				})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := conn.Write(header); err != nil {
					t.Fatal(err)
				}
			}
			expectConnectionClosed(t, conn)
			if err := endpoint.Close(); err != nil {
				t.Fatal(err)
			}
			assertFrameBudget(t, opts.Budget, 0, 0)
		})
	}
}

func TestEndpointConcurrentCloseInterruptsIO(t *testing.T) {
	for _, stage := range []string{"header", "payload", "response"} {
		t.Run(stage, func(t *testing.T) {
			opts := validOptionsForTest(t)
			endpoint := startEndpointForTest(t, opts)
			serverConn, clientConn := net.Pipe()
			defer clientConn.Close()
			if !endpoint.registerInbound(serverConn) {
				serverConn.Close()
				t.Fatal("connection registration failed")
			}
			if err := clientConn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
				t.Fatal(err)
			}
			request := sampleFrame(protocol.MessageEchoRequest, []byte{1})
			request.RecipientID = 1
			wire := make([]byte, protocol.FrameHeaderSize+len(request.Payload))
			if _, err := protocol.EncodeFrame(wire, request); err != nil {
				t.Fatal(err)
			}
			if stage == "payload" {
				if _, err := clientConn.Write(wire[:protocol.FrameHeaderSize]); err != nil {
					t.Fatal(err)
				}
			}
			if stage == "response" {
				// Do not read: net.Pipe leaves response writing blocked.
				if _, err := clientConn.Write(wire); err != nil {
					t.Fatal(err)
				}
			}
			const closers = 8
			results := make(chan error, closers)
			var done sync.WaitGroup
			done.Add(closers)
			for i := 0; i < closers; i++ {
				go func() {
					defer done.Done()
					results <- endpoint.Close()
				}()
			}
			completed := make(chan struct{})
			go func() {
				done.Wait()
				close(completed)
			}()
			select {
			case <-completed:
			case <-time.After(3 * time.Second):
				clientConn.Close()
				t.Fatal("shutdown did not interrupt blocked I/O")
			}
			for i := 0; i < closers; i++ {
				if err := <-results; err != nil {
					t.Fatal(err)
				}
			}
			if _, err := endpoint.Addr(); !errors.Is(err, ErrEndpointClosed) {
				t.Fatal(err)
			}
			assertFrameBudget(t, opts.Budget, 0, 0)
			waitInboundCount(t, endpoint, 0)
		})
	}
}

func TestEndpointConstructorFailures(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*Options)
		want   error
	}{
		{"invalid options", func(o *Options) { o.LocalID = 0 }, ErrInvalidOptions},
		{"zero budget", func(o *Options) { o.Budget = &resource.Budget{} }, resource.ErrInvalidLimits},
		{"small budget", func(o *Options) { o.Budget = frameBudget(t, 39, 1) }, resource.ErrExhausted},
	} {
		t.Run(test.name, func(t *testing.T) {
			opts := validOptionsForTest(t)
			test.change(&opts)
			called := false
			endpoint, err := listenWith(opts, func(string, string) (net.Listener, error) {
				called = true
				return nil, errors.New("unexpected bind")
			})
			if endpoint != nil || !errors.Is(err, test.want) || called {
				t.Fatalf("endpoint=%v error=%v bind=%t", endpoint, err, called)
			}
		})
	}
	opts := validOptionsForTest(t)
	failure := errors.New("injected bind failure")
	endpoint, err := listenWith(opts, func(string, string) (net.Listener, error) {
		return nil, failure
	})
	if endpoint != nil || !errors.Is(err, failure) {
		t.Fatal(err)
	}
	assertFrameBudget(t, opts.Budget, 0, 0)
	for _, invalid := range []*Endpoint{nil, {}} {
		if _, err := invalid.Addr(); !errors.Is(err, ErrEndpointClosed) {
			t.Fatal(err)
		}
		if err := invalid.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReadFrameHeaderCallbackFailure(t *testing.T) {
	budget := frameBudget(t, protocol.MaxFrameSize, 2)
	wire := wireFrame(t, protocol.MessageEchoRequest, []byte{1, 2, 3})
	reader := bytes.NewReader(wire)
	failure := errors.New("header callback rejected")
	calls := 0
	frame, err := readFrame(reader, budget, func(header protocol.Header) error {
		calls++
		if header.TotalLength != uint32(len(wire)) {
			t.Error("callback received incorrect header")
		}
		return failure
	})
	if frame != nil || !errors.Is(err, failure) || calls != 1 || reader.Len() != 3 {
		t.Fatalf("frame=%v error=%v calls=%d remaining=%d", frame, err, calls, reader.Len())
	}
	assertFrameBudget(t, budget, 0, 0)
	peak, count := budget.PeakUsage()
	if peak != 40 || count != 1 {
		t.Fatalf("callback failure allocated payload: peaks=(%d,%d)", peak, count)
	}
}

func startEndpointForTest(t *testing.T, opts Options) *Endpoint {
	t.Helper()
	endpoint, err := Listen(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := endpoint.Close(); err != nil {
			t.Errorf("endpoint cleanup: %v", err)
		}
	})
	return endpoint
}

func dialEndpointForTest(t *testing.T, endpoint *Endpoint) net.Conn {
	t.Helper()
	address, err := endpoint.Addr()
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("tcp", address, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func expectConnectionClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var buffer [1]byte
	n, err := conn.Read(buffer[:])
	var networkError net.Error
	if n != 0 || err == nil || (errors.As(err, &networkError) && networkError.Timeout()) {
		t.Fatalf("expected remote closure, n=%d error=%v", n, err)
	}
}

func waitInboundCount(t *testing.T, endpoint *Endpoint, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		endpoint.mu.Lock()
		count := len(endpoint.inbound)
		endpoint.mu.Unlock()
		if count == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("inbound count=%d want=%d", count, want)
		}
		time.Sleep(time.Millisecond)
	}
}
