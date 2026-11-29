package transport_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"go-kvdb/internal/protocol"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/transport"
)

// This interface belongs to the diagnostic consumer, not the transport
// implementation. It is not the future Raft message/event boundary.
type echoTransport interface {
	Echo(context.Context, uint64, []byte, []byte) (int, error)
}

var (
	_ echoTransport = (*transport.Endpoint)(nil)
	_ echoTransport = (*scriptedEcho)(nil)

	errScriptBeforeSend = errors.New("script: rejected before transmission")
	errScriptLostReply  = errors.New("script: response lost")
	errScriptExhausted  = errors.New("script: no remaining exchange")
)

// diagnosticEcho is unchanged regardless of transport implementation.
func diagnosticEcho(
	ctx context.Context,
	client echoTransport,
	peerID uint64,
	payload, dst []byte,
) error {
	n, err := client.Echo(ctx, peerID, payload, dst)
	if err != nil {
		return err
	}
	if n != len(payload) || n > len(dst) {
		return fmt.Errorf("diagnostic: invalid result length %d", n)
	}
	if !bytes.Equal(dst[:n], payload) {
		return errors.New("diagnostic: response payload mismatch")
	}
	return nil
}

func TestDiagnosticConsumerTCPAndFakeContract(t *testing.T) {
	factories := []struct {
		name string
		new  func(*testing.T) echoTransport
	}{
		{"tcp", realDiagnosticTransport},
		{"scripted", func(t *testing.T) echoTransport {
			steps := make([]echoStep, 8)
			for i := range steps {
				steps[i].kind = echoStepSuccess
			}
			return newScriptedEcho(t, map[uint64][]echoStep{2: steps})
		}},
	}
	for _, factory := range factories {
		t.Run(factory.name, func(t *testing.T) {
			client := factory.new(t)
			for _, payload := range [][]byte{
				nil, {0, 0xff, 1}, bytes.Repeat([]byte{0xa5}, protocol.MaxPayloadSize),
			} {
				dst := bytes.Repeat([]byte{0xcc}, len(payload)+3)
				before := bytes.Clone(payload)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				err := diagnosticEcho(ctx, client, 2, payload, dst)
				cancel()
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(payload, before) ||
					!bytes.Equal(dst[len(payload):], []byte{0xcc, 0xcc, 0xcc}) {
					t.Fatal("request or destination suffix changed")
				}
			}
			for _, test := range []struct {
				name    string
				peerID  uint64
				payload []byte
				dstSize int
				want    error
			}{
				{"unknown peer", 99, []byte{1}, 3, transport.ErrUnknownPeer},
				{"short destination", 2, []byte{1, 2}, 1, io.ErrShortBuffer},
				{"oversized payload", 2, make([]byte, protocol.MaxPayloadSize+1), 3, protocol.ErrFrameTooLarge},
			} {
				t.Run(test.name, func(t *testing.T) {
					dst := bytes.Repeat([]byte{0xcc}, test.dstSize)
					before := bytes.Clone(dst)
					err := diagnosticEcho(context.Background(), client,
						test.peerID, test.payload, dst)
					assertDiagnosticFailure(t, err, test.want, false)
					if !bytes.Equal(dst, before) {
						t.Fatal("failed call modified destination")
					}
				})
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			dst := []byte{0xcc}
			err := diagnosticEcho(ctx, client, 2, []byte{1}, dst)
			assertDiagnosticFailure(t, err, context.Canceled, false)
			if dst[0] != 0xcc {
				t.Fatal("canceled call modified destination")
			}
			if err := diagnosticEcho(context.Background(), client, 2,
				[]byte{7}, make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDiagnosticConsumerScriptedFailures(t *testing.T) {
	for _, test := range []struct {
		name      string
		kind      echoStepKind
		want      error
		uncertain bool
	}{
		{"before transmission", echoStepBeforeSend, errScriptBeforeSend, false},
		{"lost response", echoStepLostReply, errScriptLostReply, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := newScriptedEcho(t, map[uint64][]echoStep{
				2: {{kind: test.kind}, {kind: echoStepSuccess}},
			})
			payload := []byte{0, 0xff}
			dst := []byte{0xcc, 0xcc, 0xcc}
			before := bytes.Clone(dst)
			err := diagnosticEcho(context.Background(), client, 2, payload, dst)
			assertDiagnosticFailure(t, err, test.want, test.uncertain)
			if !bytes.Equal(dst, before) {
				t.Fatal("scripted failure changed destination")
			}
			// A new explicit call, not an automatic replay.
			if err := diagnosticEcho(context.Background(), client, 2, payload, dst); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDiagnosticConsumerScriptedDelayAndCancellation(t *testing.T) {
	for _, mode := range []string{"release", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			started := make(chan struct{}, 1)
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			client := newScriptedEcho(t, map[uint64][]echoStep{
				2: {
					{kind: echoStepDelayed, started: started, release: release},
					{kind: echoStepSuccess},
				},
				3: {{kind: echoStepSuccess}},
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			dst := []byte{0xcc}
			result := make(chan error, 1)
			go func() {
				result <- diagnosticEcho(ctx, client, 2, []byte{2}, dst)
			}()
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				t.Fatal("scripted exchange did not start")
			}
			err := diagnosticEcho(context.Background(), client, 2, nil, nil)
			assertDiagnosticFailure(t, err, transport.ErrBusy, false)
			other := make([]byte, 1)
			if err := diagnosticEcho(context.Background(), client, 3, []byte{3}, other); err != nil {
				t.Fatal(err)
			}
			if mode == "cancel" {
				cancel()
			} else {
				unblock()
			}
			select {
			case err := <-result:
				if mode == "cancel" {
					assertDiagnosticFailure(t, err, context.Canceled, true)
					if dst[0] != 0xcc {
						t.Fatal("cancellation changed destination")
					}
				} else if err != nil || dst[0] != 2 {
					t.Fatalf("released exchange: dst=%x error=%v", dst, err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("scripted exchange did not finish")
			}
			if err := diagnosticEcho(context.Background(), client, 2,
				[]byte{4}, make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestScriptedEchoOwnsPlansAndHasBoundedHistory(t *testing.T) {
	steps := []echoStep{{kind: echoStepSuccess}}
	client := newScriptedEcho(t, map[uint64][]echoStep{2: steps})
	steps[0].kind = echoStepLostReply
	if err := diagnosticEcho(context.Background(), client, 2, nil, nil); err != nil {
		t.Fatal("fake retained the caller's mutable plan")
	}
	err := diagnosticEcho(context.Background(), client, 2, nil, nil)
	assertDiagnosticFailure(t, err, errScriptExhausted, false)
}

func realDiagnosticTransport(t *testing.T) echoTransport {
	t.Helper()
	serverBudget := diagnosticBudget(t)
	serverOpts := transport.DefaultOptions(serverBudget)
	serverOpts.LocalID = 2
	// This responder never dials. The reverse address is unused; node 1
	// is configured solely for inbound identity checks in this fixture.
	serverOpts.Peers = []transport.PeerConfig{{NodeID: 1, Address: "127.0.0.1:1"}}
	server, err := transport.Listen(serverOpts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("server close: %v", err)
		}
		assertDiagnosticBudgetEmpty(t, serverBudget)
	})
	address, err := server.Addr()
	if err != nil {
		t.Fatal(err)
	}
	clientBudget := diagnosticBudget(t)
	clientOpts := transport.DefaultOptions(clientBudget)
	clientOpts.LocalID = 1
	clientOpts.Peers = []transport.PeerConfig{{NodeID: 2, Address: address}}
	client, err := transport.Listen(clientOpts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("client close: %v", err)
		}
		assertDiagnosticBudgetEmpty(t, clientBudget)
	})
	return client
}

func diagnosticBudget(t *testing.T) *resource.Budget {
	t.Helper()
	budget, err := resource.NewBudget(2*protocol.MaxFrameSize, 16)
	if err != nil {
		t.Fatal(err)
	}
	return budget
}

func assertDiagnosticBudgetEmpty(t *testing.T, budget *resource.Budget) {
	t.Helper()
	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("diagnostic fixture leaked reservations")
	}
}

func assertDiagnosticFailure(t *testing.T, err, want error, uncertain bool) {
	t.Helper()
	var failure *transport.ExchangeError
	if !errors.As(err, &failure) || failure.Err == nil ||
		failure.MayHaveReachedPeer != uncertain || !errors.Is(err, want) {
		t.Fatalf("error=%v want=%v uncertain=%t", err, want, uncertain)
	}
}

type echoStepKind uint8

const (
	echoStepSuccess echoStepKind = iota + 1
	echoStepBeforeSend
	echoStepLostReply
	echoStepDelayed
)

type echoStep struct {
	kind    echoStepKind
	started chan<- struct{}
	release <-chan struct{}
}

type scriptedEchoPeer struct {
	gate  sync.Mutex
	steps []echoStep
	next  int
}

// Immutable configuration with one gate and script cursor per peer.
// The fake creates no internal goroutines and owns no payload buffers.
type scriptedEcho struct {
	peers map[uint64]*scriptedEchoPeer
}

func newScriptedEcho(t *testing.T, plans map[uint64][]echoStep) *scriptedEcho {
	t.Helper()
	if len(plans) == 0 || len(plans) > 16 {
		t.Fatal("script requires 1-16 peers")
	}
	for peerID, steps := range plans {
		if peerID == 0 || len(steps) == 0 || len(steps) > 32 {
			t.Fatal("script requires nonzero peers and 1-32 steps per peer")
		}
		for _, step := range steps {
			if step.kind < echoStepSuccess || step.kind > echoStepDelayed {
				t.Fatal("invalid script step")
			}
			if step.kind == echoStepDelayed && step.release == nil {
				t.Fatal("delayed step requires a release channel")
			}
		}
	}
	client := &scriptedEcho{peers: make(map[uint64]*scriptedEchoPeer, len(plans))}
	for peerID, steps := range plans {
		client.peers[peerID] = &scriptedEchoPeer{steps: append([]echoStep(nil), steps...)}
	}
	return client
}

func (s *scriptedEcho) Echo(
	ctx context.Context,
	peerID uint64,
	payload, dst []byte,
) (int, error) {
	if ctx == nil {
		return scriptedFailure(transport.ErrInvalidArgument, false)
	}
	if err := ctx.Err(); err != nil {
		return scriptedFailure(err, false)
	}
	if s == nil {
		return scriptedFailure(transport.ErrEndpointClosed, false)
	}
	peer, exists := s.peers[peerID]
	if !exists {
		return scriptedFailure(transport.ErrUnknownPeer, false)
	}
	if len(payload) > protocol.MaxPayloadSize {
		return scriptedFailure(protocol.ErrFrameTooLarge, false)
	}
	if len(dst) < len(payload) {
		return scriptedFailure(io.ErrShortBuffer, false)
	}
	if !peer.gate.TryLock() {
		return scriptedFailure(transport.ErrBusy, false)
	}
	defer peer.gate.Unlock()
	if peer.next == len(peer.steps) {
		return scriptedFailure(errScriptExhausted, false)
	}
	step := peer.steps[peer.next]
	peer.next++
	if step.kind == echoStepBeforeSend {
		return scriptedFailure(errScriptBeforeSend, false)
	}
	// From this point the script models a submitted request.
	if step.started != nil {
		select {
		case step.started <- struct{}{}:
		default:
		}
	}
	if step.kind == echoStepLostReply {
		return scriptedFailure(errScriptLostReply, true)
	}
	if step.kind == echoStepDelayed {
		select {
		case <-step.release:
		case <-ctx.Done():
			return scriptedFailure(ctx.Err(), true)
		}
	}
	if err := ctx.Err(); err != nil {
		return scriptedFailure(err, true)
	}
	copy(dst, payload)
	return len(payload), nil
}

func scriptedFailure(cause error, uncertain bool) (int, error) {
	return 0, &transport.ExchangeError{MayHaveReachedPeer: uncertain, Err: cause}
}
