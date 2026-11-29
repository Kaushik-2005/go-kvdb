package transport

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"go-kvdb/internal/protocol"
)

func TestEchoRejectsDelayedDuplicateOnNextCall(t *testing.T) {
	local := startEndpointForTest(t, validOptionsForTest(t))
	client, server := net.Pipe()
	serverBudget := frameBudget(t, 1024, 8)
	result := make(chan error, 1)
	done := make(chan struct{})

	go func() {
		defer close(done)
		defer server.Close()

		run := func() error {
			first, err := ReadFrame(server, serverBudget)
			if err != nil {
				return err
			}
			defer first.Close()
			firstView, err := first.View()
			if err != nil {
				return err
			}

			originalReply := protocol.Frame{
				Type:          protocol.MessageEchoResponse,
				CorrelationID: firstView.CorrelationID,
				SenderID:      firstView.RecipientID,
				RecipientID:   firstView.SenderID,
				Payload:       firstView.Payload,
			}
			if _, err := WriteFrame(server, serverBudget, originalReply); err != nil {
				return err
			}

			// Withhold the duplicate until the next request arrives.
			second, err := ReadFrame(server, serverBudget)
			if err != nil {
				return err
			}
			defer second.Close()
			secondView, err := second.View()
			if err != nil {
				return err
			}
			if secondView.CorrelationID == firstView.CorrelationID {
				return errors.New("new call reused the previous correlation ID")
			}
			if secondView.SenderID != firstView.SenderID ||
				secondView.RecipientID != firstView.RecipientID ||
				!bytes.Equal(secondView.Payload, firstView.Payload) {
				return errors.New("test requests differ beyond correlation ID")
			}

			// Everything except the correlation ID matches the new call.
			// Rejection may close the stream before this payload is written.
			_, _ = WriteFrame(server, serverBudget, originalReply)
			return nil
		}
		result <- run()
	}()

	t.Cleanup(func() {
		_ = server.Close()
		waitPeerSignal(t, done, "delayed-duplicate script cleanup")
		assertFrameBudget(t, serverBudget, 0, 0)
	})

	dials := 0
	dial := func(context.Context, string, string) (net.Conn, error) {
		dials++
		return client, nil
	}
	payload := []byte{0, 0xff, 1}
	firstDst := make([]byte, len(payload))
	n, err := local.echo(context.Background(), 2, payload, firstDst, dial)
	if err != nil || n != len(payload) || !bytes.Equal(firstDst, payload) {
		t.Fatalf("first call: n=%d error=%v", n, err)
	}
	firstConnection := local.outbound[2].conn

	secondDst := bytes.Repeat([]byte{0xcc}, len(payload)+2)
	before := bytes.Clone(secondDst)
	n, err = local.echo(context.Background(), 2, payload, secondDst, dial)
	assertExchangeFailure(t, n, err, ErrResponseMismatch, true)

	if !bytes.Equal(secondDst, before) {
		t.Fatal("stale response changed the destination")
	}
	if dials != 1 || firstConnection == nil {
		t.Fatal("test did not exercise a reused connection")
	}
	if local.outbound[2].conn != nil {
		t.Fatal("stale response left the connection cached")
	}

	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("delayed-duplicate script did not finish")
	}
	waitPeerSignal(t, done, "delayed-duplicate script")

	if err := local.Close(); err != nil {
		t.Fatal(err)
	}
	assertFrameBudget(t, local.opts.Budget, 0, 0)
}

func TestEchoDialConsumesExchangeDeadline(t *testing.T) {
	for _, mode := range []string{
		"exchange timeout caps dial",
		"caller deadline caps exchange",
	} {
		t.Run(mode, func(t *testing.T) {
			opts := validOptionsForTest(t)
			opts.ExchangeTimeout = 5 * time.Second
			opts.DialTimeout = 10 * time.Second
			local := startEndpointForTest(t, opts)

			client, server := net.Pipe()
			conn := &recordedExchangeDeadlineConn{Conn: client}
			script := startPeerScript(t, server, 1, nil)

			ctx := context.Background()
			cancel := func() {}
			if mode == "caller deadline caps exchange" {
				ctx, cancel = context.WithDeadline(
					ctx, time.Now().Add(3*time.Second),
				)
			}
			defer cancel()

			var dialDeadline time.Time
			dial := func(
				dialCtx context.Context,
				_, _ string,
			) (net.Conn, error) {
				var ok bool
				dialDeadline, ok = dialCtx.Deadline()
				if !ok {
					return nil, errors.New("dial has no deadline")
				}

				// Consume part of the exchange budget. The assertion
				// below compares deadlines, not elapsed test duration.
				timer := time.NewTimer(25 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-timer.C:
					return conn, nil
				case <-dialCtx.Done():
					return nil, dialCtx.Err()
				}
			}

			payload := []byte{0, 0xff, 1}
			dst := make([]byte, len(payload))
			n, err := local.echo(ctx, 2, payload, dst, dial)
			if err != nil || n != len(payload) ||
				!bytes.Equal(dst, payload) {
				t.Fatalf("n=%d error=%v", n, err)
			}

			observed := conn.deadlineSnapshot()
			if len(observed) == 0 {
				t.Fatal("connection received no exchange deadline")
			}
			for _, deadline := range observed {
				// DialTimeout exceeds ExchangeTimeout. Therefore the
				// dial must inherit the same absolute exchange deadline,
				// which must not be reset after dialing or during I/O.
				if !deadline.Equal(dialDeadline) {
					t.Fatalf(
						"connection deadline=%v dial deadline=%v",
						deadline, dialDeadline,
					)
				}
			}

			if callerDeadline, ok := ctx.Deadline(); ok &&
				!dialDeadline.Equal(callerDeadline) {
				t.Fatalf(
					"shorter caller deadline ignored: dial=%v caller=%v",
					dialDeadline, callerDeadline,
				)
			}

			awaitPeerScript(t, script)
			if err := local.Close(); err != nil {
				t.Fatal(err)
			}
			assertFrameBudget(t, opts.Budget, 0, 0)
		})
	}
}

// Capture every nonzero deadline so extending a deadline during frame I/O
// is also detected. Zero deadlines used to clear the connection are omitted.
type recordedExchangeDeadlineConn struct {
	net.Conn
	mu        sync.Mutex
	deadlines []time.Time
}

func (c *recordedExchangeDeadlineConn) record(deadline time.Time) {
	if deadline.IsZero() {
		return
	}
	c.mu.Lock()
	c.deadlines = append(c.deadlines, deadline)
	c.mu.Unlock()
}

func (c *recordedExchangeDeadlineConn) SetDeadline(deadline time.Time) error {
	c.record(deadline)
	return c.Conn.SetDeadline(deadline)
}

func (c *recordedExchangeDeadlineConn) SetReadDeadline(deadline time.Time) error {
	c.record(deadline)
	return c.Conn.SetReadDeadline(deadline)
}

func (c *recordedExchangeDeadlineConn) SetWriteDeadline(deadline time.Time) error {
	c.record(deadline)
	return c.Conn.SetWriteDeadline(deadline)
}

func (c *recordedExchangeDeadlineConn) deadlineSnapshot() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Time(nil), c.deadlines...)
}
