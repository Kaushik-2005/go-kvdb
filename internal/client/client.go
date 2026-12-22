package client

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/protocol"
)

// Client owns at most one cached TCP connection, one active call and one
// retained uncertain command. It borrows its budget and must not be copied.
// Construction performs no network I/O.
// The caller must close it; closing never resolves an uncertain command.
type Client struct {
	noCopy clientNoCopy
	opts   Options
	dial   clientDialFunc
	gate   sync.Mutex
	mu     sync.Mutex
	work   sync.WaitGroup

	conn            *clientConn
	connIndex       int
	lastCorrelation uint64
	stopping        bool
	shutdownCtx     context.Context
	cancel          context.CancelFunc
	done            chan struct{}
	closeErr        error

	// pending/preferred are call-owner fields, or accessed after work.Wait.
	pending   *pendingCommand
	preferred int
	// Protected by mu, including reads after admission fails.
	uncertain     bool
	lastRejection kv.Rejection
	// Immutable after construction; a narrow deterministic retry-wait test hook.
	waitRetry func(context.Context, time.Duration) error
}

type clientDialFunc func(context.Context, string, string) (net.Conn, error)

type clientConn struct {
	net.Conn
	once sync.Once
	err  error
}

// New copies validated options and checks budget initialization/current header
// capacity. It neither dials nor reserves future command/response capacity.
func New(opts Options) (*Client, error) { return newWithDial(opts, nil) }

func newWithDial(opts Options, dial clientDialFunc) (*Client, error) {
	prepared, err := prepareOptions(opts)
	if err != nil {
		return nil, err
	}
	check, err := prepared.Budget.Acquire(protocol.ClientFrameHeaderSize)
	if err != nil {
		return nil, err
	}
	check.Release()
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{opts: prepared, dial: dial, shutdownCtx: ctx, cancel: cancel, done: make(chan struct{}), waitRetry: waitClientRetry}, nil
}

// clientCall owns the gate through all attempt cancellation cleanup. All its
// methods are serialized by its caller. Client.Close cancels, but never takes
// over its buffer ownership or invokes close on the caller's behalf.
type clientCall struct {
	client       *Client
	ctx          context.Context
	cancel       context.CancelFunc
	stopShutdown func()
	once         sync.Once
	ended        bool
}

func (c *Client) beginCall(ctx context.Context) (*clientCall, error) {
	if ctx == nil {
		return nil, ErrInvalidArgument
	}
	if err := clientContextError(ctx); err != nil {
		return nil, err
	}
	if c == nil {
		return nil, ErrClosed
	}
	c.mu.Lock()
	if c.done == nil || c.stopping {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	if !c.gate.TryLock() {
		c.mu.Unlock()
		return nil, ErrBusy
	}
	c.work.Add(1)
	c.mu.Unlock()
	callCtx, cancel := context.WithCancel(ctx)
	call := &clientCall{client: c, ctx: callCtx, cancel: cancel}
	call.stopShutdown = afterClientContext(c.shutdownCtx, cancel)
	if err := c.contextCause(callCtx, nil); err != nil {
		call.close()
		return nil, err
	}
	return call, nil
}

// Close all attempt results before ending their call. No callback can remain
// able to affect a connection when this releases the gate to a later call.
func (call *clientCall) close() {
	if call == nil {
		return
	}
	call.once.Do(func() {
		call.stopShutdown()
		call.cancel()
		call.ended = true
		call.client.gate.Unlock()
		call.client.work.Done()
	})
}

// Close stops admission, cancels dialing and exchanges, closes the cached
// connection and waits for admitted calls to finish. It never closes the budget.
// Concurrent/repeated callers observe the same cleanup result. Nil and zero
// clients close harmlessly. No lifecycle lock covers dialing, I/O or callbacks.
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	if c.done == nil {
		c.mu.Unlock()
		return nil
	}
	done := c.done
	if c.stopping {
		c.mu.Unlock()
		<-done
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.closeErr
	}
	c.stopping = true
	conn := c.conn
	c.mu.Unlock()
	c.cancel()
	c.closeConnection(conn)
	c.work.Wait()
	// Dropping the local command buffer does not resolve its remote outcome.
	c.releasePending()
	c.mu.Lock()
	c.conn = nil
	close(done)
	err := c.closeErr
	c.mu.Unlock()
	return err
}

func (c *Client) assignCorrelation() (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopping {
		return 0, ErrClosed
	}
	if c.lastCorrelation == ^uint64(0) {
		return 0, ErrCorrelationExhausted
	}
	c.lastCorrelation++
	return c.lastCorrelation, nil
}

func (c *Client) closeConnection(conn *clientConn) error {
	if conn == nil {
		return nil
	}
	conn.once.Do(func() {
		conn.err = conn.Conn.Close()
		if conn.err != nil {
			c.mu.Lock()
			c.closeErr = errors.Join(c.closeErr, conn.err)
			c.mu.Unlock()
		}
	})
	return conn.err
}

func (c *Client) discardConnection(conn *clientConn) error {
	c.mu.Lock()
	if c.conn == conn {
		c.conn = nil
	}
	c.mu.Unlock()
	return c.closeConnection(conn)
}

func (c *Client) contextCause(ctx context.Context, cause error) error {
	cause = errors.Join(cause, clientContextError(ctx))
	c.mu.Lock()
	stopping := c.stopping
	c.mu.Unlock()
	if stopping {
		cause = errors.Join(cause, ErrClosed)
	}
	return cause
}

func clientContextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// An idempotent stop-and-join prevents an earlier cancellation callback from
// closing a socket after it has been handed to a later exchange.
func afterClientContext(ctx context.Context, callback func()) func() {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { defer close(done); callback() })
	var once sync.Once
	return func() {
		once.Do(func() {
			if !stop() {
				<-done
			}
		})
	}
}

type clientNoCopy struct{}

func (*clientNoCopy) Lock()   {}
func (*clientNoCopy) Unlock() {}
