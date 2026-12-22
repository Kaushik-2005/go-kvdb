package transport

import (
	"fmt"
	"net/netip"
	"time"

	"go-kvdb/internal/resource"
)

// ClientServerOptions configures a bounded database client listener.
// ListenAddress must be a numeric IP address and explicit port; port zero
// requests an OS-assigned port. Durations bound complete stages, not individual
// read/write attempts. MaxConnections bounds admitted sockets and workers.
//
// Budget is borrowed and shared with the node. Construct it with NewBudget;
// listener construction will check initialization and current header capacity.
// Structural validation alone neither reserves buffers nor proves availability.
// The options contain no caller-owned mutable slices or maps.
type ClientServerOptions struct {
	ListenAddress  string
	MaxConnections uint64

	HeaderTimeout        time.Duration
	PayloadTimeout       time.Duration
	ExecutionTimeout     time.Duration
	ResponseWriteTimeout time.Duration

	Budget *resource.Budget
}

// DefaultClientServerOptions returns provisional development policies without
// I/O, allocation reservations, or listener activation. Budget remains borrowed.
func DefaultClientServerOptions(budget *resource.Budget) ClientServerOptions {
	return ClientServerOptions{
		ListenAddress:        "127.0.0.1:0",
		MaxConnections:       32,
		HeaderTimeout:        30 * time.Second,
		PayloadTimeout:       5 * time.Second,
		ExecutionTimeout:     5 * time.Second,
		ResponseWriteTimeout: 5 * time.Second,
		Budget:               budget,
	}
}

func prepareClientServerOptions(opts ClientServerOptions) (ClientServerOptions, error) {
	if err := validateClientServerOptions(opts); err != nil {
		return ClientServerOptions{}, err
	}
	return opts, nil
}

func validateClientServerOptions(opts ClientServerOptions) error {
	if opts.Budget == nil {
		return fmt.Errorf("%w: client listener missing budget", ErrInvalidOptions)
	}
	if opts.MaxConnections == 0 || opts.MaxConnections > uint64(^uint(0)>>1) {
		return fmt.Errorf("%w: invalid client connection limit", ErrInvalidOptions)
	}
	if _, err := netip.ParseAddrPort(opts.ListenAddress); err != nil {
		return fmt.Errorf("%w: client listen address: %w", ErrInvalidOptions, err)
	}
	for _, duration := range []struct {
		name  string
		value time.Duration
	}{
		{"header timeout", opts.HeaderTimeout},
		{"payload timeout", opts.PayloadTimeout},
		{"execution timeout", opts.ExecutionTimeout},
		{"response write timeout", opts.ResponseWriteTimeout},
	} {
		if duration.value <= 0 {
			return fmt.Errorf("%w: nonpositive client %s", ErrInvalidOptions, duration.name)
		}
	}
	return nil
}
