// Package client executes canonical commands with bounded discovery and retries.
package client

import (
	"fmt"
	"net/netip"
	"time"

	"go-kvdb/internal/resource"
)

// Options configures a synchronous canonical-command client. Addresses must
// identify client listeners in the same trusted cluster, not peer listeners.
// Supply all three node addresses for discovery across leader changes.
// Each address must contain a numeric IP and explicit nonzero port.
// Configuration validation cannot establish remote database identity.
//
// Budget is borrowed; create it with resource.NewBudget. Client construction
// will check initialization and current header capacity. Structural validation
// does not reserve buffers or prove availability for subsequent operations.
// Callers must not mutate Addresses concurrently with construction.
type Options struct {
	Addresses []string

	// MaxAttempts includes the initial attempt and failed dials.
	MaxAttempts uint64
	// AttemptTimeout bounds dialing plus the complete write/read exchange.
	// DialTimeout is additionally bounded by the remaining attempt deadline.
	DialTimeout    time.Duration
	AttemptTimeout time.Duration
	RetryBackoff   time.Duration

	Budget *resource.Budget
}

// DefaultOptions returns provisional development policies without I/O or
// reservations. Addresses remain unset and must be supplied before construction.
func DefaultOptions(budget *resource.Budget) Options {
	return Options{
		MaxAttempts:    3,
		DialTimeout:    time.Second,
		AttemptTimeout: 5 * time.Second,
		RetryBackoff:   100 * time.Millisecond,
		Budget:         budget,
	}
}

// prepareOptions validates before copying the bounded address slice. Strings
// are immutable values; only the independently owned slice needs copying.
func prepareOptions(opts Options) (Options, error) {
	if err := validateOptions(opts); err != nil {
		return Options{}, err
	}
	addresses := make([]string, len(opts.Addresses))
	copy(addresses, opts.Addresses)
	opts.Addresses = addresses[:len(addresses):len(addresses)]
	return opts, nil
}

func validateOptions(opts Options) error {
	if opts.Budget == nil {
		return fmt.Errorf("%w: missing budget", ErrInvalidOptions)
	}
	if len(opts.Addresses) == 0 || len(opts.Addresses) > 3 {
		return fmt.Errorf("%w: configure one through three node addresses", ErrInvalidOptions)
	}
	if opts.MaxAttempts == 0 || opts.MaxAttempts > uint64(^uint(0)>>1) {
		return fmt.Errorf("%w: invalid attempt limit", ErrInvalidOptions)
	}
	for _, duration := range []struct {
		name  string
		value time.Duration
	}{
		{"dial timeout", opts.DialTimeout},
		{"attempt timeout", opts.AttemptTimeout},
		{"retry backoff", opts.RetryBackoff},
	} {
		if duration.value <= 0 {
			return fmt.Errorf("%w: nonpositive %s", ErrInvalidOptions, duration.name)
		}
	}
	seen := make(map[netip.AddrPort]struct{}, len(opts.Addresses))
	for index, text := range opts.Addresses {
		address, err := netip.ParseAddrPort(text)
		if err != nil {
			return fmt.Errorf("%w: address %d: %w", ErrInvalidOptions, index, err)
		}
		if address.Port() == 0 {
			return fmt.Errorf("%w: address %d has port zero", ErrInvalidOptions, index)
		}
		if _, exists := seen[address]; exists {
			return fmt.Errorf("%w: duplicate node address", ErrInvalidOptions)
		}
		seen[address] = struct{}{}
	}
	return nil
}
