package transport

import (
	"fmt"
	"net/netip"
	"time"

	"go-kvdb/internal/resource"
)

// PeerConfig identifies one statically configured remote peer.
// Address must be a numeric IP address with an explicit nonzero port.
type PeerConfig struct {
	NodeID  uint64
	Address string
}

// Options configures a transport endpoint.
//
// The endpoint copies Peers during construction. Callers must not mutate
// the supplied slice concurrently with construction.
//
// Budget is borrowed and must have been created with resource. NewBudget.
// A nonnil zero-value budget is detected by construction-time acquisition.
type Options struct {
	LocalID               uint64
	ListenAddress         string
	Peers                 []PeerConfig
	MaxPeers              uint64
	MaxInboundConnections uint64

	DialTimeout          time.Duration
	ExchangeTimeout      time.Duration
	HeaderTimeout        time.Duration
	PayloadTimeout       time.Duration
	ResponseWriteTimeout time.Duration

	ReconnectInitialBackoff time.Duration
	ReconnectMaxBackoff     time.Duration

	Budget *resource.Budget
}

// DefaultOptions returns initial local policies without I/O or reservations.
//
// LocalID remains zero and must be supplies by the caller.
// An empty peer list is valid. Listen port zero requires an assigned port.
func DefaultOptions(budget *resource.Budget) Options {
	return Options{
		ListenAddress:         "127.0.0.1:0",
		MaxPeers:              16,
		MaxInboundConnections: 32,
		DialTimeout:           3 * time.Second,
		ExchangeTimeout:       5 * time.Second,
		HeaderTimeout:         30 * time.Second,
		PayloadTimeout:        5 * time.Second,
		ResponseWriteTimeout:  5 * time.Second,

		ReconnectInitialBackoff: 250 * time.Millisecond,
		ReconnectMaxBackoff:     5 * time.Second,
		Budget:                  budget,
	}
}

// prepareOptions validates before copying any peer slice.
// The returned options retain the borrowed budget, but own their peer list.
func prepareOptions(opts Options) (Options, error) {
	if err := validateOptions(opts); err != nil {
		return Options{}, err
	}

	if len(opts.Peers) != 0 {
		peers := make([]PeerConfig, len(opts.Peers))
		copy(peers, opts.Peers)
		opts.Peers = peers
	} else {
		opts.Peers = nil
	}
	return opts, nil
}

func validateOptions(opts Options) error {
	if opts.LocalID == 0 {
		return fmt.Errorf("%w: local node ID is zero", ErrInvalidOptions)
	}
	if opts.Budget == nil {
		return fmt.Errorf("%w: missing budget", ErrInvalidOptions)
	}

	maxInt := uint64(^uint(0) >> 1)
	if opts.MaxPeers == 0 || opts.MaxPeers > maxInt {
		return fmt.Errorf("%w: invalid peer limit", ErrInvalidOptions)
	}
	if opts.MaxInboundConnections == 0 ||
		opts.MaxInboundConnections > maxInt {
		return fmt.Errorf("%w: invalid inbound limit", ErrInvalidOptions)
	}
	if uint64(len(opts.Peers)) > opts.MaxPeers {
		return fmt.Errorf("%w: peer count exceeds limit", ErrInvalidOptions)
	}

	durations := []struct {
		name  string
		value time.Duration
	}{
		{"dial timeout", opts.DialTimeout},
		{"exchange timeout", opts.ExchangeTimeout},
		{"header timeout", opts.HeaderTimeout},
		{"payload timeout", opts.PayloadTimeout},
		{"response write timeout", opts.ResponseWriteTimeout},
		{"initial reconnect backoff", opts.ReconnectInitialBackoff},
		{"maximum reconnect backoff", opts.ReconnectMaxBackoff},
	}
	for _, duration := range durations {
		if duration.value <= 0 {
			return fmt.Errorf(
				"%w: nonpositive %s", ErrInvalidOptions, duration.name,
			)
		}
	}
	if opts.ReconnectInitialBackoff > opts.ReconnectMaxBackoff {
		return fmt.Errorf("%w: reversed backoff bounds", ErrInvalidOptions)
	}

	if _, err := netip.ParseAddrPort(opts.ListenAddress); err != nil {
		return fmt.Errorf("%w: listen address: %w", ErrInvalidOptions, err)
	}

	// Count was bounded before allocating validation bookkeeping.
	seen := make(map[uint64]struct{}, len(opts.Peers))
	for i, peer := range opts.Peers {
		if peer.NodeID == 0 || peer.NodeID == opts.LocalID {
			return fmt.Errorf(
				"%w: peer %d has an invalid node ID", ErrInvalidOptions, i,
			)
		}
		if _, exists := seen[peer.NodeID]; exists {
			return fmt.Errorf(
				"%w: duplicate peer node ID %d", ErrInvalidOptions, peer.NodeID,
			)
		}

		address, err := netip.ParseAddrPort(peer.Address)
		if err != nil {
			return fmt.Errorf(
				"%w: peer %d address: %w", ErrInvalidOptions, i, err,
			)
		}
		if address.Port() == 0 {
			return fmt.Errorf(
				"%w: peer %d has port zero", ErrInvalidOptions, i,
			)
		}
		seen[peer.NodeID] = struct{}{}
	}
	return nil
}
