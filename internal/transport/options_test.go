package transport

import (
	"errors"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"go-kvdb/internal/resource"
)

func TestDefaultOptions(t *testing.T) {
	budget := optionsBudget(t)
	got := DefaultOptions(budget)
	want := Options{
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
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("defaults=%+v want=%+v", got, want)
	}
	if DefaultOptions(nil).Budget != nil {
		t.Fatal("defaults constructed a budget")
	}
	assertFrameBudget(t, budget, 0, 0)

	// Defaults require an explicit node identity.
	if err := validateOptions(got); !errors.Is(err, ErrInvalidOptions) {
		t.Fatal("zero local ID accepted")
	}
	got.LocalID = 1
	if err := validateOptions(got); err != nil {
		t.Fatal(err)
	}
}

func TestOptionsValidation(t *testing.T) {
	tests := []struct {
		name   string
		change func(*Options)
	}{
		{"zero local ID", func(o *Options) { o.LocalID = 0 }},
		{"missing budget", func(o *Options) { o.Budget = nil }},
		{"zero peer limit", func(o *Options) { o.MaxPeers = 0 }},
		{"zero inbound limit", func(o *Options) {
			o.MaxInboundConnections = 0
		}},
		{"unrepresentable peer limit", func(o *Options) {
			o.MaxPeers = ^uint64(0)
		}},
		{"unrepresentable inbound limit", func(o *Options) {
			o.MaxInboundConnections = ^uint64(0)
		}},
		{"peer count", func(o *Options) {
			o.MaxPeers = 1
			o.Peers = append(o.Peers, PeerConfig{3, "127.0.0.1:9003"})
		}},
		{"zero peer ID", func(o *Options) { o.Peers[0].NodeID = 0 }},
		{"self peer", func(o *Options) { o.Peers[0].NodeID = o.LocalID }},
		{"duplicate peer", func(o *Options) {
			o.Peers = append(o.Peers, o.Peers[0])
		}},
		{"listen hostname", func(o *Options) {
			o.ListenAddress = "localhost:9001"
		}},
		{"listen missing port", func(o *Options) {
			o.ListenAddress = "127.0.0.1"
		}},
		{"listen missing IP", func(o *Options) {
			o.ListenAddress = ":9001"
		}},
		{"listen overflow port", func(o *Options) {
			o.ListenAddress = "127.0.0.1:65536"
		}},
		{"listen unbracketed IPv6", func(o *Options) {
			o.ListenAddress = "::1:9001"
		}},
		{"peer hostname", func(o *Options) {
			o.Peers[0].Address = "localhost:9002"
		}},
		{"peer zero port", func(o *Options) {
			o.Peers[0].Address = "127.0.0.1:0"
		}},
		{"peer missing address", func(o *Options) {
			o.Peers[0].Address = ""
		}},
		{"peer negative port", func(o *Options) {
			o.Peers[0].Address = "127.0.0.1:-1"
		}},
		{"peer service name", func(o *Options) {
			o.Peers[0].Address = "127.0.0.1:http"
		}},
		{"reversed backoff", func(o *Options) {
			o.ReconnectInitialBackoff = o.ReconnectMaxBackoff + 1
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			opts := validOptionsForTest(t)
			test.change(&opts)
			prepared, err := prepareOptions(opts)
			if !errors.Is(err, ErrInvalidOptions) ||
				!reflect.DeepEqual(prepared, Options{}) {
				t.Fatalf("options=%+v error=%v", prepared, err)
			}
		})
	}

	// Every timeout and backoff rejects both zero and negative durations.
	for field := 0; field < 7; field++ {
		for _, value := range []time.Duration{0, -time.Nanosecond} {
			opts := validOptionsForTest(t)
			fields := []*time.Duration{
				&opts.DialTimeout,
				&opts.ExchangeTimeout,
				&opts.HeaderTimeout,
				&opts.PayloadTimeout,
				&opts.ResponseWriteTimeout,
				&opts.ReconnectInitialBackoff,
				&opts.ReconnectMaxBackoff,
			}
			*fields[field] = value
			if err := validateOptions(opts); !errors.Is(err, ErrInvalidOptions) {
				t.Fatalf("duration field=%d value=%v error=%v", field, value, err)
			}
		}
	}
}

func TestOptionsValidBoundariesAndOwnership(t *testing.T) {
	for _, listen := range []string{
		"127.0.0.1:0", "[::1]:0", "0.0.0.0:0", "[::]:0",
	} {
		opts := validOptionsForTest(t)
		opts.ListenAddress = listen
		opts.MaxPeers = 1
		opts.MaxInboundConnections = 1
		opts.Peers[0].Address = "[::1]:65535"
		opts.ReconnectMaxBackoff = opts.ReconnectInitialBackoff

		before := append([]PeerConfig(nil), opts.Peers...)
		prepared, err := prepareOptions(opts)
		if err != nil {
			t.Fatal(err)
		}
		if prepared.Budget != opts.Budget ||
			!reflect.DeepEqual(opts.Peers, before) {
			t.Fatal("preparation replaced budget or modified input")
		}

		opts.Peers[0].Address = "127.0.0.1:1234"
		if prepared.Peers[0].Address != "[::1]:65535" {
			t.Fatal("prepared options retained caller's peer slice")
		}
		prepared.Peers[0].NodeID = 99
		if opts.Peers[0].NodeID != 2 {
			t.Fatal("prepared peer mutation changed caller configuration")
		}
		assertFrameBudget(t, opts.Budget, 0, 0)
	}

	opts := validOptionsForTest(t)
	opts.Peers = nil
	if _, err := prepareOptions(opts); err != nil {
		t.Fatal("empty peer list rejected")
	}
}

func TestExchangeErrorInspection(t *testing.T) {
	cause := &net.OpError{
		Op: "read", Net: "tcp", Err: io.ErrUnexpectedEOF,
	}
	for _, uncertain := range []bool{false, true} {
		err := &ExchangeError{
			MayHaveReachedPeer: uncertain,
			Err:                cause,
		}
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal("underlying cause concealed")
		}
		var networkError *net.OpError
		if !errors.As(err, &networkError) || networkError != cause {
			t.Fatal("typed cause concealed")
		}
		var exchangeError *ExchangeError
		if !errors.As(err, &exchangeError) || exchangeError != err {
			t.Fatal("exchange classification concealed")
		}
		if !strings.Contains(err.Error(), "exchange failed") {
			t.Fatal("missing diagnostic description")
		}
	}

	var nilError *ExchangeError
	if nilError.Unwrap() != nil || nilError.Error() == "" {
		t.Fatal("invalid nil-error behavior")
	}
	zero := &ExchangeError{}
	if zero.Unwrap() != nil || zero.Error() == "" {
		t.Fatal("invalid zero-error behavior")
	}
}

func optionsBudget(t *testing.T) *resource.Budget {
	t.Helper()
	budget, err := resource.NewBudget(1<<20, 64)
	if err != nil {
		t.Fatal(err)
	}
	return budget
}

func validOptionsForTest(t *testing.T) Options {
	t.Helper()
	opts := DefaultOptions(optionsBudget(t))
	opts.LocalID = 1
	opts.Peers = []PeerConfig{
		{NodeID: 2, Address: "127.0.0.1:9002"},
	}
	return opts
}
