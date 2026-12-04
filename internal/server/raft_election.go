package server

import (
	"context"
	"crypto/rand"
	"errors"
	"math/big"
	mathrand "math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage"
	"go-kvdb/internal/transport"
)

// ElectionNodeOptions configures a static three-member election-only node.
// DatabaseID, LocalID and Members must be stable across restart. Incarnation
// must be positive and distinct from previous live instances of this node.
// Transport peers must match the two remote members. Budget is created once
// by the node; Transport.Budget must be nil. No KV or replicated log is opened.
type ElectionNodeOptions struct {
	DatabaseID             [16]byte
	LocalID                raft.NodeID
	Members                [3]raft.NodeID
	Incarnation            uint64
	Transport              transport.Options
	TickInterval           time.Duration
	RPCTimeout             time.Duration
	ElectionMinTicks       uint64
	ElectionMaxTicks       uint64
	HeartbeatIntervalTicks uint64
	MaxQueuedEvents        uint64
	MaxDirectoryEntries    uint64
	MaxOwnedBytes          uint64
	MaxReservations        uint64
	// Optional deterministic selector, exclusively called by the owner after
	// construction. It must not block, reenter the node, or perform I/O.
	NextElectionTimeout func() uint64
}

// DefaultElectionNodeOptions returns provisional timing and resource policies.
// Identity, membership, peer addresses and incarnation remain required.
func DefaultElectionNodeOptions() ElectionNodeOptions {
	d := defaultRaftDriverOptions()
	return ElectionNodeOptions{
		Transport:    transport.DefaultOptions(nil),
		TickInterval: d.TickInterval, RPCTimeout: d.RPCTimeout,
		ElectionMinTicks: d.ElectionMinTicks, ElectionMaxTicks: d.ElectionMaxTicks,
		HeartbeatIntervalTicks: d.Core.HeartbeatIntervalTicks,
		MaxQueuedEvents:        d.MaxQueuedEvents, MaxDirectoryEntries: 128,
		MaxOwnedBytes: 272 << 20, MaxReservations: 262144,
	}
}

// ElectionNode owns a driver, TCP endpoint, shared budget and election storage.
// It exposes consensus inspection only, not client commands or read authority.
// API methods may be called concurrently. The node must not be copied.
type ElectionNode struct {
	noCopy   serverNoCopy
	driver   *raftDriver
	endpoint *transport.Endpoint
	state    *storage.ElectionState
	budget   *resource.Budget
	once     sync.Once
	closeErr error
}

type electionStoreAdapter struct{ state *storage.ElectionState }

func (a electionStoreAdapter) Current() (raft.HardState, error) {
	s, err := a.state.Current()
	return raft.HardState{Term: raft.Term(s.Term), VotedFor: raft.NodeID(s.VotedFor)}, err
}

func (a electionStoreAdapter) Persist(want raft.HardState) (raft.HardState, error) {
	s, err := a.state.Persist(uint64(want.Term), uint64(want.VotedFor))
	return raft.HardState{Term: raft.Term(s.Term), VotedFor: raft.NodeID(s.VotedFor)}, err
}

type electionEmptyLog struct{}

func (electionEmptyLog) Metadata() raft.LogMetadata                   { return raft.LogMetadata{} }
func (electionEmptyLog) TermAt(index raft.LogIndex) (raft.Term, bool) { return 0, index == 0 }

// InitializeElectionNode initializes an existing empty directory and activates
// election processing only after storage durability and composition succeed.
func InitializeElectionNode(ctx context.Context, path string, opts ElectionNodeOptions) (*ElectionNode, error) {
	return openElectionNode(ctx, path, opts, true)
}

// OpenElectionNode recovers election hard state and starts as a follower.
// It rejects standalone storage and does not replay WAL commands into KV.
func OpenElectionNode(ctx context.Context, path string, opts ElectionNodeOptions) (*ElectionNode, error) {
	return openElectionNode(ctx, path, opts, false)
}

func prepareElectionNode(opts ElectionNodeOptions) (raftDriverOptions, error) {
	if opts.DatabaseID == ([16]byte{}) || opts.MaxDirectoryEntries < 4 ||
		opts.ElectionMinTicks == 0 || opts.ElectionMaxTicks < opts.ElectionMinTicks ||
		opts.MaxDirectoryEntries > uint64(^uint(0)>>1) || opts.MaxOwnedBytes < 120 ||
		opts.MaxReservations < 2 || opts.Transport.Budget != nil ||
		(opts.Transport.LocalID != 0 && opts.Transport.LocalID != uint64(opts.LocalID)) || len(opts.Transport.Peers) != 2 {
		return raftDriverOptions{}, errInvalidDriverOptions
	}
	selector := opts.NextElectionTimeout
	if selector == nil {
		// A local PRNG is seeded before publication. Selection later performs
		// no I/O. Its state is exclusively owned by the driver.
		seed, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 64))
		if err != nil {
			return raftDriverOptions{}, err
		}
		rng := mathrand.New(mathrand.NewPCG(seed.Uint64(), uint64(opts.LocalID)))
		minimum := opts.ElectionMinTicks
		span := opts.ElectionMaxTicks - opts.ElectionMinTicks + 1
		selector = func() uint64 {
			if span == 0 {
				return 0
			}
			return minimum + rng.Uint64N(span)
		}
	}
	d := raftDriverOptions{
		Core: raft.Config{LocalID: opts.LocalID, Members: opts.Members, Incarnation: opts.Incarnation,
			InitialElectionTimeoutTicks: opts.ElectionMinTicks, HeartbeatIntervalTicks: opts.HeartbeatIntervalTicks},
		TickInterval: opts.TickInterval, RPCTimeout: opts.RPCTimeout,
		ElectionMinTicks: opts.ElectionMinTicks, ElectionMaxTicks: opts.ElectionMaxTicks,
		MaxQueuedEvents: opts.MaxQueuedEvents, NextElectionTimeout: selector,
	}
	prepared, err := prepareRaftDriverOptions(d)
	if err != nil {
		return raftDriverOptions{}, err
	}
	for _, member := range prepared.Core.Members {
		if member == opts.LocalID {
			continue
		}
		found := 0
		for _, peer := range opts.Transport.Peers {
			if peer.NodeID == uint64(member) {
				found++
			}
		}
		if found != 1 {
			return raftDriverOptions{}, errInvalidDriverOptions
		}
	}
	initial, err := selectRaftElectionTimeout(prepared)
	if err != nil {
		return raftDriverOptions{}, err
	}
	prepared.Core.InitialElectionTimeoutTicks = initial
	return prepared, nil
}

func openElectionNode(ctx context.Context, path string, opts ElectionNodeOptions, initialize bool) (result *ElectionNode, resultErr error) {
	if ctx == nil || path == "" {
		return nil, errInvalidDriverOptions
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	driverOptions, err := prepareElectionNode(opts)
	if err != nil {
		return nil, err
	}
	budget, err := resource.NewBudget(opts.MaxOwnedBytes, opts.MaxReservations)
	if err != nil {
		return nil, err
	}
	node := &ElectionNode{budget: budget}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, node.Close())
			result = nil
		}
	}()
	// Bind before durable initialization to detect predictable address and
	// transport configuration failures. Requests remain unavailable until Start.
	var installed atomic.Pointer[raftDriver]
	handler := &raftProtocolHandler{localID: uint64(opts.LocalID), driver: installed.Load}
	network := opts.Transport
	network.Budget = budget
	network.LocalID = uint64(opts.LocalID)
	node.endpoint, err = transport.ListenRaft(network, handler)
	if err != nil {
		return nil, err
	}
	stateOptions := storage.ElectionOptions{
		DatabaseID: opts.DatabaseID, NodeID: uint64(opts.LocalID),
		MaxDirectoryEntries: opts.MaxDirectoryEntries, Budget: budget,
	}
	for i, member := range opts.Members {
		stateOptions.Members[i] = uint64(member)
	}
	if initialize {
		node.state, err = storage.InitializeElectionState(ctx, path, stateOptions)
	} else {
		node.state, err = storage.OpenElectionState(ctx, path, stateOptions)
	}
	if err != nil {
		return nil, err
	}
	client, err := newRaftProtocolClient(opts.LocalID, node.endpoint, budget)
	if err != nil {
		return nil, err
	}
	node.driver, err = newRaftDriver(driverOptions, electionEmptyLog{}, electionStoreAdapter{node.state}, client)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	installed.Store(node.driver)
	if err := node.driver.Start(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return node, nil
}

// Addr returns the bound peer address, not a client database address.
func (n *ElectionNode) Addr() (string, error) {
	if n == nil {
		return "", errDriverUnavailable
	}
	return n.endpoint.Addr()
}

// Inspect returns the last published consensus snapshot, even after failure.
func (n *ElectionNode) Inspect() (raft.Snapshot, error) {
	if n == nil {
		return raft.Snapshot{}, errDriverUnavailable
	}
	return n.driver.Inspect()
}

// Close stops the driver and joins its persistence and workers, then closes
// transport and storage. Directory ownership is released last. Concurrent
// callers wait for the same operation and observe its preserved result.
func (n *ElectionNode) Close() error {
	if n == nil {
		return nil
	}
	n.once.Do(func() {
		n.closeErr = errors.Join(n.driver.Close(), n.endpoint.Close(), n.state.Close())
	})
	return n.closeErr
}
