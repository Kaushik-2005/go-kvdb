package server

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage"
	"go-kvdb/internal/storage/wal"
	"go-kvdb/internal/transport"
)

// ReplicationSnapshotOptions enables snapshot recovery and explicit capture.
// EnableCompaction additionally enables checkpoint recovery and installation.
// Profile and membership expectations come from the KV implementation and
// node configuration. Snapshots remain explicitly triggered by the caller.
type ReplicationSnapshotOptions struct {
	// EnableCompaction enables checkpoints, prefix collection and installation.
	// All members must use this policy together.
	EnableCompaction      bool
	MaxPublishedSnapshots uint64
}

// ReplicationNodeOptions configures one member of a static three-node group.
// Identities and membership must remain stable across restart; incarnation
// must be fresh within the persistence-completion routing domain.
//
// Writer limits and MaxLogCommandBytes are explicit local capacities, not
// throughput targets. Writer.Budget, Transport.Budget and Client.Budget (when
// configured) must be nil. The coordinator creates and shares one budget.
// Transport peers must identify
// exactly the two remote members. Membership is trusted configuration; the
// replicated journal does not independently persist or validate membership.
type ReplicationNodeOptions struct {
	DatabaseID  [16]byte
	LocalID     raft.NodeID
	Members     [3]raft.NodeID
	Incarnation uint64

	Transport transport.Options
	Writer    wal.RaftWriterOptions

	// Client opts into a separate database listener and requires KV application.
	// Nil preserves peer-only operation. Options are copied during construction;
	// callers must not mutate them concurrently with construction.
	Client *transport.ClientServerOptions

	// Snapshots nil preserves legacy startup. Recovery requires KV application.
	// The configuration is copied; do not mutate it during construction.
	Snapshots *ReplicationSnapshotOptions

	TickInterval           time.Duration
	RPCTimeout             time.Duration
	ElectionMinTicks       uint64
	ElectionMaxTicks       uint64
	HeartbeatIntervalTicks uint64
	MaxQueuedEvents        uint64
	MaxLogCommandBytes     uint64
	MaxOwnedBytes          uint64
	MaxReservations        uint64

	// EnableKVApplication applies committed commands using the existing KV
	// profile. False preserves replication-only operation. The profile is a
	// trusted configuration/implementation contract. Snapshot profile metadata
	// must match that implementation.
	// Execute requires this option. It submits canonical commands through
	// Raft; it does not expose direct KV inspection. Client independently opts
	// into network command execution.
	EnableKVApplication bool

	// Optional deterministic selector, exclusively called during construction
	// and by the core owner. It must not block, reenter, or perform I/O.
	NextElectionTimeout func() uint64
}

// ReplicationNode owns replicated storage, a private logical log, a driver,
// and peer transport. It exposes consensus inspection and, with KV application
// enabled, logged command execution. A separate client listener is opt-in;
// there is no direct KV read API. KV application is explicitly opt-in.
// Methods may be called concurrently after successful construction.
type ReplicationNode struct {
	noCopy serverNoCopy

	driver   *raftDriver
	endpoint *transport.Endpoint
	client   *transport.ClientServer
	state    *storage.ReplicatedStorage
	log      *raftLogBuffer
	kvState  *kv.State
	budget   *resource.Budget

	once     sync.Once
	closeErr error
}

// InitializeReplicationNode initializes an existing empty directory and
// activates replication only after durable initialization and composition.
func InitializeReplicationNode(ctx context.Context, path string, opts ReplicationNodeOptions) (*ReplicationNode, error) {
	return openReplicationNode(ctx, path, opts, true)
}

// OpenReplicationNode validates and recovers a replicated journal, then
// activates a follower. Journal recovery alone does not establish commitment
// or apply commands. After activation, peer messages may confirm commitment.
// Opt-in snapshots restore a validated applied prefix and its retained results;
// journal entries above that prefix still require protocol commitment.
// Standalone and election-only formats are not migrated.
func OpenReplicationNode(ctx context.Context, path string, opts ReplicationNodeOptions) (*ReplicationNode, error) {
	return openReplicationNode(ctx, path, opts, false)
}

func prepareReplicationNode(opts ReplicationNodeOptions) (raftDriverOptions, error) {
	if opts.Client != nil && (!opts.EnableKVApplication || opts.Client.Budget != nil) {
		return raftDriverOptions{}, errInvalidDriverOptions
	}
	w := opts.Writer
	maxInt := uint64(^uint(0) >> 1)
	if opts.Snapshots != nil && (!opts.EnableKVApplication ||
		opts.Snapshots.MaxPublishedSnapshots == 0 || opts.Snapshots.MaxPublishedSnapshots > maxInt) {
		return raftDriverOptions{}, errInvalidDriverOptions
	}
	if w.Budget != nil || opts.MaxLogCommandBytes == 0 ||
		w.SegmentTarget < wal.MinRaftSegmentTarget || w.SegmentTarget > uint64(1<<63-1) ||
		w.MaxSegments == 0 || w.MaxSegments > maxInt ||
		w.MaxJournalBytes < wal.RaftFileHeaderSize ||
		w.MaxLogicalEntries == 0 || w.MaxLogicalEntries > maxInt/8 ||
		w.MaxDirectoryEntries < 4 || w.MaxDirectoryEntries > maxInt ||
		w.MaxTemporaryArtifacts == 0 {
		return raftDriverOptions{}, errInvalidDriverOptions
	}
	// Reuse existing membership, peer, timing and selector validation without
	// changing the public election-only coordinator or its storage format.
	prepared, err := prepareElectionNode(ElectionNodeOptions{
		DatabaseID: opts.DatabaseID, LocalID: opts.LocalID,
		Members: opts.Members, Incarnation: opts.Incarnation,
		Transport: opts.Transport, TickInterval: opts.TickInterval,
		RPCTimeout: opts.RPCTimeout, ElectionMinTicks: opts.ElectionMinTicks,
		ElectionMaxTicks: opts.ElectionMaxTicks, HeartbeatIntervalTicks: opts.HeartbeatIntervalTicks,
		MaxQueuedEvents: opts.MaxQueuedEvents, MaxDirectoryEntries: w.MaxDirectoryEntries,
		MaxOwnedBytes: opts.MaxOwnedBytes, MaxReservations: opts.MaxReservations,
		NextElectionTimeout: opts.NextElectionTimeout,
	})
	if err != nil {
		return raftDriverOptions{}, err
	}
	prepared.Core.AppendNoopOnElection = true
	prepared.EnableCompaction = opts.Snapshots != nil && opts.Snapshots.EnableCompaction
	if prepared.EnableCompaction && (opts.Snapshots.MaxPublishedSnapshots < 2 || w.MaxTemporaryArtifacts < 2) {
		return raftDriverOptions{}, errInvalidDriverOptions
	}
	return prepared, nil
}

func openReplicationNode(ctx context.Context, path string, opts ReplicationNodeOptions, initialize bool) (result *ReplicationNode, resultErr error) {
	if ctx == nil || path == "" {
		return nil, errInvalidDriverOptions
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts.Client != nil {
		copied := *opts.Client
		opts.Client = &copied
	}
	if opts.Snapshots != nil {
		copied := *opts.Snapshots
		opts.Snapshots = &copied
	}
	driverOptions, err := prepareReplicationNode(opts)
	if err != nil {
		return nil, err
	}
	budget, err := resource.NewBudget(opts.MaxOwnedBytes, opts.MaxReservations)
	if err != nil {
		return nil, err
	}
	node := &ReplicationNode{budget: budget}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, node.Close())
			result = nil
		}
	}()
	driverOptions.Budget = budget
	if opts.EnableKVApplication {
		node.kvState, err = kv.NewState(budget)
		if err != nil {
			return nil, err
		}
	}
	node.log, err = newRaftLogBuffer(budget, opts.Writer.MaxLogicalEntries, opts.MaxLogCommandBytes)
	if err != nil {
		return nil, err
	}

	// The listener detects predictable transport failures before database
	// mutation. Its handlers remain unavailable until the driver is published.
	var installed atomic.Pointer[raftDriver]
	handler := &raftReplicationProtocolHandler{
		raftProtocolHandler: raftProtocolHandler{localID: uint64(opts.LocalID), driver: installed.Load},
		appendEntries:       func() raftAppendEntriesReceiver { return installed.Load() },
	}
	network := opts.Transport
	network.LocalID, network.Budget = uint64(opts.LocalID), budget
	var peerHandler transport.RequestHandler = handler
	if driverOptions.EnableCompaction {
		peerHandler = &raftSnapshotProtocolHandler{raftReplicationProtocolHandler: handler, receiver: func() raftSnapshotReceiver { return installed.Load() }}
	}
	node.endpoint, err = transport.ListenRaft(network, peerHandler)
	if err != nil {
		return nil, err
	}
	// Bind both listeners before storage mutation. A separate readiness gate
	// prevents client callbacks from reading driver fields during construction.
	var clientReady atomic.Bool
	if opts.Client != nil {
		clientOptions := *opts.Client
		clientOptions.Budget = budget
		node.client, err = transport.ListenClient(clientOptions, &replicationClientHandler{
			ready: &clientReady, execute: node.Execute,
		})
		if err != nil {
			return nil, err
		}
	}
	storageOptions := storage.ReplicatedOptions{
		DatabaseID: opts.DatabaseID, NodeID: uint64(opts.LocalID), Writer: opts.Writer,
	}
	storageOptions.Writer.Budget = budget
	if opts.Snapshots != nil {
		members := driverOptions.Core.Members
		storageOptions.Snapshots = &storage.ReplicatedSnapshotOptions{
			EnableCompaction:      opts.Snapshots.EnableCompaction,
			ProfileID:             1,
			Members:               [3]uint64{uint64(members[0]), uint64(members[1]), uint64(members[2])},
			MaxPublishedSnapshots: opts.Snapshots.MaxPublishedSnapshots,
		}
	}
	if initialize {
		// Validate the proposed empty follower before durable initialization.
		if _, err := raft.NewNode(driverOptions.Core, raft.HardState{}, node.log); err != nil {
			return nil, errors.Join(errInvalidDriverOptions, err)
		}
		node.state, err = storage.InitializeReplicated(ctx, path, storageOptions)
	} else {
		driverOptions.RecoveredApplied, err = node.recoverReplication(ctx, path, storageOptions, driverOptions)
	}
	if err != nil {
		return nil, err
	}
	// Recovery may have replaced the private empty state. Bind the applier
	// only now, before publishing a driver or opening client admission.
	if opts.EnableKVApplication {
		driverOptions.Applier, err = newRaftKVApplier(node.kvState)
		if err != nil {
			return nil, err
		}
	}
	if opts.Snapshots != nil {
		driverOptions.Snapshotter = &raftNodeSnapshotCapturer{
			state:             node.kvState,
			store:             node.state,
			log:               node.log,
			lastPublished:     driverOptions.RecoveredApplied.LastIndex,
			compactionEnabled: opts.Snapshots.EnableCompaction,
		}
	}
	adapter, err := newRaftStorageAdapter(node.state, node.log)
	if err != nil {
		return nil, err
	}
	if opts.Snapshots != nil {
		capturer := driverOptions.Snapshotter.(*raftNodeSnapshotCapturer)
		capturer.adapter = adapter
		applier := driverOptions.Applier.(*raftKVApplier)
		capturer.onRestore = func(next *kv.State) { old := node.kvState; node.kvState = next; applier.state = next; old.Close() }
	}
	client, err := newRaftReplicationProtocolClient(opts.LocalID, node.endpoint, budget)
	if err != nil {
		return nil, err
	}
	node.driver, err = newRaftDriver(driverOptions, adapter, adapter, client)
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
	clientReady.Store(true)
	return node, nil
}

func (n *ReplicationNode) recoverReplication(
	ctx context.Context,
	path string,
	opts storage.ReplicatedOptions,
	driverOptions raftDriverOptions,
) (applied raft.LogMetadata, resultErr error) {
	recovery, err := storage.BeginReplicatedRecovery(ctx, path, opts)
	if err != nil {
		return raft.LogMetadata{}, err
	}
	var restored *kv.State
	var durable *storage.ReplicatedStorage
	sink := raftSnapshotRestoreSink{budget: n.budget}
	defer func() {
		sink.Close()
		if resultErr != nil {
			restored.Close()
			resultErr = errors.Join(resultErr, durable.Close())
		}
		resultErr = errors.Join(resultErr, recovery.Close())
		if resultErr != nil {
			applied = raft.LogMetadata{}
		}
	}()
	hard, err := recovery.HardState()
	if err != nil {
		return raft.LogMetadata{}, err
	}
	baseIndex, baseTerm, err := recovery.RecoveredLogBoundary()
	if err != nil {
		return raft.LogMetadata{}, err
	}
	n.log.boundary = raft.LogMetadata{LastIndex: raft.LogIndex(baseIndex), LastTerm: raft.Term(baseTerm)}
	if err := recovery.Scan(ctx, func(view wal.RaftMutationView) error {
		mutation := view.Mutation
		entry := raft.Entry{
			Index: raft.LogIndex(mutation.ReplacementIndex), Term: raft.Term(mutation.EntryTerm),
			Command: mutation.Command,
		}
		switch mutation.Kind {
		case wal.RaftEntryCommand:
			entry.Kind = raft.EntryCommand
		case wal.RaftEntryNoop:
			entry.Kind = raft.EntryNoop
		default:
			return errDriverInvariant
		}
		prepared, err := n.log.prepare(raft.Term(hard.Term), raft.LogIndex(baseIndex), raft.LogMutation{
			From: entry.Index, Entries: []raft.Entry{entry},
		})
		if err != nil {
			return err
		}
		defer prepared.abort()
		return n.log.install(prepared)
	}); err != nil {
		return raft.LogMetadata{}, err
	}
	selected, found, err := recovery.RecoveredSnapshot()
	if err != nil {
		return raft.LogMetadata{}, err
	}
	if found {
		if n.kvState == nil {
			return raft.LogMetadata{}, errInvalidDriverOptions
		}
		info, err := recovery.ReadSnapshot(ctx, &sink)
		if err != nil {
			return raft.LogMetadata{}, err
		}
		if info != selected {
			return raft.LogMetadata{}, errDriverInvariant
		}
		applied = raft.LogMetadata{
			LastIndex: raft.LogIndex(selected.Header.LastIncludedIndex),
			LastTerm:  raft.Term(selected.Header.LastIncludedTerm),
		}
	}
	// Validate membership eligibility, hard state and private log before any
	// recovery repair. The temporary core emits no events or external effects.
	construct := raft.NewNodeWithSnapshot
	if driverOptions.EnableCompaction {
		construct = raft.NewNodeWithCheckpoint
	}
	if _, err := construct(driverOptions.Core, raft.HardState{
		Term: raft.Term(hard.Term), VotedFor: raft.NodeID(hard.VotedFor),
	}, n.log, applied); err != nil {
		return raft.LogMetadata{}, errors.Join(errInvalidDriverOptions, err)
	}
	durable, err = recovery.Finish(ctx)
	if err != nil {
		return raft.LogMetadata{}, err
	}
	if found {
		restored, err = sink.restore.Finish()
		if err != nil {
			return raft.LogMetadata{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return raft.LogMetadata{}, err
	}
	// All remaining work is ownership transfer. No driver can access either
	// state before its later construction and admission gates.
	if restored != nil {
		n.kvState.Close()
		n.kvState = restored
		restored = nil
	}
	n.state = durable
	durable = nil
	return applied, nil
}

// Addr returns the peer listener address, not a client database address.
func (n *ReplicationNode) Addr() (string, error) {
	if n == nil {
		return "", errDriverUnavailable
	}
	return n.endpoint.Addr()
}

// Inspect returns the last published consensus snapshot. Recovery restores
// zero commit/applied indexes, or a validated/restored snapshot boundary;
// subsequent protocol processing may advance commitment and application.
func (n *ReplicationNode) Inspect() (raft.Snapshot, error) {
	if n == nil {
		return raft.Snapshot{}, errDriverUnavailable
	}
	return n.driver.Inspect()
}

// Close stops client admission and joins handlers, then joins the driver and
// its persistence/workers, closes peer transport, releases KV state and the
// logical log, then closes storage and directory
// ownership. KV state must outlive the driver's last application completion.
// Concurrent and repeated callers observe the same cleanup result.
func (n *ReplicationNode) Close() error {
	if n == nil {
		return nil
	}
	n.once.Do(func() {
		n.closeErr = errors.Join(n.closeErr, n.client.Close())
		n.closeErr = errors.Join(n.closeErr, n.driver.Close())
		n.closeErr = errors.Join(n.closeErr, n.endpoint.Close())
		n.kvState.Close()
		n.log.Close()
		n.closeErr = errors.Join(n.closeErr, n.state.Close())
		if n.budget.UsedBytes() != 0 || n.budget.Outstanding() != 0 {
			n.closeErr = errors.Join(n.closeErr, errDriverInvariant)
		}
	})
	return n.closeErr
}
