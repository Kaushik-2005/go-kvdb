package server

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"time"

	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
)

var (
	errInvalidDriverOptions = errors.New("server: invalid Raft driver options")
	errDriverNotStarted     = errors.New("server: Raft driver not started")
	errDriverAlreadyStarted = errors.New("server: Raft driver already started")
	errDriverBusy           = errors.New("server: Raft driver busy")
	errDriverUnavailable    = errors.New("server: Raft driver unavailable")
	errDriverInvariant      = errors.New("server: Raft driver invariant violation")
)

type raftDriverOptions struct {
	Core raft.Config

	// Budget is borrowed. Nil preserves election-only operation;
	// full AppendEntries admission and dispatch require an initialized budget.
	Budget *resource.Budget

	// Applier is borrowed and owner-only. Nil disables committed application.
	Applier raftEntryApplier

	// RecoveredApplied is the independently validated/restored snapshot cut.
	// A nonzero cut requires an applier. The complete log remains available.
	RecoveredApplied raft.LogMetadata

	TickInterval     time.Duration
	RPCTimeout       time.Duration
	ElectionMinTicks uint64
	ElectionMaxTicks uint64
	MaxQueuedEvents  uint64

	// The driver exclusively invokes this selector. It must not block,
	// perform I/O, or reenter the driver. Its captured state must not be
	// concurrently modified by another owner.
	NextElectionTimeout func() uint64

	// Snapshotter is borrowed and invoked exclusively by the owner.
	// Nil disables running-node snapshot capture.
	Snapshotter      raftSnapshotCapturer
	EnableCompaction bool
}

// defaultRaftDriverOptions returns explicit development policies.
// Identity, membership, incarnation and the timeout selector remain required.
// It performs no I/O and does not select an election timeout.
func defaultRaftDriverOptions() raftDriverOptions {
	return raftDriverOptions{
		Core: raft.Config{
			InitialElectionTimeoutTicks: 10,
			HeartbeatIntervalTicks:      2,
		},
		TickInterval:     100 * time.Millisecond,
		RPCTimeout:       500 * time.Millisecond,
		ElectionMinTicks: 10,
		ElectionMaxTicks: 20,
		MaxQueuedEvents:  32,
	}
}

// prepareRaftDriverOptions validates local policies and returns a copy with
// sorted membership. It never invokes the timeout selector.
func prepareRaftDriverOptions(
	opts raftDriverOptions,
) (raftDriverOptions, error) {
	if opts.Applier != nil && nilRaftDriverDependency(opts.Applier) {
		return raftDriverOptions{}, errInvalidDriverOptions
	}
	if (opts.RecoveredApplied.LastIndex == 0) != (opts.RecoveredApplied.LastTerm == 0) ||
		(opts.RecoveredApplied.LastIndex != 0 && opts.Applier == nil) {
		return raftDriverOptions{}, errInvalidDriverOptions
	}
	if opts.TickInterval <= 0 || opts.RPCTimeout <= 0 {
		return raftDriverOptions{}, fmt.Errorf(
			"%w: nonpositive tick or RPC duration",
			errInvalidDriverOptions,
		)
	}
	if opts.MaxQueuedEvents == 0 ||
		opts.MaxQueuedEvents > uint64(^uint(0)>>1) {
		return raftDriverOptions{}, fmt.Errorf(
			"%w: invalid event queue capacity",
			errInvalidDriverOptions,
		)
	}
	if opts.NextElectionTimeout == nil {
		return raftDriverOptions{}, fmt.Errorf(
			"%w: missing election timeout selector",
			errInvalidDriverOptions,
		)
	}
	if opts.ElectionMinTicks == 0 ||
		opts.ElectionMaxTicks < opts.ElectionMinTicks ||
		opts.Core.HeartbeatIntervalTicks == 0 ||
		opts.Core.HeartbeatIntervalTicks >= opts.ElectionMinTicks ||
		opts.Core.InitialElectionTimeoutTicks < opts.ElectionMinTicks ||
		opts.Core.InitialElectionTimeoutTicks > opts.ElectionMaxTicks {
		return raftDriverOptions{}, fmt.Errorf(
			"%w: inconsistent election and heartbeat timing",
			errInvalidDriverOptions,
		)
	}
	if opts.Core.LocalID == 0 || opts.Core.Incarnation == 0 {
		return raftDriverOptions{}, fmt.Errorf(
			"%w: zero local identity or incarnation",
			errInvalidDriverOptions,
		)
	}
	if opts.Snapshotter != nil &&
		(nilRaftDriverDependency(opts.Snapshotter) || opts.Applier == nil) {
		return raftDriverOptions{}, errInvalidDriverOptions
	}
	if opts.EnableCompaction {
		if manager, ok := opts.Snapshotter.(raftSnapshotManager); !ok || nilRaftDriverDependency(manager) || opts.Budget == nil {
			return raftDriverOptions{}, errInvalidDriverOptions
		}
	}

	// Config contains a fixed array, so this sorts the local copy.
	slices.Sort(opts.Core.Members[:])
	foundLocal := false
	for i, member := range opts.Core.Members {
		if member == 0 ||
			(i > 0 && member == opts.Core.Members[i-1]) {
			return raftDriverOptions{}, fmt.Errorf(
				"%w: membership requires three distinct positive IDs",
				errInvalidDriverOptions,
			)
		}
		if member == opts.Core.LocalID {
			foundLocal = true
		}
	}
	if !foundLocal {
		return raftDriverOptions{}, fmt.Errorf(
			"%w: local node absent from membership",
			errInvalidDriverOptions,
		)
	}
	if opts.Budget != nil {
		probe, err := opts.Budget.Acquire(1)
		if err != nil {
			return raftDriverOptions{}, errors.Join(errInvalidDriverOptions, err)
		}
		probe.Release()
	}
	return opts, nil
}

// selectRaftElectionTimeout validates every runtime selection.
// An invalid selection is an invariant failure, not a value to clamp.
func selectRaftElectionTimeout(
	opts raftDriverOptions,
) (uint64, error) {
	if opts.NextElectionTimeout == nil {
		return 0, fmt.Errorf(
			"%w: missing runtime timeout selector",
			errDriverInvariant,
		)
	}
	selected := opts.NextElectionTimeout()
	if selected == 0 ||
		selected < opts.ElectionMinTicks ||
		selected > opts.ElectionMaxTicks {
		return 0, fmt.Errorf(
			"%w: election timeout %d outside [%d,%d]",
			errDriverInvariant,
			selected, opts.ElectionMinTicks, opts.ElectionMaxTicks,
		)
	}
	return selected, nil
}

type raftDriverPreparation struct {
	options     raftDriverOptions
	node        *raft.Node
	snapshot    raft.Snapshot
	remotePeers [2]raft.NodeID
}

// prepareRaftDriver validates configuration before invoking dependencies,
// reads confirmed hard state once, and constructs a private ready follower.
//
// It borrows all dependencies, starts no goroutines, and never closes,
// persists, sends, or invokes the timeout selector. The caller must follow
// LogView's controlled-update contract. Log mutations require a store that
// implements raftBatchStore.
func prepareRaftDriver(
	opts raftDriverOptions,
	log raft.LogView,
	store raftHardStateStore,
	peers raftPeerClient,
) (raftDriverPreparation, error) {
	prepared, err := prepareRaftDriverOptions(opts)
	if err != nil {
		return raftDriverPreparation{}, err
	}
	if nilRaftDriverDependency(log) ||
		nilRaftDriverDependency(store) ||
		nilRaftDriverDependency(peers) {
		return raftDriverPreparation{}, fmt.Errorf(
			"%w: nil dependency", errInvalidDriverOptions,
		)
	}
	if prepared.EnableCompaction {
		if client, ok := peers.(raftSnapshotPeerClient); !ok || nilRaftDriverDependency(client) {
			return raftDriverPreparation{}, errInvalidDriverOptions
		}
	}

	confirmed, err := store.Current()
	if err != nil {
		return raftDriverPreparation{}, fmt.Errorf(
			"read confirmed Raft hard state: %w", err,
		)
	}
	construct := raft.NewNodeWithSnapshot
	if prepared.EnableCompaction {
		construct = raft.NewNodeWithCheckpoint
	}
	node, err := construct(prepared.Core, confirmed, log, prepared.RecoveredApplied)
	if err != nil {
		return raftDriverPreparation{}, errors.Join(
			errInvalidDriverOptions, err,
		)
	}
	snapshot, err := node.Inspect()
	if err != nil {
		return raftDriverPreparation{}, errors.Join(
			errDriverInvariant, err,
		)
	}
	if snapshot.Role != raft.RoleFollower ||
		snapshot.Lifecycle != raft.LifecycleReady ||
		snapshot.WorkingHardState != confirmed ||
		snapshot.DurableHardState != confirmed ||
		snapshot.CommitIndex != prepared.RecoveredApplied.LastIndex ||
		snapshot.LastApplied != prepared.RecoveredApplied.LastIndex ||
		(!prepared.EnableCompaction && snapshot.LogBoundary != (raft.LogMetadata{})) ||
		snapshot.ApplyingIndex != 0 {
		return raftDriverPreparation{}, errDriverInvariant
	}

	var remotePeers [2]raft.NodeID
	count := 0
	for _, member := range snapshot.Members {
		if member == snapshot.LocalID {
			continue
		}
		if count == len(remotePeers) {
			return raftDriverPreparation{}, errDriverInvariant
		}
		remotePeers[count] = member
		count++
	}
	if count != len(remotePeers) {
		return raftDriverPreparation{}, errDriverInvariant
	}

	// Snapshot currently contains only scalar values and a fixed array.
	// Revisit ownership if mutable reference fields are added to raft.Snapshot.
	return raftDriverPreparation{
		options:     prepared,
		node:        node,
		snapshot:    snapshot,
		remotePeers: remotePeers,
	}, nil
}

// Detect typed-nil implementations before invoking dependency methods.
func nilRaftDriverDependency(dependency any) bool {
	if dependency == nil {
		return true
	}
	value := reflect.ValueOf(dependency)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface,
		reflect.Map, reflect.Ptr, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

type raftDriverPhase uint8

const (
	driverConstructed raftDriverPhase = iota + 1
	driverRunning
	driverFailed
	driverStopping
	driverClosed
)

// raftDriver owns its core and lifecycle bookkeeping. Dependencies are
// borrowed and remain owned by the coordinator.
//
// Only the owner goroutine accesses node after Start. Inspection reads the
// separately published snapshot. The driver must not be copied.
type raftDriver struct {
	noCopy serverNoCopy

	options     raftDriverOptions
	node        *raft.Node
	store       raftHardStateStore
	peers       raftPeerClient
	remotePeers [2]raft.NodeID

	mu       sync.Mutex
	phase    raftDriverPhase
	snapshot raft.Snapshot
	closeErr error

	// Protected by mu.
	persistPending bool
	capturePending bool

	// Constructed once. Producers use mu for admission.
	inputs chan raftDriverInput

	// The registry is owner-only. Tokens cover complete Submit lifetimes.
	pendingResults *raftPendingResults
	resultSlots    chan struct{}
	resultWait     sync.WaitGroup

	peerJobs        [2]chan raftDriverPeerJob
	peerWork        sync.WaitGroup
	snapshotReplies chan snapshotChunkResult
	transfers       [2]*raftSnapshotTransfer
	lastTransfer    uint64

	// Accessed exclusively by the owner after Start.
	tickTimer  raftDriverTimer
	tickPaused bool

	stop       chan struct{}
	done       chan struct{}
	stopClosed bool

	shutdownCtx context.Context
	cancel      context.CancelFunc
}

// newRaftDriver prepares a private follower and lifecycle resources.
// It starts no goroutines and takes no ownership of borrowed dependencies.
func newRaftDriver(
	opts raftDriverOptions,
	log raft.LogView,
	store raftHardStateStore,
	peers raftPeerClient,
) (*raftDriver, error) {
	preparation, err := prepareRaftDriver(opts, log, store, peers)
	if err != nil {
		return nil, err
	}

	pendingResults, err := newRaftPendingResults(preparation.options.MaxQueuedEvents)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &raftDriver{
		pendingResults: pendingResults,
		resultSlots:    make(chan struct{}, int(preparation.options.MaxQueuedEvents)),
		options:        preparation.options,
		node:           preparation.node,
		store:          store,
		peers:          peers,
		remotePeers:    preparation.remotePeers,
		phase:          driverConstructed,
		snapshot:       preparation.snapshot,
		stop:           make(chan struct{}),
		done:           make(chan struct{}),
		shutdownCtx:    ctx,
		cancel:         cancel,
		peerJobs: [2]chan raftDriverPeerJob{
			make(chan raftDriverPeerJob),
			make(chan raftDriverPeerJob),
		},
		inputs: make(
			chan raftDriverInput,
			int(preparation.options.MaxQueuedEvents),
		),
		snapshotReplies: make(chan snapshotChunkResult, 2),
	}, nil
}

// Start starts the single owner exactly once.
// It is serialized with concurrent Start and Close calls.
func (d *raftDriver) Start() error {
	return d.startWithOwner(d.runOwner)
}

// startWithOwner supplies a narrow lifecycle boundary for controlled tests.
// The owner function runs on the driver's one owner goroutine.
func (d *raftDriver) startWithOwner(owner func() error) error {
	if d == nil {
		return errDriverUnavailable
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if d.stop == nil || d.done == nil || d.phase == 0 {
		return errDriverUnavailable
	}
	if d.phase == driverRunning {
		return errDriverAlreadyStarted
	}
	if d.phase != driverConstructed {
		return errDriverUnavailable
	}
	d.phase = driverRunning
	go d.ownerMain(owner)
	return nil
}

// runOwner owns protocol execution and its logical tick source.
func (d *raftDriver) runOwner() error {
	return d.runOwnerWithTimer(newRaftDriverTimer())
}

// ownerMain records failure, independently signals shutdown, cancels network
// contexts, and announces owner termination. It never closes dependencies.
func (d *raftDriver) ownerMain(owner func() error) {
	d.startRaftPeerWorkers()
	err := owner()
	err = errors.Join(err, d.pendingResults.close())

	d.mu.Lock()
	if err == nil && !d.stopClosed {
		err = fmt.Errorf(
			"%w: owner returned without shutdown",
			errDriverInvariant,
		)
	}
	if err != nil {
		d.closeErr = errors.Join(d.closeErr, err)
		if d.phase != driverStopping {
			d.phase = driverFailed
		}
	}
	d.signalStopLocked()
	d.closeErr = errors.Join(
		d.closeErr,
		d.rejectQueuedRaftInputsLocked(errDriverUnavailable),
	)
	cancel := d.cancel
	d.mu.Unlock()

	// Cancellation runs outside lifecycle bookkeeping.
	cancel()
	d.peerWork.Wait()
	err = d.closeSnapshotTransfers()
	if err != nil {
		d.mu.Lock()
		d.closeErr = errors.Join(d.closeErr, err)
		d.mu.Unlock()
	}
	// Admission stopped under mu before this wait. Admitted Submit callers
	// registered under that same lifecycle boundary and must release results.
	d.resultWait.Wait()

	d.mu.Lock()
	close(d.done)
	d.mu.Unlock()
}

// publishCoreSnapshot is called only by the owner after Start.
// Snapshot currently contains only scalars and a fixed array.
func (d *raftDriver) publishCoreSnapshot() error {
	snapshot, err := d.node.Inspect()
	if err != nil {
		return errors.Join(errDriverInvariant, err)
	}
	d.mu.Lock()
	d.snapshot = snapshot
	d.persistPending = snapshot.Lifecycle == raft.LifecyclePersistencePending || snapshot.SnapshotPending
	d.mu.Unlock()
	if err := d.reconcileSnapshotTransfers(snapshot); err != nil {
		return err
	}
	return d.reconcileRaftResults(snapshot)
}

// Inspect returns the last independently owned published snapshot.
// It never waits for the owner or accesses the core.
//
// Constructed, running and failed drivers permit inspection.
// Stopping, closed, nil and zero-value drivers reject it.
func (d *raftDriver) Inspect() (raft.Snapshot, error) {
	if d == nil {
		return raft.Snapshot{}, errDriverUnavailable
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.stop == nil || d.done == nil {
		return raft.Snapshot{}, errDriverUnavailable
	}
	switch d.phase {
	case driverConstructed, driverRunning, driverFailed:
		return d.snapshot, nil
	default:
		return raft.Snapshot{}, errDriverUnavailable
	}
}

// signalStopLocked publishes independent shutdown notification exactly once.
// The caller must hold mu.
func (d *raftDriver) signalStopLocked() {
	if !d.stopClosed {
		close(d.stop)
		d.stopClosed = true
	}
}

// Close stops admission independently of owner progress and waits for actual
// owner termination. Concurrent callers observe the preserved shutdown result.
//
// Close before Start is permitted. Nil, zero-value and repeated Close calls
// are harmless. Borrowed dependencies are never closed.
func (d *raftDriver) Close() error {
	if d == nil {
		return nil
	}

	d.mu.Lock()
	if d.stop == nil || d.done == nil || d.phase == 0 {
		d.mu.Unlock()
		return nil
	}
	if d.phase == driverClosed {
		err := d.closeErr
		d.mu.Unlock()
		return err
	}

	finishWithoutOwner := d.phase == driverConstructed
	d.phase = driverStopping
	d.signalStopLocked()

	done := d.done
	cancel := d.cancel
	d.mu.Unlock()

	cancel()

	if finishWithoutOwner {
		// Start cannot now register an owner. Other Close calls wait on done.
		d.mu.Lock()
		d.phase = driverClosed
		close(done)
		err := d.closeErr
		d.mu.Unlock()
		return err
	}

	<-done

	d.mu.Lock()
	d.phase = driverClosed
	err := d.closeErr
	d.mu.Unlock()
	return err
}
