package server

import (
	"context"
	"errors"

	"go-kvdb/internal/raft"
	"go-kvdb/internal/storage/snapshot"
)

// raftSnapshotCapturer is borrowed and exclusively invoked by the owner.
// Implementations release all pins before returning. Invariant errors or
// errDriverUnavailable mean the driver must stop.
type raftSnapshotCapturer interface {
	Capture(
		context.Context,
		raft.Snapshot,
	) (snapshot.FileInfo, error)
}

// CaptureSnapshot admits one bounded owner operation.
//
// Cancellation abandons the waiter. An operation already processing may still
// publish, so a cancellation error does not establish that nothing was saved.
func (d *raftDriver) CaptureSnapshot(
	ctx context.Context,
) (snapshot.FileInfo, error) {
	if ctx == nil {
		return snapshot.FileInfo{}, errInvalidDriverOptions
	}
	if err := ctx.Err(); err != nil {
		return snapshot.FileInfo{}, err
	}
	if d == nil {
		return snapshot.FileInfo{}, errDriverUnavailable
	}

	d.mu.Lock()
	if d.stop == nil || d.done == nil || d.inputs == nil {
		d.mu.Unlock()
		return snapshot.FileInfo{}, errDriverUnavailable
	}
	if d.phase == driverConstructed {
		d.mu.Unlock()
		return snapshot.FileInfo{}, errDriverNotStarted
	}
	if d.phase != driverRunning || d.stopClosed ||
		d.snapshot.Lifecycle == raft.LifecycleFailed {
		d.mu.Unlock()
		return snapshot.FileInfo{}, errDriverUnavailable
	}
	if nilRaftDriverDependency(d.options.Snapshotter) {
		d.mu.Unlock()
		return snapshot.FileInfo{}, errInvalidDriverOptions
	}
	if d.persistPending || d.capturePending ||
		len(d.inputs) == cap(d.inputs) {
		d.mu.Unlock()
		return snapshot.FileInfo{}, errDriverBusy
	}
	if err := ctx.Err(); err != nil {
		d.mu.Unlock()
		return snapshot.FileInfo{}, err
	}

	input := raftDriverInput{
		captureSnapshot: true,
		inbound: &raftDriverInbound{
			ctx:    ctx,
			result: make(chan raftDriverReply, 1),
		},
	}
	d.capturePending = true
	select {
	case d.inputs <- input:
		d.mu.Unlock()
	default:
		d.capturePending = false
		d.mu.Unlock()
		return snapshot.FileInfo{}, errDriverBusy
	}

	reply := d.waitRaftInbound(input)
	if reply.err != nil {
		return snapshot.FileInfo{}, reply.err
	}
	return reply.snapshot, nil
}

// processRaftSnapshotCapture runs between complete owner effect chains.
// It does not change Raft state or deliver a fabricated protocol event.
func (d *raftDriver) processRaftSnapshotCapture(
	input raftDriverInput,
) error {
	defer func() {
		d.mu.Lock()
		d.capturePending = false
		d.mu.Unlock()
	}()

	if input.inbound == nil || input.inbound.ctx == nil ||
		input.inbound.operation != nil ||
		nilRaftDriverDependency(d.options.Snapshotter) {
		return d.failRaftInput(input, errDriverInvariant)
	}
	if err := input.inbound.ctx.Err(); err != nil {
		return completeRaftInbound(input.inbound, raftDriverReply{err: err})
	}

	d.mu.Lock()
	running := d.phase == driverRunning && !d.stopClosed
	d.mu.Unlock()
	if !running {
		return completeRaftInbound(input.inbound, raftDriverReply{
			err: errDriverUnavailable,
		})
	}

	state, err := d.node.Inspect()
	if err != nil || state.Lifecycle != raft.LifecycleReady ||
		state.ApplyingIndex != 0 ||
		state.WorkingHardState != state.DurableHardState {
		return d.failRaftInput(input, errors.Join(errDriverInvariant, err))
	}

	d.pauseRaftTicks()

	// Shutdown can cancel work before publication's noncancelable boundary.
	// Once that boundary is crossed, storage still completes synchronization.
	ctx, cancel := context.WithCancel(input.inbound.ctx)
	stopCancellation := context.AfterFunc(d.shutdownCtx, cancel)
	defer func() {
		stopCancellation()
		cancel()
	}()

	info, captureErr := d.options.Snapshotter.Capture(ctx, state)
	if errors.Is(captureErr, errDriverInvariant) ||
		errors.Is(captureErr, errDriverUnavailable) {
		return d.failRaftInput(input, captureErr)
	}
	if captureErr == nil && (state.LastApplied == 0 ||
		info.Header.LastIncludedIndex != uint64(state.LastApplied) ||
		info.Header.LastIncludedTerm == 0 ||
		info.Header.LastIncludedTerm > uint64(state.DurableHardState.Term)) {
		return d.failRaftInput(input, errDriverInvariant)
	}

	d.mu.Lock()
	running = d.phase == driverRunning && !d.stopClosed
	d.mu.Unlock()
	if !running {
		return completeRaftInbound(input.inbound, raftDriverReply{
			err: errDriverUnavailable,
		})
	}
	if captureErr != nil {
		return completeRaftInbound(input.inbound, raftDriverReply{
			err: captureErr,
		})
	}
	return completeRaftInbound(input.inbound, raftDriverReply{
		snapshot: info,
	})
}
