package server

import (
	"context"
	"errors"

	"go-kvdb/internal/protocol"
	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/snapshot"
)

type ownedSnapshotData struct {
	data  []byte
	lease *resource.Reservation
}

func (o *ownedSnapshotData) Close() {
	if o == nil {
		return
	}
	o.data = nil
	o.lease.Release()
	o.lease = nil
}

// CompactSnapshot captures the applied state and durably checkpoints a fresh
// journal generation. It is explicit, synchronous and never retries itself.
func (d *raftDriver) CompactSnapshot(ctx context.Context) (snapshot.FileInfo, error) {
	input, err := d.admitRaftInbound(ctx, raft.Event{Kind: raft.EventCompactLog})
	if err != nil {
		return snapshot.FileInfo{}, err
	}
	reply := d.waitRaftInbound(input)
	if reply.err != nil {
		return snapshot.FileInfo{}, reply.err
	}
	return reply.snapshot, nil
}

// CompactSnapshot requires EnableCompaction and retains every uncommitted
// suffix entry while removing only the durably checkpointed prefix.
func (n *ReplicationNode) CompactSnapshot(ctx context.Context) (snapshot.FileInfo, error) {
	if n == nil {
		return snapshot.FileInfo{}, errDriverUnavailable
	}
	return n.driver.CompactSnapshot(ctx)
}

func (d *raftDriver) HandleInstallSnapshot(ctx context.Context, request raft.InstallSnapshot, data []byte) (raft.InstallSnapshotResponse, error) {
	if ctx == nil {
		return raft.InstallSnapshotResponse{}, errInvalidDriverOptions
	}
	if err := ctx.Err(); err != nil {
		return raft.InstallSnapshotResponse{}, err
	}
	if d == nil {
		return raft.InstallSnapshotResponse{}, errDriverUnavailable
	}
	if len(data) != int(request.Length) {
		return raft.InstallSnapshotResponse{}, raft.ErrInvalidEvent
	}
	_, err := protocol.InstallSnapshotRequestEncodedSize(protocol.InstallSnapshotRequestPayload{Term: uint64(request.Term), TransferID: request.TransferID, LastIncludedIndex: uint64(request.Boundary.LastIndex), LastIncludedTerm: uint64(request.Boundary.LastTerm), TotalSize: request.TotalSize, Offset: request.Offset, Done: request.Final, Data: data})
	if err != nil {
		return raft.InstallSnapshotResponse{}, err
	}
	d.mu.Lock()
	if d.phase != driverRunning || d.stopClosed || d.inputs == nil {
		d.mu.Unlock()
		return raft.InstallSnapshotResponse{}, errDriverUnavailable
	}
	if !d.options.EnableCompaction {
		d.mu.Unlock()
		return raft.InstallSnapshotResponse{}, errInvalidDriverOptions
	}
	if d.persistPending || d.capturePending || len(d.inputs) == cap(d.inputs) {
		d.mu.Unlock()
		return raft.InstallSnapshotResponse{}, errDriverBusy
	}
	known := false
	for _, member := range d.options.Core.Members {
		if member == request.From && member != d.options.Core.LocalID {
			known = true
		}
	}
	if !known || request.To != d.options.Core.LocalID {
		d.mu.Unlock()
		return raft.InstallSnapshotResponse{}, raft.ErrUnknownPeer
	}
	if err = ctx.Err(); err != nil {
		d.mu.Unlock()
		return raft.InstallSnapshotResponse{}, err
	}
	lease, err := d.options.Budget.Acquire(uint64(len(data)))
	if err != nil {
		d.mu.Unlock()
		return raft.InstallSnapshotResponse{}, err
	}
	owned := &ownedSnapshotData{data: make([]byte, len(data)), lease: lease}
	copy(owned.data, data)
	input := raftDriverInput{event: raft.Event{Kind: raft.EventInstallSnapshot, InstallSnapshot: request}, snapshotData: owned, inbound: &raftDriverInbound{ctx: ctx, result: make(chan raftDriverReply, 1)}}
	select {
	case d.inputs <- input:
		d.mu.Unlock()
	default:
		d.mu.Unlock()
		owned.Close()
		return raft.InstallSnapshotResponse{}, errDriverBusy
	}
	reply := d.waitRaftInbound(input)
	if reply.err != nil {
		return raft.InstallSnapshotResponse{}, reply.err
	}
	return reply.snapshotResponse, nil
}

func (d *raftDriver) executeSnapshotStage(input raftDriverInput, stage raft.SnapshotStage) error {
	manager, ok := d.options.Snapshotter.(raftSnapshotManager)
	if !ok || !d.options.EnableCompaction {
		return d.failRaftInput(input, errDriverInvariant)
	}
	if stage.Compact {
		if input.event.Kind != raft.EventCompactLog || input.snapshotData != nil {
			return d.failRaftInput(input, errDriverInvariant)
		}
	} else if input.event.Kind != raft.EventInstallSnapshot || input.event.InstallSnapshot != stage.Request || input.snapshotData == nil || len(input.snapshotData.data) != int(stage.Request.Length) {
		return d.failRaftInput(input, errDriverInvariant)
	}
	d.pauseRaftTicks()
	progress, err := d.node.Inspect()
	if err != nil || !progress.SnapshotPending {
		return d.failRaftInput(input, errors.Join(errDriverInvariant, err))
	}
	d.mu.Lock()
	d.snapshot = progress
	d.persistPending = true
	cause := error(errDriverBusy)
	if d.phase != driverRunning || d.stopClosed {
		cause = errDriverUnavailable
	}
	cleanupErr := d.rejectQueuedRaftInputsLocked(cause)
	d.mu.Unlock()
	if cleanupErr != nil {
		return d.failRaftInput(input, cleanupErr)
	}
	stageErr := d.closeSnapshotTransfers()
	var result raft.SnapshotCompletion
	var info snapshot.FileInfo
	if stageErr == nil {
		var data []byte
		if input.snapshotData != nil {
			data = input.snapshotData.data
		}
		result, info, stageErr = manager.Stage(context.WithoutCancel(d.shutdownCtx), progress, stage, data)
	}
	completion := raft.Event{Kind: raft.EventSnapshotStageSucceeded, SnapshotCompletion: result}
	if stageErr != nil {
		completion.Kind = raft.EventSnapshotStageFailed
		completion.SnapshotError = stageErr
		completion.SnapshotCompletion = raft.SnapshotCompletion{TransferID: stage.Request.TransferID, Boundary: stage.Boundary}
	}
	effects, stepErr := d.node.Step(completion)
	publishErr := d.publishCoreSnapshot()
	if stageErr != nil || stepErr != nil || publishErr != nil {
		return d.failRaftInput(input, errors.Join(stageErr, stepErr, publishErr))
	}
	input.snapshotInfo = info
	return d.executeRaftEffects(input, effects, false)
}

func (d *raftDriver) deliverSnapshotReply(input raftDriverInput, effect raft.Effect) error {
	request := input.event.InstallSnapshot
	reply := effect.SnapshotResponse
	if effect.Kind != raft.EffectSendSnapshotResponse || reply.From != request.To || reply.To != request.From || reply.Term == 0 || reply.RequestTerm != request.Term || reply.TransferID != request.TransferID || reply.RequestBoundary != request.Boundary {
		return d.failRaftInput(input, errDriverInvariant)
	}
	d.mu.Lock()
	running := d.phase == driverRunning && !d.stopClosed
	d.mu.Unlock()
	if !running {
		return completeRaftInbound(input.inbound, raftDriverReply{err: errDriverUnavailable})
	}
	return completeRaftInbound(input.inbound, raftDriverReply{snapshotResponse: reply})
}
