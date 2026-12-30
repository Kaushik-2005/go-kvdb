package server

import (
	"context"
	"errors"
	"io"

	"go-kvdb/internal/protocol"
	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage"
)

type raftSnapshotTransfer struct {
	reader   *storage.SnapshotReader
	term     raft.Term
	id       uint64
	boundary raft.LogMetadata
	offset   uint64
	awaiting bool
}

type snapshotChunkJob struct {
	request raft.InstallSnapshot
	owned   *ownedSnapshotData
}
type snapshotChunkResult struct {
	peer     int
	request  raft.InstallSnapshot
	response raft.InstallSnapshotResponse
	err      error
}

func (d *raftDriver) closeSnapshotTransfer(index int) error {
	transfer := d.transfers[index]
	d.transfers[index] = nil
	if transfer != nil {
		return transfer.reader.Close()
	}
	return nil
}

func (d *raftDriver) closeSnapshotTransfers() error {
	var err error
	for i := range d.transfers {
		err = errors.Join(err, d.closeSnapshotTransfer(i))
	}
	return err
}

func (d *raftDriver) reconcileSnapshotTransfers(state raft.Snapshot) error {
	var err error
	for i, transfer := range d.transfers {
		if transfer == nil {
			continue
		}
		if state.Role != raft.RoleLeader || state.SnapshotPending || state.DurableHardState.Term != transfer.term || state.LogBoundary != transfer.boundary {
			err = errors.Join(err, d.closeSnapshotTransfer(i))
		}
	}
	return err
}

func (d *raftDriver) tryDispatchSnapshot(requirement raft.SnapshotRequirement) (bool, error) {
	d.mu.Lock()
	state := d.snapshot
	running := d.phase == driverRunning && !d.stopClosed && !d.persistPending && !d.capturePending
	d.mu.Unlock()
	if !running {
		return false, nil
	}
	manager, ok := d.options.Snapshotter.(raftSnapshotManager)
	if !ok || !d.options.EnableCompaction || state.Role != raft.RoleLeader || state.Lifecycle != raft.LifecycleReady || state.WorkingHardState != state.DurableHardState || requirement.From != state.LocalID || requirement.Term != state.DurableHardState.Term || requirement.Boundary != state.LogBoundary || requirement.Boundary.LastIndex == 0 || requirement.Boundary.LastTerm == 0 || requirement.Boundary.LastTerm > requirement.Term || requirement.Boundary.LastIndex > state.LastApplied {
		return false, errDriverInvariant
	}
	index := -1
	for i, peer := range d.remotePeers {
		if peer == requirement.To {
			index = i
		}
	}
	if index < 0 {
		return false, errDriverInvariant
	}
	transfer := d.transfers[index]
	if transfer != nil && (transfer.term != requirement.Term || transfer.boundary != requirement.Boundary) {
		if err := d.closeSnapshotTransfer(index); err != nil {
			return false, err
		}
		transfer = nil
	}
	if transfer == nil {
		if d.lastTransfer == ^uint64(0) {
			return false, errDriverInvariant
		}
		d.lastTransfer++
		reader, err := manager.OpenTransfer()
		if errors.Is(err, resource.ErrExhausted) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if reader.Info.Header.LastIncludedIndex != uint64(requirement.Boundary.LastIndex) || reader.Info.Header.LastIncludedTerm != uint64(requirement.Boundary.LastTerm) {
			return false, errors.Join(errDriverInvariant, reader.Close())
		}
		transfer = &raftSnapshotTransfer{reader: reader, term: requirement.Term, id: d.lastTransfer, boundary: requirement.Boundary}
		d.transfers[index] = transfer
	}
	if transfer.awaiting {
		return false, nil
	}
	total := uint64(transfer.reader.Info.Size)
	if transfer.offset >= total {
		return false, errDriverInvariant
	}
	length := min(uint64(protocol.MaxSnapshotChunkSize), total-transfer.offset)
	lease, err := d.options.Budget.Acquire(length)
	if errors.Is(err, resource.ErrExhausted) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	owned := &ownedSnapshotData{data: make([]byte, int(length)), lease: lease}
	n, err := transfer.reader.ReadAt(owned.data, int64(transfer.offset))
	if err == nil && n != len(owned.data) {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		owned.Close()
		return false, errors.Join(err, d.closeSnapshotTransfer(index))
	}
	request := raft.InstallSnapshot{From: state.LocalID, To: requirement.To, Term: transfer.term, TransferID: transfer.id, Boundary: transfer.boundary, TotalSize: total, Offset: transfer.offset, Length: uint32(length), Final: length == total-transfer.offset}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.phase != driverRunning || d.stopClosed || d.persistPending || d.capturePending {
		owned.Close()
		return false, nil
	}
	select {
	case d.peerJobs[index] <- raftDriverPeerJob{snapshot: &snapshotChunkJob{request: request, owned: owned}}:
		transfer.awaiting = true
		return true, nil
	default:
		owned.Close()
		return false, nil
	}
}

func (d *raftDriver) executeSnapshotChunkJob(index int, job *snapshotChunkJob) {
	defer job.owned.Close()
	result := snapshotChunkResult{peer: index, request: job.request}
	client, ok := d.peers.(raftSnapshotPeerClient)
	if !ok {
		result.err = errDriverInvariant
	} else {
		ctx, cancel := context.WithTimeout(d.shutdownCtx, d.options.RPCTimeout)
		result.response, result.err = client.InstallSnapshot(ctx, job.request, job.owned.data)
		cancel()
	}
	// Exactly two workers can produce these scalar completions. They use a
	// separate two-slot lane so a full ordinary queue cannot strand a reader.
	select {
	case d.snapshotReplies <- result:
	case <-d.stop:
	}
}

func (d *raftDriver) processSnapshotChunkResult(result snapshotChunkResult) error {
	if result.peer < 0 || result.peer >= len(d.transfers) {
		return errDriverInvariant
	}
	transfer := d.transfers[result.peer]
	matching := transfer != nil && transfer.id == result.request.TransferID && transfer.term == result.request.Term && transfer.boundary == result.request.Boundary
	if result.err != nil {
		if matching {
			if err := d.closeSnapshotTransfer(result.peer); err != nil {
				return err
			}
		}
		if errors.Is(result.err, errDriverInvariant) {
			return result.err
		}
		return nil
	}
	state, err := d.node.Inspect()
	if err != nil {
		return err
	}
	if result.response.Term > state.WorkingHardState.Term {
		if matching {
			if err := d.closeSnapshotTransfer(result.peer); err != nil {
				return err
			}
		}
		return d.stepRaftInput(raftDriverInput{event: raft.Event{Kind: raft.EventInstallSnapshotResponse, SnapshotResponse: result.response}})
	}
	if !matching {
		return nil
	}
	transfer.awaiting = false
	if state.Role != raft.RoleLeader || result.response.Term != transfer.term || state.DurableHardState.Term != transfer.term {
		return d.closeSnapshotTransfer(result.peer)
	}
	switch result.response.Status {
	case uint8(protocol.SnapshotRejected):
		return d.closeSnapshotTransfer(result.peer)
	case uint8(protocol.SnapshotChunkAccepted):
		if result.request.Final || result.response.NextOffset != result.request.Offset+uint64(result.request.Length) {
			return errDriverInvariant
		}
		transfer.offset = result.response.NextOffset
		_, err := d.tryDispatchSnapshot(raft.SnapshotRequirement{From: state.LocalID, To: d.remotePeers[result.peer], Term: transfer.term, Boundary: transfer.boundary})
		return err
	case uint8(protocol.SnapshotInstalled), uint8(protocol.SnapshotAlreadyApplied):
		if result.response.NextOffset != result.request.TotalSize {
			return errDriverInvariant
		}
		if err := d.closeSnapshotTransfer(result.peer); err != nil {
			return err
		}
		return d.stepRaftInput(raftDriverInput{event: raft.Event{Kind: raft.EventInstallSnapshotResponse, SnapshotResponse: result.response}})
	default:
		return errDriverInvariant
	}
}
