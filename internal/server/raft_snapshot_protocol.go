package server

import (
	"context"
	"io"

	"go-kvdb/internal/protocol"
	"go-kvdb/internal/raft"
	"go-kvdb/internal/transport"
)

type raftSnapshotReceiver interface {
	HandleInstallSnapshot(context.Context, raft.InstallSnapshot, []byte) (raft.InstallSnapshotResponse, error)
}
type raftSnapshotPeerClient interface {
	InstallSnapshot(context.Context, raft.InstallSnapshot, []byte) (raft.InstallSnapshotResponse, error)
}

type raftSnapshotProtocolHandler struct {
	*raftReplicationProtocolHandler
	receiver func() raftSnapshotReceiver
}

var _ transport.InstallSnapshotHandler = (*raftSnapshotProtocolHandler)(nil)
var _ raftSnapshotPeerClient = (*raftReplicationProtocolClient)(nil)

func (h *raftSnapshotProtocolHandler) HandleInstallSnapshot(ctx context.Context, frame protocol.Frame, dst []byte) (int, error) {
	if ctx == nil {
		return 0, errInvalidDriverOptions
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if h == nil || h.raftReplicationProtocolHandler == nil || h.receiver == nil {
		return 0, errDriverUnavailable
	}
	if frame.Type != protocol.MessageInstallSnapshotRequest {
		return 0, protocol.ErrUnsupportedType
	}
	if frame.SenderID == 0 || frame.RecipientID != h.localID || frame.CorrelationID == 0 {
		return 0, protocol.ErrInvalidEncoding
	}
	payload, err := protocol.DecodeInstallSnapshotRequestPayloadView(frame.Payload)
	if err != nil {
		return 0, err
	}
	if len(dst) < protocol.InstallSnapshotResponsePayloadSize {
		return 0, io.ErrShortBuffer
	}
	receiver := h.receiver()
	if nilRaftDriverDependency(receiver) {
		return 0, errDriverNotStarted
	}
	request := raft.InstallSnapshot{From: raft.NodeID(frame.SenderID), To: raft.NodeID(frame.RecipientID), Term: raft.Term(payload.Term), TransferID: payload.TransferID, Boundary: raft.LogMetadata{LastIndex: raft.LogIndex(payload.LastIncludedIndex), LastTerm: raft.Term(payload.LastIncludedTerm)}, TotalSize: payload.TotalSize, Offset: payload.Offset, Length: uint32(len(payload.Data)), Final: payload.Done}
	response, err := receiver.HandleInstallSnapshot(ctx, request, payload.Data)
	if err != nil {
		return 0, err
	}
	if response.From != request.To || response.To != request.From || response.RequestTerm != request.Term || response.RequestBoundary != request.Boundary || response.TransferID != request.TransferID || response.Term == 0 {
		return 0, errDriverInvariant
	}
	return protocol.EncodeInstallSnapshotResponsePayload(dst, protocol.InstallSnapshotResponsePayload{Term: uint64(response.Term), TransferID: response.TransferID, NextOffset: response.NextOffset, Status: protocol.SnapshotStatus(response.Status)})
}

func (c *raftReplicationProtocolClient) InstallSnapshot(ctx context.Context, request raft.InstallSnapshot, data []byte) (raft.InstallSnapshotResponse, error) {
	if c == nil {
		return raft.InstallSnapshotResponse{}, errDriverUnavailable
	}
	if err := c.validateCall(ctx, request.From, request.To); err != nil {
		return raft.InstallSnapshotResponse{}, err
	}
	if len(data) != int(request.Length) {
		return raft.InstallSnapshotResponse{}, errDriverInvariant
	}
	payload := protocol.InstallSnapshotRequestPayload{Term: uint64(request.Term), TransferID: request.TransferID, LastIncludedIndex: uint64(request.Boundary.LastIndex), LastIncludedTerm: uint64(request.Boundary.LastTerm), TotalSize: request.TotalSize, Offset: request.Offset, Done: request.Final, Data: data}
	size, err := protocol.InstallSnapshotRequestEncodedSize(payload)
	if err != nil {
		return raft.InstallSnapshotResponse{}, err
	}
	lease, err := c.budget.Acquire(uint64(size + protocol.InstallSnapshotResponsePayloadSize))
	if err != nil {
		return raft.InstallSnapshotResponse{}, err
	}
	defer lease.Release()
	scratch := make([]byte, size+protocol.InstallSnapshotResponsePayloadSize)
	if _, err = protocol.EncodeInstallSnapshotRequestPayload(scratch[:size], payload); err != nil {
		return raft.InstallSnapshotResponse{}, err
	}
	n, err := c.wire.Exchange(ctx, uint64(request.To), protocol.MessageInstallSnapshotRequest, protocol.MessageInstallSnapshotResponse, scratch[:size:size], scratch[size:])
	if err != nil {
		return raft.InstallSnapshotResponse{}, err
	}
	if n != protocol.InstallSnapshotResponsePayloadSize {
		return raft.InstallSnapshotResponse{}, errDriverInvariant
	}
	response, err := protocol.DecodeInstallSnapshotResponsePayload(scratch[size:])
	if err != nil {
		return raft.InstallSnapshotResponse{}, err
	}
	if response.TransferID != request.TransferID {
		return raft.InstallSnapshotResponse{}, errDriverInvariant
	}
	if response.Term <= uint64(request.Term) {
		switch response.Status {
		case protocol.SnapshotRejected:
		case protocol.SnapshotChunkAccepted:
			if request.Final || response.NextOffset != request.Offset+uint64(request.Length) {
				return raft.InstallSnapshotResponse{}, errDriverInvariant
			}
		case protocol.SnapshotInstalled:
			if !request.Final || response.NextOffset != request.TotalSize {
				return raft.InstallSnapshotResponse{}, errDriverInvariant
			}
		case protocol.SnapshotAlreadyApplied:
			if response.NextOffset != request.TotalSize {
				return raft.InstallSnapshotResponse{}, errDriverInvariant
			}
		}
	}
	return raft.InstallSnapshotResponse{From: request.To, To: request.From, Term: raft.Term(response.Term), RequestTerm: request.Term, TransferID: request.TransferID, RequestBoundary: request.Boundary, NextOffset: response.NextOffset, Status: uint8(response.Status)}, nil
}
