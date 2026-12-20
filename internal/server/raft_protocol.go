package server

import (
	"context"
	"errors"
	"fmt"

	"go-kvdb/internal/protocol"
	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
)

// Exchange borrows both buffers until return, validates routing, correlation,
// response type and canonical payload, and performs no automatic replay.
type raftFrameExchanger interface {
	Exchange(context.Context, uint64, protocol.MessageType, protocol.MessageType, []byte, []byte) (int, error)
}

type raftProtocolClient struct {
	localID raft.NodeID
	wire    raftFrameExchanger
	budget  *resource.Budget
}

var _ raftPeerClient = (*raftProtocolClient)(nil)

func newRaftProtocolClient(localID raft.NodeID, wire raftFrameExchanger, budget *resource.Budget) (*raftProtocolClient, error) {
	if localID == 0 || nilRaftDriverDependency(wire) || budget == nil {
		return nil, errInvalidDriverOptions
	}
	return &raftProtocolClient{localID: localID, wire: wire, budget: budget}, nil
}

func (c *raftProtocolClient) validateCall(ctx context.Context, from, to raft.NodeID) error {
	if ctx == nil {
		return errInvalidDriverOptions
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c == nil {
		return errDriverUnavailable
	}
	if from != c.localID || to == 0 || to == c.localID {
		return fmt.Errorf("%w: invalid outbound Raft route", errDriverInvariant)
	}
	return nil
}

func (c *raftProtocolClient) RequestVote(ctx context.Context, request raft.RequestVote) (raft.RequestVoteResponse, error) {
	if err := c.validateCall(ctx, request.From, request.To); err != nil {
		return raft.RequestVoteResponse{}, err
	}
	const capacity = protocol.RequestVotePayloadSize + protocol.RequestVoteResponsePayloadSize
	reservation, err := c.budget.Acquire(capacity)
	if err != nil {
		return raft.RequestVoteResponse{}, err
	}
	defer reservation.Release()
	var scratch [capacity]byte
	payload := scratch[:protocol.RequestVotePayloadSize:protocol.RequestVotePayloadSize]
	dst := scratch[protocol.RequestVotePayloadSize:]
	if _, err := protocol.EncodeRequestVotePayload(payload, protocol.RequestVotePayload{
		Term: uint64(request.Term), LastLogIndex: uint64(request.LastLog.LastIndex), LastLogTerm: uint64(request.LastLog.LastTerm),
	}); err != nil {
		return raft.RequestVoteResponse{}, errors.Join(errDriverInvariant, err)
	}
	n, err := c.wire.Exchange(ctx, uint64(request.To), protocol.MessageRequestVote, protocol.MessageRequestVoteResponse, payload, dst)
	if err != nil {
		return raft.RequestVoteResponse{}, err
	}
	if n != len(dst) {
		return raft.RequestVoteResponse{}, errDriverInvariant
	}
	response, err := protocol.DecodeRequestVoteResponsePayload(dst)
	if err != nil {
		return raft.RequestVoteResponse{}, errors.Join(errDriverInvariant, err)
	}
	return raft.RequestVoteResponse{
		From: request.To, To: request.From, Term: raft.Term(response.Term),
		RequestTerm: request.Term, VoteGranted: response.VoteGranted,
	}, nil
}

func (c *raftProtocolClient) Heartbeat(ctx context.Context, request raft.AppendEntries) (raft.AppendEntriesResponse, error) {
	if err := c.validateCall(ctx, request.From, request.To); err != nil {
		return raft.AppendEntriesResponse{}, err
	}

	// The frozen heartbeat payload cannot represent entries or commitment.
	if request.Entry != nil || request.LeaderCommit != 0 {
		return raft.AppendEntriesResponse{}, errors.Join(
			errDriverInvariant,
			errors.New("replication requires an AppendEntries wire format."),
		)
	}
	const capacity = protocol.HeartbeatRequestPayloadSize + protocol.HeartbeatResponsePayloadSize
	reservation, err := c.budget.Acquire(capacity)
	if err != nil {
		return raft.AppendEntriesResponse{}, err
	}
	defer reservation.Release()
	var scratch [capacity]byte
	payload := scratch[:protocol.HeartbeatRequestPayloadSize:protocol.HeartbeatRequestPayloadSize]
	dst := scratch[protocol.HeartbeatRequestPayloadSize:]
	if _, err := protocol.EncodeHeartbeatRequestPayload(payload, protocol.HeartbeatRequestPayload{
		Term: uint64(request.Term), PrevLogIndex: uint64(request.PrevLog.LastIndex),
		PrevLogTerm: uint64(request.PrevLog.LastTerm), LeaderCommit: uint64(request.LeaderCommit),
	}); err != nil {
		return raft.AppendEntriesResponse{}, errors.Join(errDriverInvariant, err)
	}
	n, err := c.wire.Exchange(ctx, uint64(request.To), protocol.MessageHeartbeatRequest, protocol.MessageHeartbeatResponse, payload, dst)
	if err != nil {
		return raft.AppendEntriesResponse{}, err
	}
	if n != len(dst) {
		return raft.AppendEntriesResponse{}, errDriverInvariant
	}
	response, err := protocol.DecodeHeartbeatResponsePayload(dst)
	if err != nil {
		return raft.AppendEntriesResponse{}, errors.Join(errDriverInvariant, err)
	}
	return raft.AppendEntriesResponse{
		From:             request.To,
		To:               request.From,
		Term:             raft.Term(response.Term),
		RequestTerm:      request.Term,
		RequestPrevLog:   request.PrevLog,
		RequestLastIndex: request.PrevLog.LastIndex,
		Success:          response.Success,
	}, nil
}

// This handler is configured once before listening. Its driver pointer is
// installed before activation; until then it rejects requests operationally.
type raftProtocolHandler struct {
	driver  func() *raftDriver
	localID uint64
}

func (h *raftProtocolHandler) HandleRequest(ctx context.Context, frame protocol.Frame, dst []byte) (int, error) {
	if frame.RecipientID != h.localID || frame.SenderID == 0 || frame.CorrelationID == 0 {
		return 0, protocol.ErrInvalidEncoding
	}
	driver := h.driver()
	if driver == nil {
		return 0, errDriverNotStarted
	}
	switch frame.Type {
	case protocol.MessageRequestVote:
		payload, err := protocol.DecodeRequestVotePayload(frame.Payload)
		if err != nil {
			return 0, err
		}
		response, err := driver.HandleRequestVote(ctx, raft.RequestVote{
			From: raft.NodeID(frame.SenderID), To: raft.NodeID(frame.RecipientID), Term: raft.Term(payload.Term),
			LastLog: raft.LogMetadata{LastIndex: raft.LogIndex(payload.LastLogIndex), LastTerm: raft.Term(payload.LastLogTerm)},
		})
		if err != nil {
			return 0, err
		}
		return protocol.EncodeRequestVoteResponsePayload(dst, protocol.RequestVoteResponsePayload{
			Term: uint64(response.Term), VoteGranted: response.VoteGranted,
		})
	case protocol.MessageHeartbeatRequest:
		payload, err := protocol.DecodeHeartbeatRequestPayload(frame.Payload)
		if err != nil {
			return 0, err
		}
		response, err := driver.HandleHeartbeat(ctx, raft.AppendEntries{
			From: raft.NodeID(frame.SenderID), To: raft.NodeID(frame.RecipientID), Term: raft.Term(payload.Term),
			PrevLog:      raft.LogMetadata{LastIndex: raft.LogIndex(payload.PrevLogIndex), LastTerm: raft.Term(payload.PrevLogTerm)},
			LeaderCommit: raft.LogIndex(payload.LeaderCommit),
		})
		if err != nil {
			return 0, err
		}
		return protocol.EncodeHeartbeatResponsePayload(dst, protocol.HeartbeatResponsePayload{
			Term: uint64(response.Term), Success: response.Success,
		})
	default:
		return 0, protocol.ErrUnsupportedType
	}
}
