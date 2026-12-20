package server

import (
	"context"
	"errors"
	"io"

	"go-kvdb/internal/protocol"
	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/transport"
)

// raftReplicationProtocolClient preserves vote RPCs while using the full
// AppendEntries format for every logical Heartbeat call, including empty ones.
// It never falls back to the restricted election heartbeat format.
type raftReplicationProtocolClient struct {
	*raftProtocolClient
}

var _ raftPeerClient = (*raftReplicationProtocolClient)(nil)

func newRaftReplicationProtocolClient(
	localID raft.NodeID,
	wire raftFrameExchanger,
	budget *resource.Budget,
) (*raftReplicationProtocolClient, error) {
	base, err := newRaftProtocolClient(localID, wire, budget)
	if err != nil {
		return nil, err
	}
	return &raftReplicationProtocolClient{raftProtocolClient: base}, nil
}

func (c *raftReplicationProtocolClient) Heartbeat(
	ctx context.Context,
	request raft.AppendEntries,
) (raft.AppendEntriesResponse, error) {
	if c == nil {
		return raft.AppendEntriesResponse{}, errDriverUnavailable
	}
	if err := c.validateCall(ctx, request.From, request.To); err != nil {
		return raft.AppendEntriesResponse{}, err
	}
	// Capture all association before invoking the exchanger. The request's
	// entry descriptor may not be consulted after the exchange completes.
	from, to, term, previous := request.From, request.To, request.Term, request.PrevLog
	lastIndex := previous.LastIndex
	value := protocol.AppendEntriesRequestPayload{
		Term: uint64(term), PrevLogIndex: uint64(previous.LastIndex),
		PrevLogTerm: uint64(previous.LastTerm), LeaderCommit: uint64(request.LeaderCommit),
	}
	if request.Entry != nil {
		entry := *request.Entry
		value.EntryIndex, value.EntryTerm = uint64(entry.Index), uint64(entry.Term)
		value.Command = entry.Command
		lastIndex = entry.Index
		switch entry.Kind {
		case raft.EntryCommand:
			value.EntryKind = protocol.AppendEntriesCommandEntry
		case raft.EntryNoop:
			value.EntryKind = protocol.AppendEntriesNoopEntry
		default:
			return raft.AppendEntriesResponse{}, errors.Join(errDriverInvariant, protocol.ErrInvalidEncoding)
		}
	}
	size, err := protocol.AppendEntriesRequestEncodedSize(value)
	if err != nil {
		return raft.AppendEntriesResponse{}, errors.Join(errDriverInvariant, err)
	}
	capacity := size + protocol.AppendEntriesResponsePayloadSize
	reservation, err := c.budget.Acquire(uint64(capacity))
	if err != nil {
		return raft.AppendEntriesResponse{}, err
	}
	defer reservation.Release()
	scratch := make([]byte, capacity)
	payload := scratch[:size:size]
	dst := scratch[size:capacity:capacity]
	if _, err := protocol.EncodeAppendEntriesRequestPayload(payload, value); err != nil {
		return raft.AppendEntriesResponse{}, errors.Join(errDriverInvariant, err)
	}
	n, err := c.wire.Exchange(ctx, uint64(to),
		protocol.MessageAppendEntriesRequest, protocol.MessageAppendEntriesResponse,
		payload, dst,
	)
	if err != nil {
		return raft.AppendEntriesResponse{}, err
	}
	if n != len(dst) {
		return raft.AppendEntriesResponse{}, errDriverInvariant
	}
	response, err := protocol.DecodeAppendEntriesResponsePayload(dst)
	if err != nil {
		return raft.AppendEntriesResponse{}, errors.Join(errDriverInvariant, err)
	}
	return raft.AppendEntriesResponse{
		From: to, To: from, Term: raft.Term(response.Term), Success: response.Success,
		RequestTerm: term, RequestPrevLog: previous, RequestLastIndex: lastIndex,
	}, nil
}

// raftAppendEntriesReceiver must acquire independent command ownership before
// asynchronous admission succeeds. Caller cancellation cannot release buffers
// still owned by an admitted operation. Coordinator activation remains separate
// from implementing this inbound ownership boundary.
type raftAppendEntriesReceiver interface {
	HandleAppendEntries(context.Context, raft.AppendEntries) (raft.AppendEntriesResponse, error)
}

// raftReplicationProtocolHandler opts into full AppendEntries dispatch.
// Its embedded election handler preserves the existing scalar RPC paths.
// Both callbacks must be safe for concurrent lookup and published before use.
type raftReplicationProtocolHandler struct {
	raftProtocolHandler
	appendEntries func() raftAppendEntriesReceiver
}

var _ transport.AppendEntriesHandler = (*raftReplicationProtocolHandler)(nil)

func (h *raftReplicationProtocolHandler) HandleRequest(
	ctx context.Context,
	frame protocol.Frame,
	dst []byte,
) (int, error) {
	if h == nil || h.driver == nil {
		return 0, errDriverNotStarted
	}
	return h.raftProtocolHandler.HandleRequest(ctx, frame, dst)
}

func (h *raftReplicationProtocolHandler) HandleAppendEntries(
	ctx context.Context,
	frame protocol.Frame,
	dst []byte,
) (int, error) {
	if ctx == nil {
		return 0, errInvalidDriverOptions
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if h == nil || h.appendEntries == nil {
		return 0, errDriverUnavailable
	}
	if frame.Type != protocol.MessageAppendEntriesRequest {
		return 0, protocol.ErrUnsupportedType
	}
	if frame.RecipientID != h.localID || frame.SenderID == 0 || frame.CorrelationID == 0 {
		return 0, protocol.ErrInvalidEncoding
	}
	payload, err := protocol.DecodeAppendEntriesRequestPayloadView(frame.Payload)
	if err != nil {
		return 0, err
	}
	if len(dst) < protocol.AppendEntriesResponsePayloadSize {
		return 0, io.ErrShortBuffer
	}
	receiver := h.appendEntries()
	if nilRaftDriverDependency(receiver) {
		return 0, errDriverNotStarted
	}
	request := raft.AppendEntries{
		From: raft.NodeID(frame.SenderID), To: raft.NodeID(frame.RecipientID),
		Term: raft.Term(payload.Term), LeaderCommit: raft.LogIndex(payload.LeaderCommit),
		PrevLog: raft.LogMetadata{
			LastIndex: raft.LogIndex(payload.PrevLogIndex), LastTerm: raft.Term(payload.PrevLogTerm),
		},
	}
	lastIndex := request.PrevLog.LastIndex
	var entry raft.Entry
	if payload.EntryKind != protocol.AppendEntriesNoEntry {
		entry = raft.Entry{
			Index: raft.LogIndex(payload.EntryIndex), Term: raft.Term(payload.EntryTerm),
			Command: payload.Command,
		}
		switch payload.EntryKind {
		case protocol.AppendEntriesCommandEntry:
			entry.Kind = raft.EntryCommand
		case protocol.AppendEntriesNoopEntry:
			entry.Kind = raft.EntryNoop
		default:
			return 0, protocol.ErrInvalidEncoding
		}
		request.Entry = &entry
		lastIndex = entry.Index
	}
	response, err := receiver.HandleAppendEntries(ctx, request)
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if response.From != request.To || response.To != request.From ||
		response.RequestTerm != request.Term || response.RequestPrevLog != request.PrevLog ||
		response.RequestLastIndex != lastIndex || response.Term == 0 {
		return 0, errDriverInvariant
	}
	return protocol.EncodeAppendEntriesResponsePayload(dst, protocol.AppendEntriesResponsePayload{
		Term: uint64(response.Term), Success: response.Success,
	})
}
