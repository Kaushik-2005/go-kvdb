package transport

import (
	"context"
	"net"
	"reflect"
	"time"

	"go-kvdb/internal/protocol"
)

// RequestHandler handles only configured, identity-checked Raft requests.
// request.Payload and dst are borrowed until return and must not be retained.
// HandleRequest may be called concurrently across connections. It must honor
// context cancellation. Errors close the connection; no response is fabricated.
// The response is written into dst and its exact length returned on success.
type RequestHandler interface {
	HandleRequest(context.Context, protocol.Frame, []byte) (int, error)
}

// AppendEntriesHandler explicitly opts a handler into full AppendEntries.
// Both methods borrow request payloads and destination buffers until return.
// An asynchronous consumer must copy retained command bytes before returning.
type AppendEntriesHandler interface {
	RequestHandler
	HandleAppendEntries(context.Context, protocol.Frame, []byte) (int, error)
}

// InstallSnapshotHandler explicitly enables bounded chunk transfer dispatch.
type InstallSnapshotHandler interface {
	RequestHandler
	HandleInstallSnapshot(context.Context, protocol.Frame, []byte) (int, error)
}

// ListenRaft explicitly enables election request dispatch in addition to Echo.
// Full AppendEntries dispatch requires the optional AppendEntriesHandler
// capability. The endpoint borrows handler and never closes it.
func ListenRaft(opts Options, handler RequestHandler) (*Endpoint, error) {
	if handler == nil {
		return nil, ErrInvalidArgument
	}
	value := reflect.ValueOf(handler)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		if value.IsNil() {
			return nil, ErrInvalidArgument
		}
	}
	return listenWithHandler(opts, net.Listen, handler)
}

func validateExchange(requestType, responseType protocol.MessageType, payload []byte) (int, error) {
	switch requestType {
	case protocol.MessageEchoRequest:
		if responseType != protocol.MessageEchoResponse {
			return 0, ErrUnexpectedMessage
		}
		return len(payload), nil
	case protocol.MessageRequestVote:
		if responseType != protocol.MessageRequestVoteResponse {
			return 0, ErrUnexpectedMessage
		}
	case protocol.MessageHeartbeatRequest:
		if responseType != protocol.MessageHeartbeatResponse {
			return 0, ErrUnexpectedMessage
		}
	case protocol.MessageAppendEntriesRequest:
		if responseType != protocol.MessageAppendEntriesResponse {
			return 0, ErrUnexpectedMessage
		}
	case protocol.MessageInstallSnapshotRequest:
		if responseType != protocol.MessageInstallSnapshotResponse {
			return 0, ErrUnexpectedMessage
		}
	default:
		return 0, ErrUnexpectedMessage
	}
	if err := validateRaftPayload(requestType, payload); err != nil {
		return 0, err
	}
	if requestType == protocol.MessageInstallSnapshotRequest {
		return protocol.InstallSnapshotResponsePayloadSize, nil
	}
	return protocol.RequestVoteResponsePayloadSize, nil
}

func validateRaftPayload(kind protocol.MessageType, payload []byte) error {
	switch kind {
	case protocol.MessageRequestVote:
		_, err := protocol.DecodeRequestVotePayload(payload)
		return err
	case protocol.MessageRequestVoteResponse:
		_, err := protocol.DecodeRequestVoteResponsePayload(payload)
		return err
	case protocol.MessageHeartbeatRequest:
		_, err := protocol.DecodeHeartbeatRequestPayload(payload)
		return err
	case protocol.MessageHeartbeatResponse:
		_, err := protocol.DecodeHeartbeatResponsePayload(payload)
		return err
	case protocol.MessageAppendEntriesRequest:
		_, err := protocol.DecodeAppendEntriesRequestPayloadView(payload)
		return err
	case protocol.MessageAppendEntriesResponse:
		_, err := protocol.DecodeAppendEntriesResponsePayload(payload)
		return err
	case protocol.MessageInstallSnapshotRequest:
		_, err := protocol.DecodeInstallSnapshotRequestPayloadView(payload)
		return err
	case protocol.MessageInstallSnapshotResponse:
		_, err := protocol.DecodeInstallSnapshotResponsePayload(payload)
		return err
	default:
		return ErrUnexpectedMessage
	}
}

// The immutable handler capability is checked before payload reservation.
func (e *Endpoint) acceptsRequest(kind protocol.MessageType) bool {
	if kind == protocol.MessageEchoRequest {
		return true
	}
	if e.handler == nil {
		return false
	}
	switch kind {
	case protocol.MessageRequestVote, protocol.MessageHeartbeatRequest:
		return true
	case protocol.MessageAppendEntriesRequest:
		_, enabled := e.handler.(AppendEntriesHandler)
		return enabled
	case protocol.MessageInstallSnapshotRequest:
		_, enabled := e.handler.(InstallSnapshotHandler)
		return enabled
	default:
		return false
	}
}

func (e *Endpoint) respondRequest(conn net.Conn, received *ReceivedFrame) error {
	request, err := received.View()
	if err != nil {
		return err
	}
	if request.Type == protocol.MessageEchoRequest {
		return e.respondEcho(conn, received)
	}
	if e.handler == nil {
		return ErrUnexpectedMessage
	}
	var responseType protocol.MessageType
	var appendHandler AppendEntriesHandler
	var installHandler InstallSnapshotHandler
	switch request.Type {
	case protocol.MessageRequestVote:
		responseType = protocol.MessageRequestVoteResponse
	case protocol.MessageHeartbeatRequest:
		responseType = protocol.MessageHeartbeatResponse
	case protocol.MessageAppendEntriesRequest:
		var enabled bool
		appendHandler, enabled = e.handler.(AppendEntriesHandler)
		if !enabled {
			return ErrUnexpectedMessage
		}
		responseType = protocol.MessageAppendEntriesResponse
	case protocol.MessageInstallSnapshotRequest:
		var enabled bool
		installHandler, enabled = e.handler.(InstallSnapshotHandler)
		if !enabled {
			return ErrUnexpectedMessage
		}
		responseType = protocol.MessageInstallSnapshotResponse
	default:
		return ErrUnexpectedMessage
	}
	if err := validateRaftPayload(request.Type, request.Payload); err != nil {
		return err
	}
	size := protocol.RequestVoteResponsePayloadSize
	if installHandler != nil {
		size = protocol.InstallSnapshotResponsePayloadSize
	}
	reservation, err := e.opts.Budget.Acquire(uint64(size))
	if err != nil {
		return err
	}
	defer reservation.Release()
	payload := make([]byte, size)
	// Bound handler admission and waiting separately from header/payload I/O.
	ctx, cancel := context.WithTimeout(e.shutdownCtx, e.opts.ExchangeTimeout)
	var n int
	if installHandler != nil {
		n, err = installHandler.HandleInstallSnapshot(ctx, request, payload)
	} else if appendHandler != nil {
		n, err = appendHandler.HandleAppendEntries(ctx, request, payload[:])
	} else {
		n, err = e.handler.HandleRequest(ctx, request, payload[:])
	}
	cause := ctx.Err()
	cancel()
	if err != nil {
		return err
	}
	if cause != nil {
		return cause
	}
	if n != len(payload) {
		return ErrInvalidWriteCount
	}
	if err := validateRaftPayload(responseType, payload[:]); err != nil {
		return err
	}
	if err := conn.SetWriteDeadline(time.Now().Add(e.opts.ResponseWriteTimeout)); err != nil {
		return err
	}
	_, err = WriteFrame(conn, e.opts.Budget, protocol.Frame{
		Type: responseType, CorrelationID: request.CorrelationID,
		SenderID: e.opts.LocalID, RecipientID: request.SenderID, Payload: payload[:],
	})
	return err
}
