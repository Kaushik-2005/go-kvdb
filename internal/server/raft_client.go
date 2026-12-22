package server

import (
	"context"
	"errors"
	"sync/atomic"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/protocol"
	"go-kvdb/internal/transport"
)

// ErrClientListenerDisabled identifies a node constructed without a client
// listener. Enabling KV application alone does not open a client socket.
var ErrClientListenerDisabled = errors.New("server: client listener disabled")

// ClientAddr returns the separate database client address. Addr continues to
// return the peer address. Disabled listeners return ErrClientListenerDisabled;
// configured listeners reject access once their shutdown begins.
func (n *ReplicationNode) ClientAddr() (string, error) {
	if n == nil {
		return "", errDriverUnavailable
	}
	if n.client == nil {
		return "", ErrClientListenerDisabled
	}
	return n.client.Addr()
}

// The coordinator publishes ready only after driver assignment and startup.
// The atomic load prevents callbacks from reading construction-time state.
// execute borrows command/dst until return; it never retains either slice.
type replicationClientHandler struct {
	ready   *atomic.Bool
	execute func(context.Context, []byte, []byte) (CommandOutcome, error)
}

var _ transport.ClientHandler = (*replicationClientHandler)(nil)

func (h *replicationClientHandler) HandleCommand(ctx context.Context, command, dst []byte) (protocol.ClientStatus, int, error) {
	if h == nil || h.ready == nil || !h.ready.Load() {
		return protocol.ClientStatusUnavailable, 0, nil
	}
	if h.execute == nil {
		return 0, 0, errDriverInvariant
	}
	outcome, err := h.execute(ctx, command, dst)
	if err != nil {
		var execution *ExecutionError
		if !errors.As(err, &execution) || execution == nil || execution.Err == nil {
			return 0, 0, errors.Join(errDriverInvariant, err)
		}
		// Preserve uncertainty even if an inconsistent lower layer supplied
		// an operational code that otherwise denotes a known local rejection.
		var submission *raftSubmissionError
		if errors.As(err, &submission) && submission != nil && submission.MayHaveExecuted {
			return protocol.ClientStatusOutcomeUnknown, 0, nil
		}
		switch execution.Code {
		case CodeNotLeader:
			return protocol.ClientStatusNotLeader, 0, nil
		case CodeOverloaded:
			return protocol.ClientStatusOverloaded, 0, nil
		case CodeUnavailable:
			return protocol.ClientStatusUnavailable, 0, nil
		case CodeOutcomeUnknown:
			return protocol.ClientStatusOutcomeUnknown, 0, nil
		default:
			return 0, 0, errors.Join(errDriverInvariant, err)
		}
	}
	if outcome.Rejection.Code != "" {
		if outcome.ResultSize != 0 {
			return 0, 0, errDriverInvariant
		}
		switch outcome.Rejection.Code {
		case kv.CodeInvalidArgument:
			return protocol.ClientStatusInvalidArgument, 0, nil
		case kv.CodeCommandTooLarge:
			return protocol.ClientStatusCommandTooLarge, 0, nil
		case kv.CodeRequestIDConflict:
			return protocol.ClientStatusRequestIDConflict, 0, nil
		case kv.CodeStaleRequest:
			return protocol.ClientStatusStaleRequest, 0, nil
		case kv.CodeOutOfSequence:
			return protocol.ClientStatusOutOfSequence, 0, nil
		case kv.CodeSessionCapacityExceeded:
			return protocol.ClientStatusSessionCapacityExceeded, 0, nil
		case kv.CodeResourceLimitExceeded:
			return protocol.ClientStatusResourceLimitExceeded, 0, nil
		default:
			return 0, 0, errDriverInvariant
		}
	}
	if outcome.ResultSize < kv.ResultPrefixSize || outcome.ResultSize > kv.MaxResultSize || outcome.ResultSize > len(dst) {
		return 0, 0, errDriverInvariant
	}
	return protocol.ClientStatusCompleted, outcome.ResultSize, nil
}
