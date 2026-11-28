package server

import (
	"errors"
	"fmt"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage"
)

var (
	// ErrInvalidStandaloneHistory identifies commands that could not have
	// been persisted by a conforming standalone execution path.
	ErrInvalidStandaloneHistory = errors.New("server: invalid standalone history")

	// ErrStandaloneInvariant identifies an internal orchestration failure.
	ErrStandaloneInvariant = errors.New("server: standalone invariant violation")
)

// newStandaloneReplayState selects the persisted semantics implementation.
//
// Selection precedes state construction. The returned state borrows budget.
// Its caller owns the private state and must close it if recovery fails.
func newStandaloneReplayState(
	profile uint32,
	budget *resource.Budget,
) (*kv.State, error) {
	if profile != standaloneSemanticsProfile {
		return nil, fmt.Errorf(
			"%w: profile %d", storage.ErrUnsupportedProfile, profile,
		)
	}
	return kv.NewState(budget)
}

// replayStandaloneCommand applies one validated WAL command privately.
//
// command is borrowed for this call only. KV evaluation creates any retained
// ownership. The function neither appends commands nor exposes recovered state.
//
// Duplicate and rejected commands are fatal history violations. Operational
// evaluation errors remain operational errors, including budget exhaustion.
//
// Successful replay does not establish durability. The caller must complete
// storage recovery before exposing the reconstructed state.
func replayStandaloneCommand(state *kv.State, command []byte) error {
	decision, err := state.Evaluate(command)
	if err != nil {
		return fmt.Errorf("evaluate recovered command: %w", err)
	}
	if decision == nil {
		return fmt.Errorf("%w: nil replay decision", ErrStandaloneInvariant)
	}
	defer decision.Close()

	switch decision.Kind() {
	case kv.DecisionRejected:
		rejection, ok := decision.Rejection()
		if !ok || rejection.Code == "" {
			return fmt.Errorf(
				"%w: invalid replay rejection", ErrStandaloneInvariant,
			)
		}
		return fmt.Errorf(
			"%w: deterministic rejection %s",
			ErrInvalidStandaloneHistory, rejection.Code,
		)

	case kv.DecisionDuplicate:
		return fmt.Errorf(
			"%w: persisted duplicate request", ErrInvalidStandaloneHistory,
		)

	case kv.DecisionPrepared:
		prepared, ok := decision.Prepared()
		if !ok || prepared == nil {
			return fmt.Errorf(
				"%w: missing replay plan", ErrStandaloneInvariant,
			)
		}
		if err := state.Apply(prepared); err != nil {
			return fmt.Errorf(
				"%w: apply recovered command: %w",
				ErrStandaloneInvariant, err,
			)
		}
		return nil

	default:
		return fmt.Errorf(
			"%w: unknown replay decision", ErrStandaloneInvariant,
		)
	}
}
