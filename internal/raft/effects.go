package raft

// MaxEffectsPerStep bounds logical output for three configured members.
const MaxEffectsPerStep = 2

// PersistenceID identifies one operation in one node incarnation.
//
// It is logical driver metadata, not a term, RPC ID or disk encoding.
// All fields are positive for an emitted persistence operation.
type PersistenceID struct {
	Node        NodeID
	Incarnation uint64
	Sequence    uint64
}

// PersistenceBatch requests durable replacement of election HardState.
type PersistenceBatch struct {
	ID    PersistenceID
	State HardState
}

// EventKind identifies the active fields in an Event.
type EventKind uint8

const (
	// EventTick advances accepted logical time by one tick.
	EventTick EventKind = iota + 1
	// EventRequestVote delivers a logical vote request.
	EventRequestVote
	// EventRequestVoteResponse delivers a logical vote response.
	EventRequestVoteResponse
	// EventPersistenceSucceeded confirms an identified durable operation.
	EventPersistenceSucceeded
	// EventPersistenceFailed reports an identified persistence failure.
	EventPersistenceFailed
	// EventAppendEntries delivers an empty logical AppendEntries request.
	EventAppendEntries
	// EventAppendEntriesResponse delivers its logical response.
	EventAppendEntriesResponse
)

// Event is a tagged logical input.
//
// Inactive payload fields must be zero. NextElectionTimeoutTicks supplies
// an external choice only when the transition resets/rearms the timer.
// Its semantic validation belongs to that transition.
//
// Persistence IDs are matched by the node, including zero/foreign IDs;
// shape validation must not hide completion mismatches.
type Event struct {
	Kind EventKind

	RequestVote           RequestVote
	RequestVoteResponse   RequestVoteResponse
	AppendEntries         AppendEntries
	AppendEntriesResponse AppendEntriesResponse

	PersistenceID    PersistenceID
	PersistenceError error

	NextElectionTimeoutTicks uint64
}

// EffectKind identifies the active fields in an Effect.
type EffectKind uint8

const (
	// EffectPersist requests one durable HardState operation.
	EffectPersist EffectKind = iota + 1
	// EffectSendRequestVote releases an executable vote request.
	EffectSendRequestVote
	// EffectSendRequestVoteResponse releases an executable vote response.
	EffectSendRequestVoteResponse
	// EffectSendAppendEntries releases an empty AppendEntries request.
	EffectSendAppendEntries
	// EffectSendAppendEntriesResponse releases its logical response.
	EffectSendAppendEntriesResponse
)

// Effect is copied output with exactly one active payload.
//
// A persist effect is returned alone. Messages dependent on that operation
// are released only after its matching persistence-success transition.
type Effect struct {
	Kind EffectKind

	Persistence           PersistenceBatch
	RequestVote           RequestVote
	RequestVoteResponse   RequestVoteResponse
	AppendEntries         AppendEntries
	AppendEntriesResponse AppendEntriesResponse
}

func validPersistenceID(id PersistenceID) bool {
	return id.Node != 0 && id.Incarnation != 0 && id.Sequence != 0
}

// validateEventShape checks tagged-field usage, not active message semantics.
//
// Clearing the selected payload in this local value leaves only forbidden
// inactive fields to inspect. The caller's Event is unchanged.
func validateEventShape(event Event) error {
	switch event.Kind {
	case EventTick:
	case EventRequestVote:
		event.RequestVote = RequestVote{}
	case EventRequestVoteResponse:
		event.RequestVoteResponse = RequestVoteResponse{}
	case EventPersistenceSucceeded:
		event.PersistenceID = PersistenceID{}
	case EventPersistenceFailed:
		if event.PersistenceError == nil {
			return ErrInvalidEvent
		}
		event.PersistenceID = PersistenceID{}
		event.PersistenceError = nil
	case EventAppendEntries:
		event.AppendEntries = AppendEntries{}
	case EventAppendEntriesResponse:
		event.AppendEntriesResponse = AppendEntriesResponse{}
	default:
		return ErrInvalidEvent
	}

	if event.RequestVote != (RequestVote{}) ||
		event.RequestVoteResponse != (RequestVoteResponse{}) ||
		event.AppendEntries != (AppendEntries{}) ||
		event.AppendEntriesResponse != (AppendEntriesResponse{}) ||
		event.PersistenceID != (PersistenceID{}) ||
		event.PersistenceError != nil {
		return ErrInvalidEvent
	}
	return nil
}

// validateEffects checks bounded tagged output and the persist/send boundary.
// It does not establish that a persistence completion actually occurred.
func validateEffects(effects []Effect) error {
	if len(effects) > MaxEffectsPerStep {
		return ErrInvariantViolation
	}

	for _, effect := range effects {
		switch effect.Kind {
		case EffectPersist:
			if len(effects) != 1 || !validPersistenceID(effect.Persistence.ID) {
				return ErrInvariantViolation
			}
			effect.Persistence = PersistenceBatch{}

		case EffectSendRequestVote:
			if effect.RequestVote == (RequestVote{}) {
				return ErrInvariantViolation
			}
			effect.RequestVote = RequestVote{}

		case EffectSendRequestVoteResponse:
			if effect.RequestVoteResponse == (RequestVoteResponse{}) {
				return ErrInvariantViolation
			}
			effect.RequestVoteResponse = RequestVoteResponse{}

		case EffectSendAppendEntries:
			if effect.AppendEntries == (AppendEntries{}) {
				return ErrInvariantViolation
			}
			effect.AppendEntries = AppendEntries{}

		case EffectSendAppendEntriesResponse:
			if effect.AppendEntriesResponse == (AppendEntriesResponse{}) {
				return ErrInvariantViolation
			}
			effect.AppendEntriesResponse = AppendEntriesResponse{}

		default:
			return ErrInvariantViolation
		}

		if effect.Persistence != (PersistenceBatch{}) ||
			effect.RequestVote != (RequestVote{}) ||
			effect.RequestVoteResponse != (RequestVoteResponse{}) ||
			effect.AppendEntries != (AppendEntries{}) ||
			effect.AppendEntriesResponse != (AppendEntriesResponse{}) {
			return ErrInvariantViolation
		}
	}
	return nil
}
