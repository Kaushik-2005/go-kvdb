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

// PersistenceBatch requests a durable hard-state transition and optional
// suffix replacement. State describes the resulting hard state.
//
// Log descriptors belong to the effect consumer. Command bytes are borrowed;
// the consumer must obtain budgeted ownership before retaining them.
// Success requires completion of every requested durability operation.
type PersistenceBatch struct {
	ID    PersistenceID
	State HardState
	Log   *LogMutation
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
	// EventAppendEntries delivers a logical AppendEntries request.
	EventAppendEntries
	// EventAppendEntriesResponse delivers its logical response.
	EventAppendEntriesResponse
	// EventApplyReady requests the next committed entry.
	EventApplyReady
	// EventApplicationSucceeded confirms the outstanding application.
	EventApplicationSucceeded
	// EventApplicationFailed reports unsuccessful application.
	EventApplicationFailed
	// EventProposeCommand requests a local leader append of opaque command bytes.
	EventProposeCommand
	EventCompactLog
	EventInstallSnapshot
	EventInstallSnapshotResponse
	EventSnapshotStageSucceeded
	EventSnapshotStageFailed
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

	ApplicationIndex LogIndex
	ApplicationError error

	Proposal *CommandProposal

	NextElectionTimeoutTicks uint64
	InstallSnapshot          InstallSnapshot
	SnapshotResponse         InstallSnapshotResponse
	SnapshotCompletion       SnapshotCompletion
	SnapshotError            error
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
	// EffectSendAppendEntries releases a heartbeat or one-entry request.
	EffectSendAppendEntries
	// EffectSendAppendEntriesResponse releases its logical response.
	EffectSendAppendEntriesResponse
	// EffectApply requests synchronous application of one committed entry.
	EffectApply
	// EffectSnapshotRequired asks the driver to transfer a durable snapshot.
	// It contains no file handles, buffers or wire representation.
	EffectSnapshotRequired
	EffectStageSnapshot
	EffectSendSnapshotResponse
)

// SnapshotRequirement identifies one peer that cannot be served from the
// retained suffix. The driver must preserve this leadership-term association.
type SnapshotRequirement struct {
	From     NodeID
	To       NodeID
	Term     Term
	Boundary LogMetadata
}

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

	// Application owns its descriptor and borrows confirmed command bytes.
	// Consume synchronously before delivering its completion.
	Application *Entry

	SnapshotRequired SnapshotRequirement
	SnapshotStage    SnapshotStage
	SnapshotResponse InstallSnapshotResponse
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
	case EventCompactLog:
		if event.NextElectionTimeoutTicks != 0 {
			return ErrInvalidEvent
		}
	case EventInstallSnapshot:
		event.InstallSnapshot = InstallSnapshot{}
	case EventInstallSnapshotResponse:
		event.SnapshotResponse = InstallSnapshotResponse{}
	case EventSnapshotStageSucceeded:
		if event.NextElectionTimeoutTicks != 0 {
			return ErrInvalidEvent
		}
		event.SnapshotCompletion = SnapshotCompletion{}
	case EventSnapshotStageFailed:
		if event.SnapshotError == nil || event.NextElectionTimeoutTicks != 0 {
			return ErrInvalidEvent
		}
		event.SnapshotCompletion = SnapshotCompletion{}
		event.SnapshotError = nil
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
	case EventApplyReady:
		if event.NextElectionTimeoutTicks != 0 {
			return ErrInvalidEvent
		}
	case EventApplicationSucceeded:
		if event.NextElectionTimeoutTicks != 0 {
			return ErrInvalidEvent
		}
		event.ApplicationIndex = 0
	case EventApplicationFailed:
		if event.ApplicationError == nil ||
			event.NextElectionTimeoutTicks != 0 {
			return ErrInvalidEvent
		}
		event.ApplicationIndex = 0
		event.ApplicationError = nil
	case EventProposeCommand:
		if event.Proposal == nil || event.NextElectionTimeoutTicks != 0 {
			return ErrInvalidEvent
		}
		event.Proposal = nil
	default:
		return ErrInvalidEvent
	}

	if event.RequestVote != (RequestVote{}) ||
		event.RequestVoteResponse != (RequestVoteResponse{}) ||
		event.AppendEntries != (AppendEntries{}) ||
		event.AppendEntriesResponse != (AppendEntriesResponse{}) ||
		event.PersistenceID != (PersistenceID{}) ||
		event.PersistenceError != nil ||
		event.ApplicationIndex != 0 ||
		event.ApplicationError != nil ||
		event.Proposal != nil || event.InstallSnapshot != (InstallSnapshot{}) ||
		event.SnapshotResponse != (InstallSnapshotResponse{}) || event.SnapshotCompletion != (SnapshotCompletion{}) || event.SnapshotError != nil {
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
		case EffectStageSnapshot:
			stage := effect.SnapshotStage
			if len(effects) != 1 || stage.Boundary.LastIndex == 0 || stage.Boundary.LastTerm == 0 || !validLogMetadata(stage.ExpectedLog) || stage.ExpectedLog.LastIndex < stage.Boundary.LastIndex {
				return ErrInvariantViolation
			}
			if stage.Compact && (stage.Request != (InstallSnapshot{}) || !stage.RetainSuffix) {
				return ErrInvariantViolation
			}
			if !stage.Compact && (stage.Request.TransferID == 0 || stage.Request.Boundary != stage.Boundary) {
				return ErrInvariantViolation
			}
			effect.SnapshotStage = SnapshotStage{}
		case EffectSendSnapshotResponse:
			if effect.SnapshotResponse.Term == 0 || effect.SnapshotResponse.TransferID == 0 || effect.SnapshotResponse.Status > 3 {
				return ErrInvariantViolation
			}
			effect.SnapshotResponse = InstallSnapshotResponse{}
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

		case EffectApply:
			if len(effects) != 1 || effect.Application == nil {
				return ErrInvariantViolation
			}
			if err := validateEntry(
				*effect.Application, effect.Application.Term,
			); err != nil {
				return ErrInvariantViolation
			}
			effect.Application = nil

		case EffectSnapshotRequired:
			request := effect.SnapshotRequired
			if request.From == 0 || request.To == 0 || request.From == request.To ||
				request.Term == 0 || request.Boundary.LastIndex == 0 ||
				request.Boundary.LastTerm == 0 || request.Boundary.LastTerm > request.Term {
				return ErrInvariantViolation
			}
			effect.SnapshotRequired = SnapshotRequirement{}

		default:
			return ErrInvariantViolation
		}

		if effect.Persistence != (PersistenceBatch{}) ||
			effect.RequestVote != (RequestVote{}) ||
			effect.RequestVoteResponse != (RequestVoteResponse{}) ||
			effect.AppendEntries != (AppendEntries{}) ||
			effect.AppendEntriesResponse != (AppendEntriesResponse{}) ||
			effect.Application != nil ||
			effect.SnapshotRequired != (SnapshotRequirement{}) || effect.SnapshotStage != (SnapshotStage{}) || effect.SnapshotResponse != (InstallSnapshotResponse{}) {
			return ErrInvariantViolation
		}
	}
	return nil
}
