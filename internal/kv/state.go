package kv

import (
	"bytes"
	"errors"
	"fmt"

	"go-kvdb/internal/resource"
)

var (
	// ErrInvalidState identifies a nil, zero-value, or closed state.
	ErrInvalidState = errors.New("kv: invalid state")

	// ErrInvalidBudget identifies a missing construction budget.
	ErrInvalidBudget = errors.New("kv: invalid budget")

	// ErrInvariantViolation identifies an internal lifecycle violation.
	ErrInvariantViolation = errors.New("kv: invariant violation")

	// ErrInvalidDecision identifies an invalid or closed decision.
	ErrInvalidDecision = errors.New("kv: invalid decision")

	// ErrInvalidPrepared identifies command access through a non-live plan.
	ErrInvalidPrepared = errors.New("kv: invalid prepared operation")

	// ErrNoResult identifies a decision without a completed result.
	ErrNoResult = errors.New("kv: no completed result")

	// ErrResultNotReady identifies a result awaiting application.
	ErrResultNotReady = errors.New("kv: result not ready")

	// ErrRevisionExhausted prevents revision-counter wraparound.
	ErrRevisionExhausted = errors.New("kv: revision exhausted")
)

const maxStateCounter = ^uint64(0)

// State owns deterministic KV and session state.
//
// State is single-owner and must not be copied. Its caller establishes
// persistence or commitment before applying a prepared operation.
type State struct {
	noCopy kvNoCopy

	budget   *resource.Budget
	entries  map[string]*stateEntry
	sessions map[SessionID]*sessionRecord

	revision  uint64
	usedBytes uint64
	pending   *Prepared
	snapshot  *Snapshot
	closed    bool
}

type stateEntry struct {
	key   ownedKey
	value ownedBytes
}

func (e *stateEntry) release() {
	if e == nil {
		return
	}
	e.key.release()
	e.value.release()
}

type sessionRecord struct {
	number  uint64
	command ownedBytes
	result  ownedBytes
}

func (r *sessionRecord) release() {
	if r == nil {
		return
	}
	r.command.release()
	r.result.release()
}

type mutationKind uint8

const (
	mutationNone mutationKind = iota
	mutationSet
	mutationDelete
)

type operationPlan struct {
	result    Result
	mutation  mutationKind
	nextBytes uint64
}

// NewState constructs empty profile 1 state using a borrowed budget.
//
// Callers must supply a budget created with resource.NewBudget. A nonnil
// zero-value budget fails when the first reservation is attempted.
func NewState(budget *resource.Budget) (*State, error) {
	if budget == nil {
		return nil, ErrInvalidBudget
	}

	return &State{
		budget:   budget,
		entries:  make(map[string]*stateEntry),
		sessions: make(map[SessionID]*sessionRecord),
	}, nil
}

func (s *State) valid() bool {
	return s != nil && !s.closed && s.budget != nil &&
		s.entries != nil && s.sessions != nil
}

// Evaluate determines a rejection, duplicate, or prepared operation.
//
// It changes no logical KV or session state. A successful prepared decision
// must be applied or discarded before another evaluation.
func (s *State) Evaluate(src []byte) (*Decision, error) {
	if !s.valid() {
		return nil, ErrInvalidState
	}
	if s.snapshot != nil {
		return nil, ErrSnapshotBusy
	}
	if s.pending != nil {
		return nil, ErrInvariantViolation
	}
	if s.usedBytes > MaxKVBytes ||
		len(s.entries) > MaxEntries || len(s.sessions) > MaxSessions {
		return nil, ErrInvariantViolation
	}

	command, rejection := DecodeCommandView(src)
	if rejection.Code != "" {
		return rejectedDecision(rejection), nil
	}

	previous := s.sessions[command.SessionID]
	if previous != nil {
		switch {
		case command.RequestNumber < previous.number:
			return rejectedDecision(Rejection{Code: CodeStaleRequest}), nil

		case command.RequestNumber == previous.number:
			if !bytes.Equal(src, previous.command.data) {
				return rejectedDecision(
					Rejection{Code: CodeRequestIDConflict},
				), nil
			}

			response, err := cloneOwnedBytes(s.budget, previous.result.data)
			if err != nil {
				return nil, err
			}
			return &Decision{
				kind:     DecisionDuplicate,
				response: response,
				ready:    true,
			}, nil

		default:
			if previous.number == maxStateCounter ||
				command.RequestNumber != previous.number+1 {
				return rejectedDecision(
					Rejection{Code: CodeOutOfSequence},
				), nil
			}
		}
	} else {
		if command.RequestNumber != 1 {
			return rejectedDecision(
				Rejection{Code: CodeOutOfSequence},
			), nil
		}
		if len(s.sessions) >= MaxSessions {
			return rejectedDecision(
				Rejection{Code: CodeSessionCapacityExceeded},
			), nil
		}
	}

	lookup, err := cloneOwnedKey(s.budget, command.Key)
	if err != nil {
		return nil, err
	}
	defer lookup.release()

	entry := s.entries[lookup.value]
	operation, rejection, err := s.evaluateOperation(command, entry)
	if err != nil {
		return nil, err
	}
	if rejection.Code != "" {
		return rejectedDecision(rejection), nil
	}

	if s.revision == maxStateCounter {
		return nil, ErrRevisionExhausted
	}

	decision := &Decision{kind: DecisionPrepared}
	prepared := &Prepared{
		owner:            s,
		decision:         decision,
		expectedRevision: s.revision,
		status:           preparedLive,
		sessionID:        command.SessionID,
		nextSession:      &sessionRecord{number: command.RequestNumber},
		mutation:         operation.mutation,
		entry:            entry,
		nextBytes:        operation.nextBytes,
	}
	decision.prepared = prepared

	complete := false
	defer func() {
		if !complete {
			prepared.Discard()
		}
	}()

	prepared.nextSession.command, err = cloneOwnedBytes(s.budget, src)
	if err != nil {
		return nil, err
	}

	resultSize, err := ResultEncodedSize(operation.result)
	if err != nil {
		return nil, fmt.Errorf("%w: result size: %w", ErrInvariantViolation, err)
	}

	prepared.nextSession.result, err = allocateOwnedBytes(s.budget, resultSize)
	if err != nil {
		return nil, err
	}

	n, err := EncodeResult(prepared.nextSession.result.data, operation.result)
	if err != nil {
		return nil, fmt.Errorf("%w: encode result: %w", ErrInvariantViolation, err)
	}
	if n != resultSize {
		return nil, ErrInvariantViolation
	}

	decision.response, err = cloneOwnedBytes(
		s.budget, prepared.nextSession.result.data,
	)
	if err != nil {
		return nil, err
	}

	if operation.mutation == mutationSet {
		value, err := cloneOwnedBytes(s.budget, command.Value)
		if err != nil {
			return nil, err
		}

		if entry == nil {
			prepared.created = &stateEntry{
				key:   lookup.take(),
				value: value.take(),
			}
		} else {
			prepared.replacement = value.take()
		}
	}

	s.pending = prepared
	complete = true
	return decision, nil
}

func rejectedDecision(rejection Rejection) *Decision {
	return &Decision{
		kind:      DecisionRejected,
		rejection: rejection,
	}
}

func (s *State) evaluateOperation(
	command Command,
	entry *stateEntry,
) (operationPlan, Rejection, error) {
	plan := operationPlan{
		result:    Result{Operation: command.Operation},
		nextBytes: s.usedBytes,
	}

	var remove, add uint64

	switch command.Operation {
	case OpPut:
		plan.mutation = mutationSet
		if entry == nil {
			if len(s.entries) >= MaxEntries {
				return operationPlan{},
					Rejection{Code: CodeResourceLimitExceeded}, nil
			}
			add = uint64(len(command.Key))
		} else {
			remove = uint64(len(entry.value.data))
		}
		add += uint64(len(command.Value))

	case OpGet:
		plan.result.Found = entry != nil
		if entry != nil {
			plan.result.Value = entry.value.data
		}
		return plan, Rejection{}, nil

	case OpDelete:
		plan.result.Deleted = entry != nil
		if entry == nil {
			return plan, Rejection{}, nil
		}
		plan.mutation = mutationDelete
		remove = uint64(len(entry.key.value)) + uint64(len(entry.value.data))

	case OpCAS:
		plan.result.Found = entry != nil
		if entry == nil || !bytes.Equal(command.Expected, entry.value.data) {
			return plan, Rejection{}, nil
		}
		plan.result.Swapped = true
		plan.mutation = mutationSet
		remove = uint64(len(entry.value.data))
		add = uint64(len(command.Value))

	default:
		return operationPlan{}, Rejection{}, ErrInvariantViolation
	}

	// Individual field lengths are already bounded by command validation.
	if remove > s.usedBytes {
		return operationPlan{}, Rejection{}, ErrInvariantViolation
	}
	base := s.usedBytes - remove
	if add > MaxKVBytes-base {
		return operationPlan{},
			Rejection{Code: CodeResourceLimitExceeded}, nil
	}

	plan.nextBytes = base + add
	return plan, Rejection{}, nil
}

// Apply installs a matching live prepared operation exactly once.
//
// The caller must first establish the required persistence or commitment.
// Application does not reevaluate the command.
func (s *State) Apply(p *Prepared) error {
	if !s.valid() {
		return ErrInvalidState
	}
	if s.snapshot != nil {
		return ErrSnapshotBusy
	}
	if p == nil || p.owner != s || !p.live() ||
		s.revision == maxStateCounter {
		return ErrInvariantViolation
	}
	if p.nextSession == nil || p.decision == nil ||
		p.decision.closed || p.decision.ready ||
		p.nextBytes > MaxKVBytes {
		return ErrInvariantViolation
	}

	switch p.mutation {
	case mutationNone:
		if p.created != nil || p.replacement.reservation != nil {
			return ErrInvariantViolation
		}
	case mutationSet:
		if (p.entry == nil) != (p.created != nil) {
			return ErrInvariantViolation
		}
	case mutationDelete:
		if p.entry == nil || p.created != nil ||
			p.replacement.reservation != nil {
			return ErrInvariantViolation
		}
	default:
		return ErrInvariantViolation
	}

	previous := s.sessions[p.sessionID]

	switch p.mutation {
	case mutationSet:
		if p.entry == nil {
			s.entries[p.created.key.value] = p.created
			p.created = nil
		} else {
			p.entry.value.release()
			p.entry.value = p.replacement.take()
		}
	case mutationDelete:
		delete(s.entries, p.entry.key.value)
		p.entry.release()
	}

	s.usedBytes = p.nextBytes
	s.sessions[p.sessionID] = p.nextSession
	p.nextSession = nil
	previous.release()

	s.revision++
	s.pending = nil

	p.decision.ready = true
	p.decision = nil
	p.entry = nil
	p.owner = nil
	p.status = preparedApplied

	return nil
}

// Close discards pending work and releases state-owned allocations.
//
// It first invalidates any export view. It does not close the borrowed budget
// or independently owned ready decisions.
func (s *State) Close() {
	if s == nil || s.closed {
		return
	}
	s.closed = true

	s.snapshot.Close()
	s.pending.Discard()

	for key, entry := range s.entries {
		delete(s.entries, key)
		entry.release()
	}
	for id, session := range s.sessions {
		delete(s.sessions, id)
		session.release()
	}

	s.entries = nil
	s.sessions = nil
	s.pending = nil
	s.usedBytes = 0
	s.budget = nil
}

// kvNoCopy supports static copy detection; it provides no synchronization.
type kvNoCopy struct{}

func (*kvNoCopy) Lock()   {}
func (*kvNoCopy) Unlock() {}
