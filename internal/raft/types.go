// Package raft defines deterministic consensus state and logical effects.
// It does not perform storage, network, clock or goroutine operations.
package raft

import (
	"fmt"
	"slices"
)

// NodeID identifies a configured member. Zero is invalid.
type NodeID uint64

// Term identifies a Raft term. Zero is the initial term.
type Term uint64

// LogIndex identifies a log position. Zero denotes the empty-log boundary.
type LogIndex uint64

// Role is a consensus role, independent of execution lifecycle.
type Role uint8

const (
	//RoleFollower is the initial and recovered role.
	RoleFollower Role = iota + 1
	// RoleCandidate identifies an election participant.
	RoleCandidate
	// RoleLeader identifies an elected leader.
	RoleLeader
)

// Lifecycle describes whether the core can process input.
type Lifecycle uint8

const (
	// LifecycleReady permits ordinary event processing.
	LifecycleReady Lifecycle = iota + 1
	// LifecyclePersistencePending permits only persistence resolution.
	LifecyclePersistencePending
	// LifecycleFailed permanently prevents protocol activity.
	LifecycleFailed
)

// HardState is the persistent election state.
//
// VotedFor zero means no vote. This logical type does not define a disk format.
type HardState struct {
	Term     Term
	VotedFor NodeID
}

// LogMetadata describes the last validated log position.
// An empty log has both fields zero.
type LogMetadata struct {
	LastIndex LogIndex
	LastTerm  Term
}

// RequestVote is a logical election request.
// From is the candidate identity.
type RequestVote struct {
	From    NodeID
	To      NodeID
	Term    Term
	LastLog LogMetadata
}

// RequestVoteResponse is a logical election response.
//
// Term is the responder's term. RequestTerm identifies the request answered.
// RequestTerm is driver correlation metadata, not a new Raft wire field.
type RequestVoteResponse struct {
	From        NodeID
	To          NodeID
	Term        Term
	RequestTerm Term
	VoteGranted bool
}

// Config identifies one instance in the fixed three-member cluster.
//
// Incarnation is assigned externally and must change when replacing a node
// instance within the driver's completion-routing domain.
type Config struct {
	LocalID NodeID
	Members [3]NodeID

	Incarnation                 uint64
	InitialElectionTimeoutTicks uint64
	HeartbeatIntervalTicks      uint64
}

// Snapshot is copied diagnostic state, including during pending/failure.
//
// DurableHardState means last confirmed durable state, not knowledge of
// whether an unconfirmed write reached storage.
type Snapshot struct {
	LocalID NodeID
	Members [3]NodeID

	Role      Role
	Lifecycle Lifecycle

	WorkingHardState HardState
	DurableHardState HardState
	Log              LogMetadata

	GrantedVoteCount uint8
	PendingID        PersistenceID

	ElectionElapsedTicks  uint64
	ElectionTimeoutTicks  uint64
	HeartbeatElapsedTicks uint64
}

// prepareConfig validates inputs and sorts a copied membership array.
// Failure returns a zero Config and never modifies caller-owned state.
func prepareConfig(
	cfg Config,
	recovered HardState,
	log LogMetadata,
) (Config, error) {
	if cfg.LocalID == 0 || cfg.Incarnation == 0 ||
		cfg.InitialElectionTimeoutTicks == 0 ||
		cfg.HeartbeatIntervalTicks == 0 {
		return Config{}, fmt.Errorf(
			"%w: zero node identity, incarnation or timer setting",
			ErrInvalidConfig,
		)
	}

	slices.Sort(cfg.Members[:])
	for i, member := range cfg.Members {
		if member == 0 || (i > 0 && member == cfg.Members[i-1]) {
			return Config{}, fmt.Errorf(
				"%w: membership must contain three distinct positive IDs",
				ErrInvalidConfig,
			)
		}
	}
	if !hasMember(cfg.Members, cfg.LocalID) {
		return Config{}, fmt.Errorf(
			"%w: local node absent from membership", ErrInvalidConfig,
		)
	}
	if recovered.Term == 0 && recovered.VotedFor != 0 {
		return Config{}, fmt.Errorf(
			"%w: vote in initial term", ErrInvalidConfig,
		)
	}
	if recovered.VotedFor != 0 &&
		!hasMember(cfg.Members, recovered.VotedFor) {
		return Config{}, fmt.Errorf(
			"%w: recovered vote names an unknown member", ErrInvalidConfig,
		)
	}
	if !validLogMetadata(log) || log.LastTerm > recovered.Term {
		return Config{}, fmt.Errorf(
			"%w: inconsistent recovered log metadata", ErrInvalidConfig,
		)
	}
	return cfg, nil
}

func hasMember(members [3]NodeID, id NodeID) bool {
	for _, member := range members {
		if member == id {
			return true
		}
	}
	return false
}

func validLogMetadata(log LogMetadata) bool {
	return (log.LastIndex == 0 && log.LastTerm == 0) ||
		(log.LastIndex != 0 && log.LastTerm != 0)
}

// logUpToDate requires structurally validated metadata.
// Last-log term takes precedence over last-log index.
func logUpToDate(candidate, local LogMetadata) bool {
	if candidate.LastTerm != local.LastTerm {
		return candidate.LastTerm > local.LastTerm
	}
	return candidate.LastIndex >= local.LastIndex
}

func validateSender(from, to NodeID, cfg Config) error {
	if to != cfg.LocalID || from == 0 || from == cfg.LocalID {
		return ErrInvalidEvent
	}
	if !hasMember(cfg.Members, from) {
		return ErrUnknownPeer
	}
	return nil
}

func validateVoteRequest(request RequestVote, cfg Config) error {
	if err := validateSender(request.From, request.To, cfg); err != nil {
		return err
	}
	if request.Term == 0 || !validLogMetadata(request.LastLog) ||
		request.LastLog.LastTerm > request.Term {
		return ErrInvalidEvent
	}
	return nil
}

func validateVoteResponse(response RequestVoteResponse, cfg Config) error {
	if err := validateSender(response.From, response.To, cfg); err != nil {
		return err
	}
	if response.Term == 0 || response.RequestTerm == 0 {
		return ErrInvalidEvent
	}

	// Do not require RequestTerm to match the local election here.
	// A structurally valid higher Term must be handled before deciding
	// whether this response contributes a vote.
	return nil
}

// AppendEntries represents an empty logical AppendEntries request.
//
// No entry payload is representable in this step. LeaderCommit must be zero.
// PrevLog identifies the preceding log position, including the zero boundary.
//
// This type does not define a wire encoding.
type AppendEntries struct {
	From         NodeID
	To           NodeID
	Term         Term
	PrevLog      LogMetadata
	LeaderCommit LogIndex
}

// AppendEntriesResponse represents a logical response.
//
// RequestTerm and RequestPrevLog preserve request association. They are
// logical driver metadata, not additional frozen wire fields.
//
// Success confirms the requested previous-log position. It does not establish
// commitment, application or authority to serve a linearizable read.
type AppendEntriesResponse struct {
	From           NodeID
	To             NodeID
	Term           Term
	RequestTerm    Term
	RequestPrevLog LogMetadata
	Success        bool
}

func validateAppendEntries(request AppendEntries, cfg Config) error {
	if err := validateSender(request.From, request.To, cfg); err != nil {
		return err
	}
	if request.Term == 0 ||
		!validLogMetadata(request.PrevLog) ||
		request.PrevLog.LastTerm > request.Term ||
		request.LeaderCommit != 0 {
		return ErrInvalidEvent
	}
	return nil
}

func validateAppendEntriesResponse(
	response AppendEntriesResponse,
	cfg Config,
) error {
	if err := validateSender(response.From, response.To, cfg); err != nil {
		return err
	}
	if response.Term == 0 ||
		response.RequestTerm == 0 ||
		!validLogMetadata(response.RequestPrevLog) ||
		response.RequestPrevLog.LastTerm > response.RequestTerm {
		return ErrInvalidEvent
	}

	// Request matching belongs to transition processing. An older request
	// association must not hide a structurally valid higher responder term.
	return nil
}
