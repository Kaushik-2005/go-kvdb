package raft

import "errors"

var (
	// ErrInvalidConfig identifies invalid construction inputs.
	ErrInvalidConfig = errors.New("raft: invalid configuration")

	// ErrInvalidNode identifies a nil or uninitialized node.
	ErrInvalidNode = errors.New("raft: invalid node")

	// ErrInvalidEvent identifies malformed logical input.
	ErrInvalidEvent = errors.New("raft: invalid event")

	// ErrUnknownPeer identifies an un-configured message sender.
	ErrUnknownPeer = errors.New("raft: unknown peer")

	// ErrPersistencePending identifies temporarily blocked event admission.
	ErrPersistencePending = errors.New("raft: persistence pending")

	// ErrInvariantViolation identifies an internal or driver contract failure.
	ErrInvariantViolation = errors.New("raft: invariant violation")

	// ErrPersistenceFailed identifies unsuccessful durable-state completion.
	ErrPersistenceFailed = errors.New("raft: persistence failed")

	// ErrNodeFailed identifies a permanently failed node instance.
	ErrNodeFailed = errors.New("raft: node failed")

	// ErrTermExhausted identifies an impossible required term increment.
	ErrTermExhausted = errors.New("raft: term exhausted")

	// ErrPersistenceIDExhausted identifies exhausted persistence sequences.
	ErrPersistenceIDExhausted = errors.New("raft: persistence IDs exhausted")

	// ErrInvalidLog identifies an invalid log view supplied for construction.
	ErrInvalidLog = errors.New("raft: invalid log view")
)
