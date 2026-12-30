package raft

import "fmt"

// InstallSnapshot is scalar metadata. The driver owns chunk bytes separately.
type InstallSnapshot struct {
	From, To          NodeID
	Term              Term
	TransferID        uint64
	Boundary          LogMetadata
	TotalSize, Offset uint64
	Length            uint32
	Final             bool
}

// InstallSnapshotResponse retains immutable original-request association.
// Status values are logical: rejected, chunk accepted, installed, already applied.
type InstallSnapshotResponse struct {
	From, To          NodeID
	Term, RequestTerm Term
	TransferID        uint64
	RequestBoundary   LogMetadata
	NextOffset        uint64
	Status            uint8
}

// SnapshotStage requests synchronous owner-side file/state work. No ordinary
// event may run until the exact scalar stage has completed or failed.
type SnapshotStage struct {
	Request      InstallSnapshot
	Boundary     LogMetadata
	ExpectedLog  LogMetadata
	RetainSuffix bool
	Compact      bool
}

// SnapshotCompletion is trusted owner bookkeeping after a successful stage.
// Rejected denotes a transfer offset/association rejection without mutation.
type SnapshotCompletion struct {
	TransferID uint64
	Boundary   LogMetadata
	NextOffset uint64
	Installed  bool
	Rejected   bool
}

func validateInstallSnapshot(v InstallSnapshot, cfg Config) error {
	if err := validateSender(v.From, v.To, cfg); err != nil {
		return err
	}
	if v.Term == 0 || v.TransferID == 0 || v.Boundary.LastIndex == 0 || v.Boundary.LastTerm == 0 || v.Boundary.LastTerm > v.Term ||
		v.TotalSize < 128 || v.TotalSize > 512<<20 || v.Offset > v.TotalSize || v.Length == 0 || v.Length > 64<<10 ||
		uint64(v.Length) > v.TotalSize-v.Offset || v.Final != (uint64(v.Length) == v.TotalSize-v.Offset) {
		return ErrInvalidEvent
	}
	return nil
}

func (n *Node) receiveInstallSnapshot(request InstallSnapshot, timeout uint64) ([]Effect, error) {
	current := n.state.DurableHardState
	if request.Term < current.Term {
		return []Effect{n.snapshotReply(request, current.Term, 0, 0)}, nil
	}
	if timeout == 0 {
		return nil, ErrInvalidEvent
	}
	if request.Boundary.LastIndex > n.boundary.LastIndex && request.Boundary.LastTerm < n.boundary.LastTerm {
		return n.fail(ErrInvariantViolation)
	}
	if n.state.Role == RoleLeader && request.Term == current.Term {
		return n.fail(ErrInvariantViolation)
	}
	if n.state.Role != RoleFollower && n.state.Role != RoleCandidate && n.state.Role != RoleLeader {
		return n.fail(ErrInvariantViolation)
	}
	var effect Effect
	if request.Boundary.LastIndex <= n.state.LastApplied {
		if term, found, err := n.lookupTerm(request.Boundary.LastIndex); err != nil {
			return n.fail(err)
		} else if found && term != request.Boundary.LastTerm {
			return n.fail(ErrInvariantViolation)
		}
		effect = n.snapshotReply(request, request.Term, request.TotalSize, 3)
	} else {
		term, found, err := n.lookupTerm(request.Boundary.LastIndex)
		if err != nil {
			return n.fail(err)
		}
		retain := found && term == request.Boundary.LastTerm
		if !retain && request.Boundary.LastIndex <= n.state.CommitIndex {
			return n.fail(ErrInvariantViolation)
		}
		expected := request.Boundary
		if retain {
			expected = n.state.Log
		}
		effect = Effect{Kind: EffectStageSnapshot, SnapshotStage: SnapshotStage{Request: request, Boundary: request.Boundary, ExpectedLog: expected, RetainSuffix: retain}}
	}
	n.becomeFollower()
	n.resetElectionTimer(timeout)
	if request.Term > current.Term {
		pending := pendingElection{count: 1}
		pending.effects[0] = effect
		return n.beginPersistence(HardState{Term: request.Term}, pending)
	}
	return []Effect{effect}, nil
}

func (n *Node) prepareCompaction() ([]Effect, error) {
	if n.state.LastApplied == 0 || n.state.LastApplied <= n.boundary.LastIndex {
		return nil, ErrInvalidEvent
	}
	term, found, err := n.lookupTerm(n.state.LastApplied)
	if err != nil {
		return n.fail(err)
	}
	if !found {
		return n.fail(ErrInvariantViolation)
	}
	return []Effect{{Kind: EffectStageSnapshot, SnapshotStage: SnapshotStage{Boundary: LogMetadata{LastIndex: n.state.LastApplied, LastTerm: term}, ExpectedLog: n.state.Log, RetainSuffix: true, Compact: true}}}, nil
}

func (n *Node) completeSnapshotStage(result SnapshotCompletion) ([]Effect, error) {
	if n.snapshotStage == nil {
		return n.fail(ErrInvariantViolation)
	}
	stage := *n.snapshotStage
	if result.TransferID != stage.Request.TransferID || result.Boundary != stage.Boundary {
		return n.fail(ErrInvariantViolation)
	}
	if result.Rejected {
		if stage.Compact || result.Installed || result.NextOffset != 0 {
			return n.fail(ErrInvariantViolation)
		}
		if err := n.verifyConfirmedLog(n.state.Log); err != nil {
			return n.fail(err)
		}
		n.snapshotStage = nil
		n.state.SnapshotPending = false
		return []Effect{n.snapshotReply(stage.Request, n.state.DurableHardState.Term, 0, 0)}, nil
	}
	if result.Installed {
		if !stage.Compact && !stage.Request.Final {
			return n.fail(ErrInvariantViolation)
		}
		position, err := lookupLogPosition(n.log, stage.ExpectedLog, stage.Boundary, stage.ExpectedLog.LastIndex)
		if err != nil || position.term != stage.ExpectedLog.LastTerm || stage.Boundary.LastIndex < n.state.LastApplied {
			return n.fail(fmt.Errorf("%w: installed snapshot log: %v", ErrInvariantViolation, err))
		}
		n.boundary = stage.Boundary
		n.state.LogBoundary = stage.Boundary
		n.state.Log = stage.ExpectedLog
		if n.state.CommitIndex < stage.Boundary.LastIndex {
			n.state.CommitIndex = stage.Boundary.LastIndex
		}
		n.state.LastApplied = stage.Boundary.LastIndex
	} else {
		if stage.Compact || stage.Request.Final {
			return n.fail(ErrInvariantViolation)
		}
		if err := n.verifyConfirmedLog(n.state.Log); err != nil {
			return n.fail(err)
		}
	}
	if stage.Compact {
		if result.NextOffset != 0 {
			return n.fail(ErrInvariantViolation)
		}
		n.snapshotStage = nil
		n.state.SnapshotPending = false
		return nil, nil
	}
	end := stage.Request.Offset + uint64(stage.Request.Length)
	if result.NextOffset != end {
		return n.fail(ErrInvariantViolation)
	}
	n.snapshotStage = nil
	n.state.SnapshotPending = false
	status := uint8(1)
	if result.Installed {
		status = 2
	}
	return []Effect{n.snapshotReply(stage.Request, n.state.DurableHardState.Term, end, status)}, nil
}

func (n *Node) snapshotReply(request InstallSnapshot, term Term, offset uint64, status uint8) Effect {
	return Effect{Kind: EffectSendSnapshotResponse, SnapshotResponse: InstallSnapshotResponse{From: n.config.LocalID, To: request.From, Term: term, RequestTerm: request.Term, TransferID: request.TransferID, RequestBoundary: request.Boundary, NextOffset: offset, Status: status}}
}

func (n *Node) receiveSnapshotResponse(response InstallSnapshotResponse, timeout uint64) ([]Effect, error) {
	if response.Term > n.state.WorkingHardState.Term {
		return n.persistHigherTerm(response.Term, timeout)
	}
	if n.state.Role != RoleLeader || response.Term != n.state.DurableHardState.Term || response.RequestTerm != response.Term {
		return nil, nil
	}
	if response.Status != 2 && response.Status != 3 {
		return nil, nil
	}
	if response.RequestBoundary.LastIndex < n.boundary.LastIndex {
		return nil, nil
	}
	term, found, err := n.lookupTerm(response.RequestBoundary.LastIndex)
	if err != nil {
		return n.fail(err)
	}
	if !found || term != response.RequestBoundary.LastTerm {
		return n.fail(ErrInvariantViolation)
	}
	for i, member := range n.config.Members {
		if member != response.From {
			continue
		}
		progress := &n.state.Progress[i]
		if progress.Node != member || member == n.config.LocalID {
			return n.fail(ErrInvariantViolation)
		}
		confirmed := response.RequestBoundary.LastIndex
		if confirmed > progress.MatchIndex {
			progress.MatchIndex = confirmed
		}
		if confirmed == LogIndex(^uint64(0)) {
			progress.NextIndex = confirmed
			progress.NextExhausted = true
		} else if !progress.NextExhausted && progress.NextIndex < confirmed+1 {
			progress.NextIndex = confirmed + 1
		}
		if err := n.advanceLeaderCommit(); err != nil {
			return n.fail(err)
		}
		return nil, nil
	}
	return n.fail(ErrInvariantViolation)
}

// NewNodeWithCheckpoint activates a compacted log only after the coordinator
// has independently validated its durable checkpoint and restored KV state.
func NewNodeWithCheckpoint(cfg Config, recovered HardState, log LogView, applied LogMetadata) (*Node, error) {
	return newNodeWithBoundary(cfg, recovered, log, applied, true)
}
