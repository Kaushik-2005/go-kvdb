package raft

import "fmt"

// Node owns deterministic consensus state.
//
// Node is single-owner. Its caller must serialize all method calls.
// It must not be copied after construction.
//
// Node borrows a LogView under its controlled-update contract and owns no
// external handles.
// Construction performs no I/O. There is no Close method.
type Node struct {
	noCopy raftNoCopy

	initialized bool
	config      Config
	state       Snapshot
	log         LogView
	// boundary is captured at construction and may change only through an
	// explicitly coordinated snapshot transition. Public construction still
	// rejects compacted providers unless checkpoint activation is selected.
	boundary      LogMetadata
	snapshotStage *SnapshotStage

	sequence uint64
	votes    [3]bool
	pending  pendingElection
}

// NewNode constructs a ready follower from validated recovery inputs.
//
// The caller obtains recovered HardState and a validated log view from the
// appropriate recovery implementation. The caller retains ownership and
// follows LogView's controlled-update contract.
//
// Construction validates log boundaries without scanning every entry.
// It does not prove that the provider will follow the update contract.
//
// Incarnation must be fresh within the driver's completion-routing domain.
// NewNode cannot independently establish that freshness.
// Commit and application progress start at zero. Snapshot recovery must use
// NewNodeWithSnapshot after independently validating and restoring the state.
func NewNode(
	cfg Config,
	recovered HardState,
	log LogView,
) (*Node, error) {
	return NewNodeWithSnapshot(cfg, recovered, log, LogMetadata{})
}

// NewNodeWithSnapshot constructs a ready follower at a recovered application
// boundary. A zero boundary preserves NewNode's behavior. A nonzero boundary
// must identify an exact index/term in the complete recovered log.
//
// The caller must independently validate snapshot identity, membership,
// durability, committed origin and the restored state machine before activation.
// This constructor validates only logical construction inputs, performs no I/O
// and neither restores state nor authorizes log deletion. LogView must still
// provide the full log from index one; compacted views are not supported here.
//
// CommitIndex and LastApplied start at the recovered index. Entries above that
// index remain unapplied until commitment is established through the protocol.
// The node begins as a follower, with no pending persistence or application.
func NewNodeWithSnapshot(
	cfg Config,
	recovered HardState,
	log LogView,
	applied LogMetadata,
) (*Node, error) {
	return newNodeWithBoundary(cfg, recovered, log, applied, false)
}

// newNodeWithBoundary shares construction validation. Only the explicit
// checkpoint constructor permits a nonzero compacted log boundary.
func newNodeWithBoundary(
	cfg Config,
	recovered HardState,
	log LogView,
	applied LogMetadata,
	allowCompacted bool,
) (*Node, error) {
	metadata, boundary, err := inspectConstructionLog(log)
	if err != nil {
		return nil, err
	}
	if boundary.LastIndex != 0 && (!allowCompacted || applied != boundary) {
		return nil, fmt.Errorf("%w: compacted activation requires checkpoint recovery", ErrInvalidLog)
	}

	prepared, err := prepareConfig(cfg, recovered, metadata)
	if err != nil {
		return nil, err
	}

	if !validLogMetadata(applied) ||
		applied.LastIndex > metadata.LastIndex ||
		applied.LastTerm > recovered.Term {
		return nil, fmt.Errorf("%w: invalid recovered application boundary", ErrInvalidConfig)
	}
	if applied.LastIndex != 0 {
		position, err := lookupLogPosition(log, metadata, boundary, applied.LastIndex)
		if err != nil {
			return nil, fmt.Errorf("%w: recovered application boundary: %w", ErrInvalidLog, err)
		}
		if (position.kind != logPositionEntry && position.kind != logPositionBoundary) ||
			position.term != applied.LastTerm {
			return nil, fmt.Errorf("%w: recovered application boundary does not match log", ErrInvalidConfig)
		}
	}

	return &Node{
		initialized: true,
		config:      prepared,
		log:         log,
		boundary:    boundary,
		state: Snapshot{
			LocalID:              prepared.LocalID,
			Members:              prepared.Members,
			Role:                 RoleFollower,
			Lifecycle:            LifecycleReady,
			WorkingHardState:     recovered,
			DurableHardState:     recovered,
			Log:                  metadata,
			LogBoundary:          boundary,
			CommitIndex:          applied.LastIndex,
			LastApplied:          applied.LastIndex,
			ElectionTimeoutTicks: prepared.InitialElectionTimeoutTicks,
		},
	}, nil
}

// Inspect returns copied diagnostic state.
//
// Inspection is permitted while persistence is pending or the node is
// permanently failed. Nil and zero-value nodes return ErrInvalidNode.
//
// The returned Snapshot contains only values and a fixed-width array.
// Mutating it cannot modify the node or its borrowed log view.
func (n *Node) Inspect() (Snapshot, error) {
	if n == nil || !n.initialized {
		return Snapshot{}, ErrInvalidNode
	}
	return n.state, nil
}

// raftNoCopy enables go vet to detect accidental value copies.
// It does not provide runtime synchronization.
type raftNoCopy struct{}

func (*raftNoCopy) Lock()   {}
func (*raftNoCopy) Unlock() {}
