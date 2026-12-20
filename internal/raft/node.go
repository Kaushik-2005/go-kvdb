package raft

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
func NewNode(
	cfg Config,
	recovered HardState,
	log LogView,
) (*Node, error) {
	metadata, err := validateLogView(log)
	if err != nil {
		return nil, err
	}

	prepared, err := prepareConfig(cfg, recovered, metadata)
	if err != nil {
		return nil, err
	}

	return &Node{
		initialized: true,
		config:      prepared,
		log:         log,
		state: Snapshot{
			LocalID:              prepared.LocalID,
			Members:              prepared.Members,
			Role:                 RoleFollower,
			Lifecycle:            LifecycleReady,
			WorkingHardState:     recovered,
			DurableHardState:     recovered,
			Log:                  metadata,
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
