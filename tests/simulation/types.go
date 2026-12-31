package simulation

import (
	"errors"
	"fmt"
	"go-kvdb/internal/raft"
)

var (
	ErrInvalidConfig  = errors.New("simulation: invalid configuration")
	ErrInvalidAction  = errors.New("simulation: invalid action")
	ErrLimit          = errors.New("simulation: configured limit reached")
	ErrClosed         = errors.New("simulation: cluster closed")
	ErrNoProgress     = errors.New("simulation: healed cluster did not make progress")
	ErrHistory        = errors.New("simulation: illegal client history")
	ErrCheckerTimeout = errors.New("simulation: history checker timed out")
)

// Config bounds a run independently of the production resource policy.
// MaxIndex bounds the oracle's entire history, including compacted indexes.
type Config struct {
	Seed             uint64
	MaxActions       int
	MaxMessages      int
	MaxIndex         int
	MaxOperations    int
	MaxCommandBytes  int
	MaxDiskBytes     int
	MaxSnapshotBytes int
	ChunkBytes       int
	KVBytes          uint64
	ElectionMin      uint64
	ElectionMax      uint64
}

// DefaultConfig returns small bounds appropriate for repeatable fault schedules.
func DefaultConfig(seed uint64) Config {
	return Config{Seed: seed, MaxActions: 20000, MaxMessages: 128, MaxIndex: 256,
		MaxOperations: 32, MaxCommandBytes: 256, MaxDiskBytes: 1 << 20,
		MaxSnapshotBytes: 64 << 10, ChunkBytes: 128, KVBytes: 8 << 20,
		ElectionMin: 7, ElectionMax: 17}
}

func (c Config) validate() error {
	if c.MaxActions < 1 || c.MaxActions > 100000 || c.MaxMessages < 2 || c.MaxMessages > 1024 ||
		c.MaxIndex < 8 || c.MaxIndex > 4096 || c.MaxOperations < 1 || c.MaxOperations > 64 ||
		c.MaxCommandBytes < 48 || c.MaxCommandBytes > raft.MaxEntryCommandSize ||
		c.MaxDiskBytes < 4096 || c.MaxDiskBytes > 16<<20 || c.MaxSnapshotBytes < 128 || c.MaxSnapshotBytes > 4<<20 ||
		c.ChunkBytes < 1 || c.ChunkBytes > 64<<10 || c.KVBytes < 1<<20 || c.KVBytes > 256<<20 ||
		c.ElectionMin < 3 || c.ElectionMax < c.ElectionMin || c.ElectionMax > 1000 {
		return ErrInvalidConfig
	}
	return nil
}

// Kind is an explicit scheduler action, not an internal Raft event.
type Kind string

const (
	Tick           Kind = "tick"
	Deliver        Kind = "deliver"
	Drop           Kind = "drop"
	Duplicate      Kind = "duplicate"
	Delay          Kind = "delay"
	Link           Kind = "link"
	Heal           Kind = "heal"
	Persist        Kind = "persist"
	FailDisk       Kind = "fail-disk"
	Crash          Kind = "crash"
	Restart        Kind = "restart"
	Corrupt        Kind = "corrupt"
	Apply          Kind = "apply"
	Propose        Kind = "propose"
	Return         Kind = "return"
	Timeout        Kind = "timeout"
	Compact        Kind = "compact"
	Stage          Kind = "snapshot-stage"
	AssertProgress Kind = "assert-progress"
)

// Action owns Command. Node/Peer are fixed member IDs 1..3. KeepHard/KeepLog
// choose whether complete unsynchronized writes survive a crash. Torn injects
// an incomplete journal record at its write stage; it never produces success.
// DurableOnError models sync completing before an error is reported.
type Action struct {
	Kind            Kind
	Node            raft.NodeID
	Peer            raft.NodeID
	Message         uint64
	Operation       int
	Client          int
	Command         []byte
	Blocked         bool
	Ticks           uint64
	ElectionTimeout uint64
	KeepHard        bool
	KeepLog         bool
	Torn            bool
	DurableOnError  bool
	Artifact        string
}

// Record includes copied post-action diagnostics and the action's disposition.
// Offline and failed nodes remain distinguishable in Active/State.
type Record struct {
	Action  Action
	Clock   uint64
	Outcome string
	Active  [3]bool
	State   [3]raft.Snapshot
}

// Trace is versioned input. Replay uses explicit resolved actions, not a seed
// alone. A recorded command is owned independently of the invoking caller.
type Trace struct {
	Version uint32
	Config  Config
	Actions []Action
}

// Failure identifies a stable invariant class for replay and minimization.
type Failure struct {
	Invariant string
	Step      int
	Detail    string
}

func (f *Failure) Error() string {
	return fmt.Sprintf("simulation: %s at action %d: %s", f.Invariant, f.Step, f.Detail)
}

// Operation is one admitted client attempt. Unanswered/timed-out attempts stay
// open to the observation boundary in the independent history checker.
type Operation struct {
	Client         int
	Node           raft.NodeID
	Incarnation    uint64
	Term           raft.Term
	Index          raft.LogIndex
	Command        []byte
	Call           int64
	Return         int64
	Result         []byte
	Rejection      string
	Uncertain      bool
	ready          bool
	readyResult    []byte
	readyRejection string
}

// Report owns its trace, diagnostics and client history after the cluster closes.
type Report struct {
	Trace     Trace
	Records   []Record
	History   []Operation
	Digest    string
	Committed raft.LogIndex
	Dropped   uint64
	Crashes   uint64
	Restarts  uint64
	Snapshots uint64
}
