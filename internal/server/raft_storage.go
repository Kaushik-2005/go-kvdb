package server

import (
	"errors"

	"go-kvdb/internal/raft"
	"go-kvdb/internal/storage/raftstate"
	"go-kvdb/internal/storage/wal"
)

// raftDurableStorage is satisfied by storage.ReplicatedStorage.
// The adapter borrows it and never closes it.
type raftDurableStorage interface {
	Current() (raftstate.Record, error)

	PersistHardState(
		term uint64,
		votedFor uint64,
	) (raftstate.Record, error)

	ReplaceAndSync(
		replacement wal.RaftReplacement,
	) (wal.RaftAppendResult, error)
}

// raftBatchStore extends election-only persistence with an optional log
// mutation. committed is trusted bookkeeping captured by the core owner.
type raftBatchStore interface {
	raftHardStateStore

	PersistBatch(
		state raft.HardState,
		mutation *raft.LogMutation,
		committed raft.LogIndex,
	) (raft.HardState, raft.LogMetadata, error)
}

// raftStorageAdapter is single-owner and must not be copied.
//
// The coordinator must supply the same recovered buffer used by the core.
// Construction checks boundaries, not correspondence with disk history.
//
// Metadata, TermAt and EntryAt expose borrowed confirmed-log views. They must
// not run concurrently with persistence or buffer cleanup.
type raftStorageAdapter struct {
	noCopy serverNoCopy

	store raftDurableStorage
	log   *raftLogBuffer

	confirmed raftstate.Record
	metadata  raft.LogMetadata
	boundary  raft.LogMetadata
	failed    bool
}

var (
	_ raftBatchStore          = (*raftStorageAdapter)(nil)
	_ raft.ReplicationLogView = (*raftStorageAdapter)(nil)
	_ raft.SnapshotLogView    = (*raftStorageAdapter)(nil)
)

func newRaftStorageAdapter(
	store raftDurableStorage,
	log *raftLogBuffer,
) (*raftStorageAdapter, error) {
	if nilRaftDriverDependency(store) || log == nil || !log.live() ||
		len(log.slots) == 0 || log.count < 0 || log.count > len(log.slots) {
		return nil, errInvalidDriverOptions
	}
	if log.pending != nil {
		return nil, errors.Join(errInvalidDriverOptions, errRaftLogBusy)
	}

	record, err := store.Current()
	if err != nil {
		return nil, err
	}
	metadata := log.Metadata()
	if record.DatabaseID == ([16]byte{}) || record.NodeID == 0 ||
		record.Generation == 0 ||
		(record.Term == 0 && record.VotedFor != 0) ||
		metadata.LastIndex < log.boundary.LastIndex ||
		uint64(metadata.LastIndex-log.boundary.LastIndex) != uint64(log.count) ||
		(metadata.LastIndex == 0) != (metadata.LastTerm == 0) ||
		uint64(metadata.LastTerm) > record.Term {
		return nil, errors.Join(errInvalidDriverOptions, errDriverInvariant)
	}

	return &raftStorageAdapter{
		store:     store,
		log:       log,
		confirmed: record,
		metadata:  metadata,
		boundary:  log.boundary,
	}, nil
}

func (a *raftStorageAdapter) checkReady() error {
	if a == nil || a.failed {
		return errDriverUnavailable
	}
	if a.log == nil || !a.log.live() {
		return errRaftLogClosed
	}
	if a.log.count < 0 || a.log.count > len(a.log.slots) ||
		a.log.Metadata() != a.metadata || a.log.boundary != a.boundary {
		return errDriverInvariant
	}
	if a.log.pending != nil {
		return errRaftLogBusy
	}
	return nil
}

func (a *raftStorageAdapter) Current() (raft.HardState, error) {
	if err := a.checkReady(); err != nil {
		if a != nil {
			a.failed = true
		}
		return raft.HardState{}, err
	}
	record, err := a.store.Current()
	if err != nil {
		a.failed = true
		return raft.HardState{}, err
	}
	if record != a.confirmed {
		a.failed = true
		return raft.HardState{}, errDriverInvariant
	}
	return raft.HardState{
		Term:     raft.Term(record.Term),
		VotedFor: raft.NodeID(record.VotedFor),
	}, nil
}

// Persist preserves the existing hard-state-only consuming interface.
func (a *raftStorageAdapter) Persist(
	state raft.HardState,
) (raft.HardState, error) {
	confirmed, _, err := a.PersistBatch(state, nil, 0)
	return confirmed, err
}

// PersistBatch completes all requested durability before installing log state.
//
// It retains no caller-owned mutation descriptor or command bytes. Every
// unsuccessful call permanently disables this adapter, even when the underlying
// storage reports that it remains usable.
//
// Installation and the driver's matching core completion must be consecutive:
// no ordinary event or concurrent log access may run between them.
func (a *raftStorageAdapter) PersistBatch(
	state raft.HardState,
	mutation *raft.LogMutation,
	committed raft.LogIndex,
) (raft.HardState, raft.LogMetadata, error) {
	current, err := a.Current()
	if err != nil {
		return a.fail(err)
	}
	if committed > a.metadata.LastIndex {
		return a.fail(errors.Join(errDriverInvariant, raft.ErrInvariantViolation))
	}
	if state.Term < current.Term ||
		(state.Term == 0 && state.VotedFor != 0) ||
		(state.Term == current.Term && current.VotedFor != 0 &&
			state.VotedFor != current.VotedFor) {
		return a.fail(raftstate.ErrInvalidTransition)
	}

	expectedRecord := a.confirmed
	if state != current {
		if expectedRecord.Generation == ^uint64(0) {
			return a.fail(raftstate.ErrGenerationExhausted)
		}
		expectedRecord.Generation++
		expectedRecord.Term = uint64(state.Term)
		expectedRecord.VotedFor = uint64(state.VotedFor)
	}

	expectedLog := a.metadata
	var prepared *raftLogReplacement
	var replacement wal.RaftReplacement

	if mutation != nil {
		if mutation.From == 0 || len(mutation.Entries) != 1 {
			return a.fail(errors.Join(errDriverInvariant, raft.ErrInvalidEvent))
		}
		if mutation.From <= committed {
			return a.fail(errors.Join(errDriverInvariant, raft.ErrInvariantViolation))
		}

		incoming := mutation.Entries[0]
		if existing, found := a.log.EntryAt(mutation.From); found &&
			existing.Term == incoming.Term {
			// Correct core processing does not persist duplicates, including
			// identical same-index/same-term entries.
			return a.fail(errors.Join(errDriverInvariant, raft.ErrInvariantViolation))
		}

		prepared, err = a.log.prepare(state.Term, committed, *mutation)
		if err != nil {
			return a.fail(err)
		}
		if prepared == nil {
			return a.fail(errDriverInvariant)
		}
		defer prepared.abort()

		owned := prepared.slot.entry
		prefixTerm, found := a.log.TermAt(owned.Index - 1)
		if !found {
			return a.fail(errDriverInvariant)
		}

		replacement = wal.RaftReplacement{
			ReplacementIndex:   uint64(owned.Index),
			RetainedPrefixTerm: uint64(prefixTerm),
			EntryTerm:          uint64(owned.Term),
			Command:            owned.Command,
		}
		switch owned.Kind {
		case raft.EntryCommand:
			replacement.Kind = wal.RaftEntryCommand
		case raft.EntryNoop:
			replacement.Kind = wal.RaftEntryNoop
		default:
			return a.fail(errDriverInvariant)
		}
		expectedLog = raft.LogMetadata{
			LastIndex: owned.Index,
			LastTerm:  owned.Term,
		}
	}

	record, err := a.store.PersistHardState(
		uint64(state.Term), uint64(state.VotedFor),
	)
	if err != nil {
		return a.fail(err)
	}
	if record != expectedRecord || a.log.Metadata() != a.metadata ||
		a.log.pending != prepared {
		return a.fail(errDriverInvariant)
	}

	if prepared != nil {
		result, err := a.store.ReplaceAndSync(replacement)
		if err != nil {
			return a.fail(err)
		}
		if result.JournalSequence == 0 ||
			result.LastLogIndex != uint64(expectedLog.LastIndex) ||
			result.LastLogTerm != uint64(expectedLog.LastTerm) {
			return a.fail(errDriverInvariant)
		}
		if err := a.log.install(prepared); err != nil {
			return a.fail(err)
		}
	}

	if a.log.Metadata() != expectedLog {
		return a.fail(errDriverInvariant)
	}
	a.confirmed = record
	a.metadata = expectedLog
	return state, expectedLog, nil
}

func (a *raftStorageAdapter) fail(
	cause error,
) (raft.HardState, raft.LogMetadata, error) {
	if a != nil {
		a.failed = true
	}
	if cause == nil {
		cause = errDriverInvariant
	}
	return raft.HardState{}, raft.LogMetadata{}, cause
}

func (a *raftStorageAdapter) Metadata() raft.LogMetadata {
	if a == nil || a.log == nil {
		return raft.LogMetadata{}
	}
	return a.log.Metadata()
}

func (a *raftStorageAdapter) TermAt(index raft.LogIndex) (raft.Term, bool) {
	if a == nil || a.log == nil {
		return 0, false
	}
	return a.log.TermAt(index)
}

func (a *raftStorageAdapter) EntryAt(index raft.LogIndex) (raft.Entry, bool) {
	if a == nil || a.log == nil {
		return raft.Entry{}, false
	}
	return a.log.EntryAt(index)
}

func (a *raftStorageAdapter) SnapshotBoundary() raft.LogMetadata {
	if a == nil {
		return raft.LogMetadata{}
	}
	return a.boundary
}

func (a *raftStorageAdapter) adoptSnapshotLog(expected, boundary raft.LogMetadata) error {
	if a == nil || a.failed || a.log == nil || !a.log.live() || a.log.pending != nil || a.log.Metadata() != expected || a.log.boundary != boundary {
		return errDriverInvariant
	}
	record, err := a.store.Current()
	if err != nil {
		return err
	}
	if record != a.confirmed {
		return errDriverInvariant
	}
	a.metadata = expected
	a.boundary = boundary
	return nil
}
