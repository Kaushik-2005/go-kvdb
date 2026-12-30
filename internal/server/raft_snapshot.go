package server

import (
	"go-kvdb/internal/kv"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/snapshot"
)

// raftSnapshotRestoreSink owns private reconstruction until the coordinator
// completes combined recovery. It copies retained bytes through the KV builder,
// performs no I/O, and never exposes or activates partial state.
type raftSnapshotRestoreSink struct {
	budget  *resource.Budget
	restore *kv.SnapshotRestore
}

func (s *raftSnapshotRestoreSink) Begin(metadata snapshot.StateMetadata) error {
	if s == nil || s.restore != nil || s.budget == nil {
		return errDriverInvariant
	}
	var err error
	s.restore, err = kv.BeginSnapshotRestore(kv.SnapshotMetadata{
		Revision: metadata.Revision, EntryCount: metadata.EntryCount,
		SessionCount: metadata.SessionCount, KVBytes: metadata.KVBytes,
	}, s.budget)
	return err
}

func (s *raftSnapshotRestoreSink) AddEntry(entry snapshot.KVRecord) error {
	if s == nil || s.restore == nil {
		return errDriverInvariant
	}
	return s.restore.AddEntry(entry.Key, entry.Value)
}

func (s *raftSnapshotRestoreSink) AddSession(session snapshot.SessionRecord) error {
	if s == nil || s.restore == nil {
		return errDriverInvariant
	}
	return s.restore.AddSession(kv.SnapshotSession{
		SessionID: kv.SessionID(session.SessionID), RequestNumber: session.RequestNumber,
		Command: session.Command, Result: session.Result,
	})
}

// Close releases private builder ownership. After a successful Finish transfer,
// closing the builder cannot release the state now owned by the coordinator.
func (s *raftSnapshotRestoreSink) Close() {
	if s == nil {
		return
	}
	s.restore.Close()
	s.restore = nil
	s.budget = nil
}
