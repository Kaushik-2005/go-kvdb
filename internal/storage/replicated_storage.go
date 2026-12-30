package storage

import (
	"errors"
	"go-kvdb/internal/storage/checkpoint"
	"go-kvdb/internal/storage/snapshot"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/raftstate"
	"go-kvdb/internal/storage/wal"
)

// ReplicatedStorage owns directory ownership and operational hard-state and
// journal components. It is single-owner, non-reentrant and non-copyable.
//
// The caller serializes all methods. This component does not establish
// commitment, apply KV commands, or enforce committed-prefix protection.
type ReplicatedStorage struct {
	noCopy storageNoCopy

	directory *filesystem.Directory
	hard      *raftstate.Store
	journal   *wal.RaftLog

	failed   bool
	closed   bool
	closeErr error

	options            ReplicatedOptions
	checkpointRecord   *checkpoint.Record
	checkpointSnapshot snapshot.FileInfo
	snapshotReaders    uint64
	incoming           *incomingSnapshot
	// Narrow owner-only fault boundary; nil in production composition.
	checkpointObserver func(string) error
}

func (s *ReplicatedStorage) checkReady() error {
	if s == nil || s.closed || s.directory == nil ||
		s.hard == nil || s.journal == nil {
		return ErrStorageClosed
	}
	if s.failed {
		return ErrStorageFailed
	}
	return nil
}

// Current returns the confirmed hard-state record by value.
func (s *ReplicatedStorage) Current() (raftstate.Record, error) {
	if err := s.checkReady(); err != nil {
		return raftstate.Record{}, err
	}
	record, err := s.hard.Current()
	if err != nil {
		s.failed = true
		return raftstate.Record{}, err
	}
	return record, nil
}

// PersistHardState synchronously persists term and vote.
//
// Component-classified predictable rejection leaves storage usable. Every
// other error permanently disables this storage instance. The Raft driver
// must still fail its node on any persistence-completion failure.
func (s *ReplicatedStorage) PersistHardState(
	term uint64,
	votedFor uint64,
) (raftstate.Record, error) {
	if err := s.checkReady(); err != nil {
		return raftstate.Record{}, &raftstate.PersistError{Err: err}
	}

	record, err := s.hard.Persist(term, votedFor)
	if err != nil {
		var failure *raftstate.PersistError
		if !errors.As(err, &failure) || failure == nil ||
			!failure.StoreUsable || failure.MayHavePersisted {
			s.failed = true
		}
		return raftstate.Record{}, err
	}
	if record.Term != term || record.VotedFor != votedFor {
		s.failed = true
		return raftstate.Record{}, &raftstate.PersistError{
			MayHavePersisted: true,
			Err:              ErrStorageInvariant,
		}
	}
	return record, nil
}

// ReplaceAndSync persists one journal mutation using the confirmed hard-state
// term. The caller must authorize the replacement through Raft first.
func (s *ReplicatedStorage) ReplaceAndSync(
	replacement wal.RaftReplacement,
) (wal.RaftAppendResult, error) {
	notStarted := func(err error) (wal.RaftAppendResult, error) {
		return wal.RaftAppendResult{}, &wal.AppendError{
			Persistence: wal.AppendNotStarted,
			Health:      wal.LogFailed,
			Err:         err,
		}
	}
	if err := s.checkReady(); err != nil {
		return notStarted(err)
	}

	record, err := s.hard.Current()
	if err != nil {
		s.failed = true
		return notStarted(err)
	}

	result, err := s.journal.ReplaceAndSync(record.Term, replacement)
	if err != nil {
		var failure *wal.AppendError
		if !errors.As(err, &failure) || failure == nil ||
			failure.Health != wal.LogUsable ||
			failure.Persistence != wal.AppendNotStarted {
			s.failed = true
		}
		return wal.RaftAppendResult{}, err
	}
	return result, nil
}

// Close releases component resources before releasing directory ownership.
// It performs no additional persistence, recovery or artifact removal.
// Completed repeated calls return the preserved cleanup result.
func (s *ReplicatedStorage) Close() error {
	if s == nil {
		return nil
	}
	if s.closed {
		return s.closeErr
	}
	s.failed = true
	if s.incoming != nil && s.incoming.file != nil {
		file := s.incoming.file
		s.incoming.file = nil
		s.closeErr = errors.Join(s.closeErr, file.Close())
	}
	s.incoming = nil

	if s.journal != nil {
		s.closeErr = errors.Join(s.closeErr, s.journal.Close())
		s.journal = nil
	}
	if s.hard != nil {
		s.closeErr = errors.Join(s.closeErr, s.hard.Close())
		s.hard = nil
	}
	if s.directory != nil {
		err := s.directory.Close()
		s.closeErr = errors.Join(s.closeErr, err)
		if errors.Is(err, filesystem.ErrOpenFiles) {
			return s.closeErr
		}
		s.directory = nil
	}

	s.closed = true
	return s.closeErr
}
