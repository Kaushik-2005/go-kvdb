package storage

import (
	"context"
	"errors"
	"strings"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/raftstate"
)

// ElectionOptions configures an election-only directory. DatabaseID and
// membership are supplied explicitly and must remain unchanged across restart.
// This format contains no replicated log or standalone WAL.
type ElectionOptions struct {
	DatabaseID          [16]byte
	NodeID              uint64
	Members             [3]uint64
	MaxDirectoryEntries uint64
	Budget              *resource.Budget
}

// ElectionHardState is the confirmed term/vote value returned by the facade.
type ElectionHardState struct {
	Term     uint64
	VotedFor uint64
}

// ElectionState owns directory ownership and hard-state storage. It is
// single-owner and must not be copied. Close releases the directory lock last.
type ElectionState struct {
	noCopy   storageNoCopy
	members  [3]uint64
	dir      *filesystem.Directory
	store    *raftstate.Store
	closeErr error
}

func validateElectionOptions(opts ElectionOptions) error {
	if opts.DatabaseID == ([16]byte{}) || opts.NodeID == 0 || opts.Budget == nil ||
		opts.MaxDirectoryEntries < 4 || opts.MaxDirectoryEntries > uint64(^uint(0)>>1) {
		return ErrInvalidOptions
	}
	local := false
	for i, id := range opts.Members {
		if id == 0 {
			return ErrInvalidOptions
		}
		for j := 0; j < i; j++ {
			if opts.Members[j] == id {
				return ErrInvalidOptions
			}
		}
		local = local || id == opts.NodeID
	}
	if !local {
		return ErrInvalidOptions
	}
	return nil
}

func (opts ElectionOptions) hardStateOptions() raftstate.Options {
	return raftstate.Options{DatabaseID: opts.DatabaseID, NodeID: opts.NodeID,
		MaxDirectoryEntries: opts.MaxDirectoryEntries, Budget: opts.Budget}
}

// inspectElectionDirectory rejects other database formats before any repair.
// Exact hard-state name parsing and all inode/content checks belong to raftstate.
func inspectElectionDirectory(ctx context.Context, dir *filesystem.Directory, limit uint64, initialize bool) error {
	names, err := dir.ReadEntries(limit)
	if err != nil {
		return err
	}
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		if name == "LOCK" {
			continue
		}
		if initialize {
			return ErrAlreadyInitialized
		}
		if !strings.HasPrefix(name, "hardstate-") && !strings.HasPrefix(name, ".hardstate-") {
			return ErrUnexpectedArtifact
		}
	}
	return nil
}

// InitializeElectionState initializes an existing empty or LOCK-only directory.
// It never opens or migrates standalone data. Failure preserves artifacts.
func InitializeElectionState(ctx context.Context, path string, opts ElectionOptions) (*ElectionState, error) {
	return openElectionState(ctx, path, opts, true)
}

// OpenElectionState validates the whole election namespace before completing
// hard-state recovery. It never initializes absent state or promotes temporaries.
func OpenElectionState(ctx context.Context, path string, opts ElectionOptions) (*ElectionState, error) {
	return openElectionState(ctx, path, opts, false)
}

func openElectionState(ctx context.Context, path string, opts ElectionOptions, initialize bool) (result *ElectionState, resultErr error) {
	if ctx == nil || path == "" {
		return nil, ErrInvalidOptions
	}
	if err := validateElectionOptions(opts); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dir, err := filesystem.AcquireDirectory(path)
	if err != nil {
		return nil, err
	}
	state := &ElectionState{dir: dir, members: opts.Members}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, state.Close())
			result = nil
		}
	}()
	if err := inspectElectionDirectory(ctx, dir, opts.MaxDirectoryEntries, initialize); err != nil {
		return nil, err
	}
	if initialize {
		state.store, err = raftstate.Initialize(ctx, dir, opts.hardStateOptions())
	} else {
		var recovery *raftstate.Recovery
		recovery, err = raftstate.BeginRecovery(ctx, dir, opts.hardStateOptions())
		if err != nil {
			return nil, err
		}
		defer func() { resultErr = errors.Join(resultErr, recovery.Close()) }()
		record, readErr := recovery.Record()
		if readErr != nil {
			return nil, readErr
		}
		eligible := record.VotedFor == 0
		for _, member := range opts.Members {
			eligible = eligible || record.VotedFor == member
		}
		if !eligible {
			return nil, ErrMetadataMismatch
		}
		// All components of this election-only database are now validated.
		state.store, err = recovery.Finish(ctx)
	}
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return state, nil
}

// Current returns confirmed state without exposing storage handles.
func (s *ElectionState) Current() (ElectionHardState, error) {
	if s == nil || s.store == nil {
		return ElectionHardState{}, ErrStorageClosed
	}
	r, err := s.store.Current()
	if err != nil {
		return ElectionHardState{}, err
	}
	return ElectionHardState{Term: r.Term, VotedFor: r.VotedFor}, nil
}

// Persist completes the immutable-generation durability procedure before
// returning confirmed state. Errors remain inspectable through wrapping.
func (s *ElectionState) Persist(term, votedFor uint64) (ElectionHardState, error) {
	if s == nil || s.store == nil {
		return ElectionHardState{}, ErrStorageClosed
	}
	eligible := votedFor == 0
	for _, member := range s.members {
		eligible = eligible || votedFor == member
	}
	if !eligible {
		return ElectionHardState{}, ErrInvalidOptions
	}
	r, err := s.store.Persist(term, votedFor)
	if err != nil {
		return ElectionHardState{}, err
	}
	return ElectionHardState{Term: r.Term, VotedFor: r.VotedFor}, nil
}

// Close closes hard-state resources before releasing directory ownership.
func (s *ElectionState) Close() error {
	if s == nil {
		return nil
	}
	if s.store != nil {
		s.closeErr = errors.Join(s.closeErr, s.store.Close())
		s.store = nil
	}
	if s.dir != nil {
		s.closeErr = errors.Join(s.closeErr, s.dir.Close())
		s.dir = nil
	}
	return s.closeErr
}
