package server

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage"
)

// standalonePersistence is the operational storage boundary consumed by server.
type standalonePersistence interface {
	AppendAndSync([]byte) (uint64, error)
	Close() error
}

type standalonePhase uint8

const (
	standaloneReady standalonePhase = iota + 1
	standaloneFailed
	standaloneStopping
	standaloneClosed
)

// Standalone coordinates deterministic state and durable standalone storage.
//
// Standalone must not be copied. Published lifecycle state is protected by
// lifecycleMu. State, storage, responses, and accounting use executionMu.
type Standalone struct {
	noCopy serverNoCopy

	executionMu sync.Mutex
	lifecycleMu sync.Mutex

	options StandaloneOptions
	budget  *resource.Budget

	state       *kv.State
	persistence standalonePersistence
	responses   []*Response

	phase        standalonePhase
	shutdownDone chan struct{}
	shutdownErr  error
}

func newStandalonePreparation(
	ctx context.Context,
	opts StandaloneOptions,
) (*Standalone, error) {
	if ctx == nil {
		return nil, ErrInvalidStandaloneOptions
	}
	if err := validateStandaloneOptions(opts); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	budget, err := resource.NewBudget(opts.MaxOwnedBytes, opts.MaxReservations)
	if err != nil {
		return nil, err
	}

	// Registry entries are bounded bookkeeping, not payload buffers.
	// Response objects and payloads will be prepared before WAL submission.
	return &Standalone{
		options:      opts,
		budget:       budget,
		responses:    make([]*Response, int(opts.MaxOutstandingResponses)),
		shutdownDone: make(chan struct{}),
	}, nil
}

// InitializeStandalone explicitly initializes an empty standalone database.
//
// Predictable server resources and empty KV state are constructed before
// durable publication. Failure returns no server and preserves storage
// artifacts according to the storage initialization contract.
func InitializeStandalone(
	ctx context.Context,
	path string,
	opts StandaloneOptions,
) (*Standalone, error) {
	return initializeStandaloneWith(
		ctx, path, opts, storage.InitializeStandalone,
	)
}

// The function parameter permits constructor-boundary failure injection.
func initializeStandaloneWith(
	ctx context.Context,
	path string,
	opts StandaloneOptions,
	initialize func(context.Context, string, storage.Options) (*storage.Storage, error),
) (_ *Standalone, resultErr error) {
	if initialize == nil {
		return nil, ErrInvalidStandaloneOptions
	}
	server, err := newStandalonePreparation(ctx, opts)
	if err != nil {
		return nil, err
	}
	activated := false
	defer func() {
		if !activated {
			resultErr = errors.Join(resultErr, server.closeOwnedLocked())
		}
	}()

	server.state, err = newStandaloneReplayState(
		standaloneSemanticsProfile, server.budget,
	)
	if err != nil {
		return nil, err
	}

	opened, err := initialize(ctx, path, opts.storageOptions(server.budget))
	if opened != nil {
		server.persistence = opened
	}
	if err != nil {
		return nil, err
	}
	if opened == nil {
		return nil, ErrStandaloneInvariant
	}
	metadata, err := opened.Metadata()
	if err != nil {
		return nil, err
	}
	if err := validateStandaloneMetadata(metadata); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	server.phase = standaloneReady
	activated = true
	return server, nil
}

func validateStandaloneMetadata(metadata storage.Metadata) error {
	if metadata.Identity.Mode != storage.ModeStandalone {
		return storage.ErrUnsupportedMode
	}
	if metadata.Identity.DatabaseID == ([16]byte{}) ||
		metadata.Identity.DatabaseID != metadata.Semantics.DatabaseID {
		return storage.ErrMetadataMismatch
	}
	if metadata.Semantics.ProfileID != standaloneSemanticsProfile {
		return storage.ErrUnsupportedProfile
	}
	return nil
}

// Close stops admission and closes owned resources exactly once.
//
// It waits for exclusive execution ownership without holding lifecycleMu.
// Concurrent callers wait for the same shutdown and receive its cached result.
// Outstanding responses are invalidated before state and storage are closed.
// Nil receivers and zero values are harmless.
func (s *Standalone) Close() error {
	if s == nil {
		return nil
	}
	s.lifecycleMu.Lock()
	if s.phase == 0 {
		s.lifecycleMu.Unlock()
		return nil
	}
	if s.phase == standaloneClosed {
		err := s.shutdownErr
		s.lifecycleMu.Unlock()
		return err
	}
	if s.shutdownDone == nil {
		s.lifecycleMu.Unlock()
		return ErrStandaloneInvariant
	}
	if s.phase == standaloneStopping {
		done := s.shutdownDone
		s.lifecycleMu.Unlock()
		<-done
		s.lifecycleMu.Lock()
		err := s.shutdownErr
		s.lifecycleMu.Unlock()
		return err
	}
	if s.phase != standaloneReady && s.phase != standaloneFailed {
		s.lifecycleMu.Unlock()
		return ErrStandaloneInvariant
	}
	s.phase = standaloneStopping
	s.lifecycleMu.Unlock()

	s.executionMu.Lock()
	err := s.closeOwnedLocked()
	s.executionMu.Unlock()

	s.lifecycleMu.Lock()
	s.shutdownErr = err
	s.phase = standaloneClosed
	close(s.shutdownDone)
	s.lifecycleMu.Unlock()
	return err
}

// Caller owns executionMu, or owns an unpublished construction exclusively.
func (s *Standalone) closeOwnedLocked() error {
	for _, response := range s.responses {
		s.releaseResponseLocked(response)
	}
	s.responses = nil

	state := s.state
	s.state = nil
	state.Close()

	var result error
	if s.persistence != nil {
		persistence := s.persistence
		s.persistence = nil
		result = errors.Join(result, persistence.Close())
	}
	if s.budget != nil &&
		(s.budget.UsedBytes() != 0 || s.budget.Outstanding() != 0) {
		result = errors.Join(result, fmt.Errorf(
			"%w: owned buffers remain after cleanup",
			ErrStandaloneInvariant,
		))
	}
	return result
}

type serverNoCopy struct{}

func (*serverNoCopy) Lock()   {}
func (*serverNoCopy) Unlock() {}
