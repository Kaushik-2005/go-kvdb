package storage

import (
	"errors"
	"fmt"
	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

var (
	// ErrStorageFailed identifies permanently unusable operational storage.
	ErrStorageFailed = errors.New("storage: failed")

	// ErrStorageClosed identifies unavailable or close storage.
	ErrStorageClosed = errors.New("storage: closed")

	// ErrStorageInvariant identifies an unexpected internal inconsistency.
	ErrStorageInvariant = errors.New("storage: invariant violation")
)

// AppendError separates current-command uncertainty from storage health.
//
// A valid AppendError always contains a nonnil cause. These fields describe.
// this append attempt, not an earlier ambiguous operation.
type AppendError struct {
	MayHavePersisted bool
	StorageUsable    bool
	Err              error
}

// Errors describes the local append failure.
func (e *AppendError) Error() string {
	if e == nil {
		return "storage: nil append error"
	}
	return fmt.Sprintf(
		"storage: append may-have-persisted=%t usable=%t: %v",
		e.MayHavePersisted, e.StorageUsable, e.Err,
	)
}

// Unwrap preserves inspection of the underlying cause.
func (e *AppendError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// This consuming boundary keeps WAL details private to storage.
type storageLog interface {
	AppendAndSync([]byte) (uint64, error)
	Close() error
}

type storagePhase uint8

const (
	storageUsable storagePhase = iota + 1
	storageFailed
	storageClosed
)

// Storage owns the operational writer and database-directory ownership.
//
// Storage is single-owner and must not be copied. It borrows the shared
// resource budget through its writer and does not own that budget.
type Storage struct {
	noCopy storageNoCopy

	directory *filesystem.Directory
	log       storageLog
	metadata  Metadata
	phase     storagePhase
}

// Metadata returns validated metadata by value.
func (s *Storage) Metadata() (Metadata, error) {
	if s == nil || s.phase == 0 || s.phase == storageClosed {
		return Metadata{}, ErrStorageClosed
	}
	if s.phase != storageUsable {
		return Metadata{}, ErrStorageFailed
	}
	return s.metadata, nil
}

// AppendAndSync persists opaque command bytes synchronously.
//
// This method does not evaluate command semantics or retain caller buffers.
// Every unsuccessful call returns index zero and a storage-owned AppendError.
func (s *Storage) AppendAndSync(command []byte) (uint64, error) {
	if s == nil || s.phase == 0 || s.phase == storageClosed {
		return 0, &AppendError{Err: ErrStorageClosed}
	}
	if s.phase != storageUsable {
		return 0, &AppendError{Err: ErrStorageFailed}
	}
	if s.log == nil {
		s.phase = storageFailed
		return 0, &AppendError{Err: ErrStorageInvariant}
	}

	index, err := s.log.AppendAndSync(command)
	if err == nil && index != 0 {
		return index, nil
	}

	var failure *AppendError
	if err != nil && index == 0 {
		failure = translateAppendError(err)
	} else {
		// A zero success index or a nonzero failure index violates the
		// writer contract. The facade cannot establish command absence.
		failure = &AppendError{
			MayHavePersisted: true,
			Err:              errors.Join(ErrStorageInvariant, err),
		}
	}
	if !failure.StorageUsable {
		s.phase = storageFailed
	}
	return 0, failure
}

func translateAppendError(err error) *AppendError {
	var source *wal.AppendError
	if errors.As(err, &source) && source != nil && source.Err != nil {
		switch {
		case source.Persistence == wal.AppendNotStarted && source.Health == wal.LogUsable:
			cause := err
			if errors.Is(err, wal.ErrInvalidEncoding) {
				// The writer remains usable, but invalid prepared-command
				// envelopes indicate an orchestration invariant violation.
				cause = errors.Join(ErrStorageInvariant, err)
			}
			return &AppendError{
				StorageUsable: true,
				Err:           cause,
			}
		case source.Persistence == wal.AppendNotStarted && source.Health == wal.LogFailed:
			return &AppendError{Err: err}
		case source.Persistence == wal.AppendMayHavePersisted && source.Health == wal.LogFailed:
			return &AppendError{
				MayHavePersisted: true,
				Err:              err,
			}
		}
	}

	// Unclassifiable failure cannot establish that writing never began.
	return &AppendError{
		MayHavePersisted: true,
		Err:              errors.Join(ErrStorageInvariant, err),
	}
}

// Close closes writer-owned resources before releasing directory ownership.
//
// Cleanup continues after writer close errors. Repeated completed closure,
// nil receivers, and zero values are harmless. Close does not append, rotate,
// repair, or perform implicit synchronization.
func (s *Storage) Close() error {
	if s == nil || s.phase == 0 || s.phase == storageClosed {
		return nil
	}

	s.phase = storageFailed
	var result error
	if s.log != nil {
		log := s.log
		s.log = nil
		result = errors.Join(result, log.Close())
	}
	if s.directory != nil {
		err := s.directory.Close()
		result = errors.Join(result, err)
		if errors.Is(err, filesystem.ErrOpenFiles) {
			// Directory.Close refused ownership release. Retain its handle.
			return result
		}
	}

	s.directory = nil
	s.metadata = Metadata{}
	s.phase = storageClosed
	return result
}
