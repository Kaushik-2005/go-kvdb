package storage

import (
	"errors"
	"testing"

	"go-kvdb/internal/storage/wal"
)

func TestStorageMarksInvalidEnvelopeWithoutFailingWriter(t *testing.T) {
	source := &wal.AppendError{
		Persistence: wal.AppendNotStarted,
		Health:      wal.LogUsable,
		Err:         wal.ErrInvalidEncoding,
	}
	log := &facadeTestLog{
		append: func([]byte) (uint64, error) {
			return 0, source
		},
	}
	storage := &Storage{log: log, phase: storageUsable}
	defer storage.Close()

	index, err := storage.AppendAndSync(nil)
	var failure *AppendError
	if index != 0 || !errors.As(err, &failure) ||
		failure.MayHavePersisted || !failure.StorageUsable ||
		!errors.Is(err, ErrStorageInvariant) ||
		!errors.Is(err, wal.ErrInvalidEncoding) {
		t.Fatalf("index=%d error=%v", index, err)
	}
	if storage.phase != storageUsable {
		t.Fatal("invalid envelope permanently failed the storage component")
	}
}
