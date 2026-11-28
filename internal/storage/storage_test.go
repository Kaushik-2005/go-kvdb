package storage

import (
	"errors"
	"testing"

	"go-kvdb/internal/storage/wal"
)

func TestStorageAppendFailureTranslation(t *testing.T) {
	cause := errors.New("append failure")
	tests := []struct {
		name      string
		source    error
		uncertain bool
		usable    bool
	}{
		{
			"healthy rejection",
			&wal.AppendError{
				Persistence: wal.AppendNotStarted,
				Health:      wal.LogUsable,
				Err:         cause,
			},
			false, true,
		},
		{
			"failed before write",
			&wal.AppendError{
				Persistence: wal.AppendNotStarted,
				Health:      wal.LogFailed,
				Err:         cause,
			},
			false, false,
		},
		{
			"uncertain write",
			&wal.AppendError{
				Persistence: wal.AppendMayHavePersisted,
				Health:      wal.LogFailed,
				Err:         cause,
			},
			true, false,
		},
		{"unclassified", cause, true, false},
		{
			"prohibited combination",
			&wal.AppendError{
				Persistence: wal.AppendMayHavePersisted,
				Health:      wal.LogUsable,
				Err:         cause,
			},
			true, false,
		},
		{
			"missing cause",
			&wal.AppendError{
				Persistence: wal.AppendNotStarted,
				Health:      wal.LogUsable,
			},
			true, false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			log := &facadeTestLog{
				append: func([]byte) (uint64, error) {
					return 0, test.source
				},
			}
			storage := &Storage{log: log, phase: storageUsable}
			defer storage.Close()

			index, err := storage.AppendAndSync([]byte{1})
			var failure *AppendError
			if index != 0 || !errors.As(err, &failure) ||
				failure.Err == nil ||
				failure.MayHavePersisted != test.uncertain ||
				failure.StorageUsable != test.usable ||
				!errors.Is(err, test.source) {
				t.Fatalf("index=%d error=%v", index, err)
			}
			if test.usable {
				log.append = func([]byte) (uint64, error) { return 1, nil }
				if index, err := storage.AppendAndSync(nil); err != nil || index != 1 {
					t.Fatalf("healthy retry index=%d error=%v", index, err)
				}
			} else {
				_, err := storage.AppendAndSync(nil)
				if !errors.Is(err, ErrStorageFailed) || log.calls != 1 {
					t.Fatalf("failed storage performed I/O: calls=%d error=%v", log.calls, err)
				}
			}
		})
	}
}

func TestStorageRejectsInvalidWriterIndexes(t *testing.T) {
	for _, index := range []uint64{0, 7} {
		log := &facadeTestLog{
			append: func([]byte) (uint64, error) {
				if index == 0 {
					return 0, nil
				}
				return index, errors.New("nonzero index on failure")
			},
		}
		storage := &Storage{log: log, phase: storageUsable}
		got, err := storage.AppendAndSync(nil)
		var failure *AppendError
		if got != 0 || !errors.As(err, &failure) ||
			!failure.MayHavePersisted || failure.StorageUsable ||
			!errors.Is(err, ErrStorageInvariant) {
			t.Fatalf("index=%d error=%v", got, err)
		}
		_ = storage.Close()
	}
}

func TestStorageNilZeroAndCleanup(t *testing.T) {
	for _, storage := range []*Storage{nil, new(Storage)} {
		if _, err := storage.Metadata(); !errors.Is(err, ErrStorageClosed) {
			t.Fatal(err)
		}
		if _, err := storage.AppendAndSync(nil); !errors.Is(err, ErrStorageClosed) {
			t.Fatal(err)
		}
		if err := storage.Close(); err != nil {
			t.Fatal(err)
		}
	}

	cause := errors.New("close failure")
	log := &facadeTestLog{closeErr: cause}
	storage := &Storage{log: log, phase: storageUsable}
	if err := storage.Close(); !errors.Is(err, cause) {
		t.Fatal(err)
	}
	if err := storage.Close(); err != nil || log.closes != 1 {
		t.Fatalf("closes=%d error=%v", log.closes, err)
	}
}

type facadeTestLog struct {
	append   func([]byte) (uint64, error)
	closeErr error
	calls    int
	closes   int
}

func (l *facadeTestLog) AppendAndSync(command []byte) (uint64, error) {
	l.calls++
	return l.append(command)
}

func (l *facadeTestLog) Close() error {
	l.closes++
	return l.closeErr
}
