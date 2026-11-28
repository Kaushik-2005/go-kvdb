//go:build linux

package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

func TestInitializeStandaloneLifecycle(t *testing.T) {
	for _, existingLock := range []bool{false, true} {
		name := "empty directory"
		if existingLock {
			name = "unlocked persistent LOCK"
		}
		t.Run(name, func(t *testing.T) {
			path := t.TempDir()
			opts := initializationOptionsForTest(t)
			if existingLock {
				writeDiscoveryFile(t, path, "LOCK", []byte("persistent lock"))
			}

			storage, err := InitializeStandalone(context.Background(), path, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer storage.Close()

			metadata, err := storage.Metadata()
			if err != nil || metadata.Identity.DatabaseID == ([16]byte{}) ||
				metadata.Identity.Mode != ModeStandalone ||
				metadata.Semantics.ProfileID != supportedProfile ||
				metadata.Identity.DatabaseID != metadata.Semantics.DatabaseID {
				t.Fatalf("metadata=%v error=%v", metadata, err)
			}
			before := snapshotDiscoveryDirectory(t, path)
			if len(before) != 4 ||
				before["IDENTITY"].size != IdentitySize ||
				before["SEMANTICS"].size != SemanticsSize ||
				before[initialSegmentName].size != wal.SegmentPrefixSize {
				t.Fatalf("unexpected initialized directory: %v", before)
			}
			if existingLock && before["LOCK"].data != "persistent lock" {
				t.Fatal("LOCK was overwritten")
			}
			if opts.Budget.UsedBytes() != wal.MinSegmentTarget ||
				opts.Budget.Outstanding() != 2 {
				t.Fatal("initialization workspace was not released")
			}

			command := make([]byte, wal.MinCommandPayloadSize)
			command[0] = 1
			if index, err := storage.AppendAndSync(command); err != nil || index != 1 {
				t.Fatalf("index=%d error=%v", index, err)
			}
			if err := storage.Close(); err != nil {
				t.Fatal(err)
			}
			assertRecoveryOwnershipReleased(t, path, opts)

			after := snapshotDiscoveryDirectory(t, path)
			if before["IDENTITY"] != after["IDENTITY"] ||
				before["SEMANTICS"] != after["SEMANTICS"] {
				t.Fatal("append changed immutable metadata")
			}

			duplicate, err := InitializeStandalone(context.Background(), path, opts)
			if duplicate != nil || !errors.Is(err, ErrAlreadyInitialized) {
				t.Fatalf("storage=%v error=%v", duplicate, err)
			}
			if !reflect.DeepEqual(after, snapshotDiscoveryDirectory(t, path)) {
				t.Fatal("repeated initialization changed artifacts")
			}

			recovery, err := BeginStandaloneRecovery(context.Background(), path, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer recovery.Close()
			callbacks := 0
			if err := recovery.Scan(context.Background(), func(src []byte) error {
				callbacks++
				if src[0] != 1 {
					t.Fatal("unexpected recovered command")
				}
				return nil
			}); err != nil || callbacks != 1 {
				t.Fatalf("callbacks=%d error=%v", callbacks, err)
			}
			reopened, err := recovery.Finish(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if index, err := reopened.AppendAndSync(command); err != nil || index != 2 {
				t.Fatalf("index=%d error=%v", index, err)
			}
			if err := reopened.Close(); err != nil {
				t.Fatal(err)
			}
			assertRecoveryOwnershipReleased(t, path, opts)
		})
	}
}

func TestInitializationCapacityPrecedesPublication(t *testing.T) {
	tests := []struct {
		name   string
		change func(*testing.T, *Options)
		want   error
	}{
		{
			"directory peak",
			func(_ *testing.T, opts *Options) { opts.MaxDirectoryEntries = 4 },
			wal.ErrDirectoryEntryLimitExceeded,
		},
		{
			"WAL metadata",
			func(_ *testing.T, opts *Options) {
				opts.MaxWALBytes = wal.SegmentPrefixSize - 1
			},
			wal.ErrWALSizeLimitExceeded,
		},
		{
			"workspace bytes",
			func(t *testing.T, opts *Options) {
				opts.Budget = storageBudgetForTest(
					t, wal.MinSegmentTarget+initializationScratchSize-1, 3,
				)
			},
			resource.ErrExhausted,
		},
		{
			"workspace reservation",
			func(t *testing.T, opts *Options) {
				opts.Budget = storageBudgetForTest(
					t, wal.MinSegmentTarget+initializationScratchSize, 2,
				)
			},
			resource.ErrExhausted,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			path := t.TempDir()
			opts := initializationOptionsForTest(t)
			test.change(t, &opts)
			storage, err := InitializeStandalone(context.Background(), path, opts)
			if storage != nil || !errors.Is(err, test.want) {
				t.Fatalf("storage=%v error=%v", storage, err)
			}
			snapshot := snapshotDiscoveryDirectory(t, path)
			if len(snapshot) != 1 {
				t.Fatalf("publication began before preflight: %v", snapshot)
			}
			if _, exists := snapshot["LOCK"]; !exists {
				t.Fatal("expected persistent ownership file")
			}
			assertRecoveryOwnershipReleased(t, path, opts)
		})
	}
}

func TestInitializationRegeneratesZeroID(t *testing.T) {
	path := t.TempDir()
	opts := initializationOptionsForTest(t)
	access := initializationAccessForTest()
	calls := 0
	access.random = func(dst []byte) (int, error) {
		calls++
		clear(dst)
		if calls != 1 {
			dst[len(dst)-1] = byte(calls)
		}
		return len(dst), nil
	}

	storage, err := initializeStandaloneWith(
		context.Background(), path, opts, access,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	metadata, err := storage.Metadata()
	if err != nil {
		t.Fatal(err)
	}
	var expected [16]byte
	expected[15] = 2
	if metadata.Identity.DatabaseID != expected || calls != 5 {
		t.Fatalf("ID=%x random calls=%d", metadata.Identity.DatabaseID, calls)
	}
}

func TestConcurrentInitializationHasOneOwner(t *testing.T) {
	path := t.TempDir()
	options := [2]Options{
		initializationOptionsForTest(t),
		initializationOptionsForTest(t),
	}
	type result struct {
		storage *Storage
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for _, opts := range options {
		go func(opts Options) {
			<-start
			storage, err := InitializeStandalone(context.Background(), path, opts)
			results <- result{storage: storage, err: err}
		}(opts)
	}
	close(start)

	var winner *Storage
	successes := 0
	for range 2 {
		result := <-results
		if result.storage != nil {
			successes++
			winner = result.storage
			t.Cleanup(func() { _ = result.storage.Close() })
			if result.err != nil {
				t.Fatal(result.err)
			}
		} else if !errors.Is(result.err, filesystem.ErrLockContended) {
			t.Fatalf("unexpected losing result: %v", result.err)
		}
	}
	if successes != 1 {
		t.Fatalf("successful initializations=%d want=1", successes)
	}
	if err := winner.Close(); err != nil {
		t.Fatal(err)
	}
	for _, opts := range options {
		assertRecoveryOwnershipReleased(t, path, opts)
	}
}

func TestInitializationInvalidArgumentsDoNotAcquireOwnership(t *testing.T) {
	path := t.TempDir()
	opts := initializationOptionsForTest(t)
	if storage, err := InitializeStandalone(nil, path, opts); storage != nil ||
		!errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("storage=%v error=%v", storage, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if storage, err := InitializeStandalone(ctx, path, opts); storage != nil ||
		!errors.Is(err, context.Canceled) {
		t.Fatalf("storage=%v error=%v", storage, err)
	}
	entries, err := os.ReadDir(path)
	if err != nil || len(entries) != 0 {
		t.Fatalf("entries=%v error=%v", entries, err)
	}

	missing := filepath.Join(path, "missing")
	if storage, err := InitializeStandalone(
		context.Background(), missing, opts,
	); storage != nil || err == nil {
		t.Fatalf("storage=%v error=%v", storage, err)
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("initializer created the database directory")
	}
}

func initializationOptionsForTest(t *testing.T) Options {
	t.Helper()
	return DefaultOptions(storageBudgetForTest(
		t, wal.MinSegmentTarget+initializationScratchSize, 3,
	))
}

func initializationAccessForTest() initializationAccess {
	access := nativeInitializationAccess()
	access.random = func(dst []byte) (int, error) {
		clear(dst)
		dst[len(dst)-1] = 1
		return len(dst), nil
	}
	return access
}
