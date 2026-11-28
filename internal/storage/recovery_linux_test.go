//go:build linux

package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

func TestRecoveryValidationLifecycle(t *testing.T) {
	path, opts := recoveryValidationFixture(t, 2)
	before := snapshotDiscoveryDirectory(t, path)

	recovery, err := BeginStandaloneRecovery(
		context.Background(), path, opts,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()

	metadata, err := recovery.Metadata()
	if err != nil || metadata.Identity.DatabaseID != metadataLoadID() {
		t.Fatalf("metadata=%v error=%v", metadata, err)
	}
	metadata.Identity.DatabaseID[0] ^= 1
	again, err := recovery.Metadata()
	if err != nil || again.Identity.DatabaseID != metadataLoadID() {
		t.Fatal("metadata access exposed mutable state")
	}

	visit := func([]byte) error { return nil }
	if err := recovery.Scan(nil, visit); !errors.Is(err, ErrInvalidOptions) {
		t.Fatal(err)
	}
	if err := recovery.Scan(context.Background(), nil); !errors.Is(
		err, ErrInvalidOptions,
	) {
		t.Fatal(err)
	}
	if recovery.phase != recoveryMetadataReady {
		t.Fatal("invalid arguments consumed the scan phase")
	}

	count := 0
	if err := recovery.Scan(context.Background(), func(command []byte) error {
		count++
		if len(command) != wal.MinCommandPayloadSize ||
			cap(command) != len(command) {
			t.Fatal("unexpected borrowed command bounds")
		}
		if command[0] != byte(count) {
			t.Fatalf("callback order: command=%d count=%d", command[0], count)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != 2 || recovery.phase != recoveryValidated ||
		recovery.plan == nil || recovery.plan.scan.LastIndex() != 2 {
		t.Fatal("validation did not produce the expected private result")
	}
	if _, err := recovery.Metadata(); err != nil {
		t.Fatal(err)
	}
	if err := recovery.Scan(context.Background(), visit); !errors.Is(
		err, ErrInvalidRecoveryState,
	) {
		t.Fatal(err)
	}
	if recovery.phase != recoveryValidated || recovery.plan == nil {
		t.Fatal("repeated scan destroyed successful validation")
	}

	assertDiscoveryUnchanged(t, recovery.directory, opts, path, before)
	if err := recovery.Close(); err != nil {
		t.Fatal(err)
	}
	if err := recovery.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := recovery.Metadata(); !errors.Is(err, ErrInvalidRecoveryState) {
		t.Fatal(err)
	}
	assertRecoveryOwnershipReleased(t, path, opts)
}

func TestRecoveryCallbackFailureIsTerminal(t *testing.T) {
	path, opts := recoveryValidationFixture(t, 2)
	before := snapshotDiscoveryDirectory(t, path)
	recovery, err := BeginStandaloneRecovery(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()

	injected := errors.New("private replay failed")
	callbacks := 0
	err = recovery.Scan(context.Background(), func([]byte) error {
		callbacks++
		return injected
	})
	if !errors.Is(err, injected) || callbacks != 1 {
		t.Fatalf("callbacks=%d error=%v", callbacks, err)
	}
	assertRecoveryFailed(t, recovery)
	assertDiscoveryUnchanged(t, recovery.directory, opts, path, before)

	if err := recovery.Close(); err != nil {
		t.Fatal(err)
	}
	assertRecoveryOwnershipReleased(t, path, opts)
}

func TestRecoveryOrphanPreventsTailRepair(t *testing.T) {
	path, opts := recoveryValidationFixture(t, 1)
	segmentPath := filepath.Join(path, "00000000000000000001.wal")
	data, err := os.ReadFile(segmentPath)
	if err != nil {
		t.Fatal(err)
	}
	writeDiscoveryFile(
		t, path, "00000000000000000001.wal", append(data, 0),
	)
	writeDiscoveryFile(
		t, path,
		".segment-00000000000000000002-"+
			strings.Repeat("0", 32)+".tmp",
		[]byte{1},
	)
	before := snapshotDiscoveryDirectory(t, path)

	recovery, err := BeginStandaloneRecovery(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()

	callbacks := 0
	err = recovery.Scan(context.Background(), func([]byte) error {
		callbacks++
		return nil
	})
	if !errors.Is(err, ErrInvalidTemporaryArtifact) || callbacks != 1 {
		t.Fatalf("callbacks=%d error=%v", callbacks, err)
	}
	assertRecoveryFailed(t, recovery)
	assertDiscoveryUnchanged(t, recovery.directory, opts, path, before)
}

func TestRecoveryCorruptionDiscardsEarlierReplay(t *testing.T) {
	path, opts := recoveryValidationFixture(t, 2)
	name := "00000000000000000001.wal"
	data, err := os.ReadFile(filepath.Join(path, name))
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt the second complete command's payload.
	data[wal.SegmentPrefixSize+
		wal.MinCommandRecordSize+wal.RecordHeaderSize] ^= 1
	writeDiscoveryFile(t, path, name, data)
	before := snapshotDiscoveryDirectory(t, path)

	recovery, err := BeginStandaloneRecovery(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()

	callbacks := 0
	err = recovery.Scan(context.Background(), func([]byte) error {
		callbacks++
		return nil
	})
	if !errors.Is(err, wal.ErrChecksumMismatch) || callbacks != 1 {
		t.Fatalf("callbacks=%d error=%v", callbacks, err)
	}
	assertRecoveryFailed(t, recovery)
	assertDiscoveryUnchanged(t, recovery.directory, opts, path, before)
}

func TestRecoveryScanCancellation(t *testing.T) {
	path, opts := recoveryValidationFixture(t, 2)
	before := snapshotDiscoveryDirectory(t, path)
	recovery, err := BeginStandaloneRecovery(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := recovery.Scan(canceled, func([]byte) error {
		t.Fatal("callback after initial cancellation")
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if recovery.phase != recoveryMetadataReady {
		t.Fatal("pre-phase cancellation consumed scanning")
	}

	ctx, cancelDuring := context.WithCancel(context.Background())
	defer cancelDuring()
	callbacks := 0
	err = recovery.Scan(ctx, func([]byte) error {
		callbacks++
		cancelDuring()
		return nil
	})
	if !errors.Is(err, context.Canceled) || callbacks != 1 {
		t.Fatalf("callbacks=%d error=%v", callbacks, err)
	}
	assertRecoveryFailed(t, recovery)
	assertDiscoveryUnchanged(t, recovery.directory, opts, path, before)
}

func TestRecoveryDetectsNamespaceChangeBeforeScan(t *testing.T) {
	path, opts := recoveryValidationFixture(t, 0)
	recovery, err := BeginStandaloneRecovery(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()

	writeDiscoveryFile(t, path, "unexpected", []byte{1})
	before := snapshotDiscoveryDirectory(t, path)
	callbacks := 0
	err = recovery.Scan(context.Background(), func([]byte) error {
		callbacks++
		return nil
	})
	if !errors.Is(err, ErrRecoveryTargetChanged) ||
		!errors.Is(err, ErrUnexpectedArtifact) || callbacks != 0 {
		t.Fatalf("callbacks=%d error=%v", callbacks, err)
	}
	assertRecoveryFailed(t, recovery)
	assertDiscoveryUnchanged(t, recovery.directory, opts, path, before)
}

func TestRecoveryConstructorFailureReleasesOwnership(t *testing.T) {
	for _, missing := range []string{"IDENTITY", "SEMANTICS"} {
		t.Run(missing, func(t *testing.T) {
			path, opts := recoveryValidationFixture(t, 0)
			if err := os.Remove(filepath.Join(path, missing)); err != nil {
				t.Fatal(err)
			}
			before := snapshotDiscoveryDirectory(t, path)

			recovery, err := BeginStandaloneRecovery(
				context.Background(), path, opts,
			)
			if recovery != nil ||
				!errors.Is(err, ErrIncompleteInitialization) {
				t.Fatalf("recovery=%v error=%v", recovery, err)
			}
			if after := snapshotDiscoveryDirectory(t, path); len(after) != len(before) {
				t.Fatal("constructor changed directory entries")
			}
			assertRecoveryOwnershipReleased(t, path, opts)
		})
	}
}

func TestRecoveryNilAndZeroValues(t *testing.T) {
	for _, recovery := range []*Recovery{nil, {}} {
		if _, err := recovery.Metadata(); !errors.Is(
			err, ErrInvalidRecoveryState,
		) {
			t.Fatal(err)
		}
		if err := recovery.Scan(context.Background(), func([]byte) error {
			return nil
		}); !errors.Is(err, ErrInvalidRecoveryState) {
			t.Fatal(err)
		}
		if err := recovery.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func recoveryValidationFixture(
	t *testing.T,
	commands int,
) (string, Options) {
	t.Helper()
	directory, opts, path := temporaryFixture(t)
	name := "00000000000000000001.wal"
	data, err := os.ReadFile(filepath.Join(path, name))
	if err != nil {
		t.Fatal(err)
	}
	for index := 1; index <= commands; index++ {
		payload := make([]byte, wal.MinCommandPayloadSize)
		payload[0] = byte(index)
		record := make([]byte, wal.MinCommandRecordSize)
		if _, err := wal.EncodeRecord(record, wal.Record{
			Type:    wal.RecordCommand,
			Index:   uint64(index),
			Payload: payload,
		}); err != nil {
			t.Fatal(err)
		}
		data = append(data, record...)
	}
	writeDiscoveryFile(t, path, name, data)
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
	return path, opts
}

func assertRecoveryFailed(t *testing.T, recovery *Recovery) {
	t.Helper()
	if recovery.phase != recoveryFailed || recovery.plan != nil {
		t.Fatal("failed recovery retained successful validation authority")
	}
	if _, err := recovery.Metadata(); !errors.Is(err, ErrInvalidRecoveryState) {
		t.Fatal(err)
	}
	if err := recovery.Scan(context.Background(), func([]byte) error {
		return nil
	}); !errors.Is(err, ErrInvalidRecoveryState) {
		t.Fatal(err)
	}
}

func assertRecoveryOwnershipReleased(
	t *testing.T,
	path string,
	opts Options,
) {
	t.Helper()
	if opts.Budget.UsedBytes() != 0 || opts.Budget.Outstanding() != 0 {
		t.Fatal("recovery leaked owned buffer accounting")
	}
	directory, err := filesystem.AcquireDirectory(path)
	if err != nil {
		t.Fatalf("ownership was not released: %v", err)
	}
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
}
