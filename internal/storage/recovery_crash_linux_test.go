//go:build linux

package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

const crashActiveSegmentName = "00000000000000000002.wal"

func TestStorageRecoveryProcessCrashes(t *testing.T) {
	points := []string{
		"scan-validated",
		"tail-truncated",
		"segments-synced",
		"identity-synced",
		"semantics-synced",
		"directory-synced-before-cleanup",
		"temporary-removed-1",
		"temporary-removed-2",
		"temporary-removed-3",
		"directory-synced-after-cleanup",
		"writer-opened",
	}
	for _, point := range points {
		t.Run(point, func(t *testing.T) {
			path, opts, commands := storageCrashFixture(t, true)
			before := snapshotDiscoveryDirectory(t, path)
			runStorageCrashProcess(t, "recover", path, "-", point)
			assertRecoveryOwnershipReleased(t, path, opts)

			after := snapshotDiscoveryDirectory(t, path)
			assertCrashAnchorsUnchanged(t, path, before)
			if after[initialSegmentName] != before[initialSegmentName] {
				t.Fatal("recovery changed a sealed segment")
			}
			active := before[crashActiveSegmentName]
			if point != "scan-validated" {
				active.size--
				active.data = active.data[:len(active.data)-1]
			}
			if after[crashActiveSegmentName] != active {
				t.Fatal("unexpected active-segment changes")
			}
			remaining := 3
			switch point {
			case "temporary-removed-1":
				remaining = 2
			case "temporary-removed-2":
				remaining = 1
			case "temporary-removed-3",
				"directory-synced-after-cleanup", "writer-opened":
				remaining = 0
			}
			if len(after) != 5+remaining {
				t.Fatalf("remaining namespace: %v", after)
			}

			storage := recoverStorageAfterCrash(t, path, opts, commands)
			next := make([]byte, wal.MinCommandPayloadSize)
			next[0] = 0x44
			if index, err := storage.AppendAndSync(next); err != nil || index != 3 {
				t.Fatalf("index=%d error=%v", index, err)
			}
			if err := storage.Close(); err != nil {
				t.Fatal(err)
			}
			assertRecoveryOwnershipReleased(t, path, opts)

			// A second complete recovery verifies repeatability and ordering.
			commands = append(commands, next)
			reopened := recoverStorageAfterCrash(t, path, opts, commands)
			if err := reopened.Close(); err != nil {
				t.Fatal(err)
			}
			assertRecoveryOwnershipReleased(t, path, opts)
		})
	}
}

func TestStorageAppendProcessCrashes(t *testing.T) {
	for _, point := range []string{"full-record", "short-header", "short-payload"} {
		t.Run(point, func(t *testing.T) {
			path, opts, commands := storageCrashFixture(t, false)
			before := snapshotDiscoveryDirectory(t, path)
			runStorageCrashProcess(t, "append", path, "-", point)

			if point == "full-record" {
				command := make([]byte, wal.MinCommandPayloadSize)
				command[0] = 0x33
				commands = append(commands, command)
			}
			storage := recoverStorageAfterCrash(t, path, opts, commands)
			info, err := os.Stat(filepath.Join(path, crashActiveSegmentName))
			if err != nil {
				t.Fatal(err)
			}
			wantSize := int64(wal.SegmentPrefixSize +
				(len(commands)-1)*wal.MinCommandRecordSize)
			if info.Size() != wantSize {
				t.Fatalf("recovered size=%d want=%d", info.Size(), wantSize)
			}
			next := make([]byte, wal.MinCommandPayloadSize)
			next[0] = 0x44
			wantIndex := uint64(len(commands) + 1)
			if index, err := storage.AppendAndSync(next); err != nil || index != wantIndex {
				t.Fatalf("index=%d error=%v", index, err)
			}
			if err := storage.Close(); err != nil {
				t.Fatal(err)
			}
			assertCrashAnchorsUnchanged(t, path, before)
			assertRecoveryOwnershipReleased(t, path, opts)

			commands = append(commands, next)
			reopened := recoverStorageAfterCrash(t, path, opts, commands)
			if err := reopened.Close(); err != nil {
				t.Fatal(err)
			}
			assertRecoveryOwnershipReleased(t, path, opts)
		})
	}
}

func TestStorageValidationFailureProcessCrash(t *testing.T) {
	path, opts, _ := storageCrashFixture(t, true)
	directory, err := filesystem.AcquireDirectory(path)
	if err != nil {
		t.Fatal(err)
	}
	orphan := ".segment-00000000000000000003-" +
		strings.Repeat("0", 32) + ".tmp"
	file, err := directory.CreateExclusive(orphan)
	if err != nil {
		_ = directory.Close()
		t.Fatal(err)
	}
	closeErr := file.Close()
	syncErr := directory.Sync()
	directoryErr := directory.Close()
	if err := errors.Join(closeErr, syncErr, directoryErr); err != nil {
		t.Fatal(err)
	}

	before := snapshotDiscoveryDirectory(t, path)
	runStorageCrashProcess(
		t, "validation-failure", path, "-", "validation-failed",
	)
	if !reflect.DeepEqual(before, snapshotDiscoveryDirectory(t, path)) {
		t.Fatal("failed validation performed repairs before process termination")
	}
	assertRecoveryOwnershipReleased(t, path, opts)

	recovery, err := BeginStandaloneRecovery(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()
	err = recovery.Scan(context.Background(), func([]byte) error {
		return nil
	})
	if !errors.Is(err, ErrInvalidTemporaryArtifact) {
		t.Fatal(err)
	}
	assertRecoveryFailed(t, recovery)
	if !reflect.DeepEqual(before, snapshotDiscoveryDirectory(t, path)) {
		t.Fatal("repeated failed validation changed artifacts")
	}
	if err := recovery.Close(); err != nil {
		t.Fatal(err)
	}
	assertRecoveryOwnershipReleased(t, path, opts)
}

func storageCrashFixture(
	t *testing.T,
	repairs bool,
) (string, Options, [][]byte) {
	t.Helper()
	path := t.TempDir()
	opts := storageCrashOptions(t)
	storage, err := InitializeStandalone(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = storage.Close() })

	// Opaque storage payloads exercise the envelope limit. They are not
	// profile-1 KV commands and must not be used as server replay fixtures.
	commands := [][]byte{
		make([]byte, wal.MaxCommandPayloadSize),
		make([]byte, wal.MinCommandPayloadSize),
	}
	commands[0][0] = 0x11
	commands[1][0] = 0x22
	for index, command := range commands {
		if assigned, err := storage.AppendAndSync(command); err != nil ||
			assigned != uint64(index+1) {
			t.Fatalf("assigned=%d error=%v", assigned, err)
		}
	}
	if err := storage.Close(); err != nil {
		t.Fatal(err)
	}
	if !repairs {
		return path, opts, commands
	}

	directory, err := filesystem.AcquireDirectory(path)
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	active, err := directory.OpenRegular(
		crashActiveSegmentName, filesystem.AccessReadWrite,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer active.Close()
	info, err := active.Info()
	if err != nil {
		t.Fatal(err)
	}
	if n, err := active.WriteAt([]byte{0}, info.Size); err != nil || n != 1 {
		t.Fatalf("tail write=%d error=%v", n, err)
	}
	if err := active.Close(); err != nil {
		t.Fatal(err)
	}

	links := map[string]string{
		".identity-" + strings.Repeat("0", 32) + ".tmp":  "IDENTITY",
		".semantics-" + strings.Repeat("0", 32) + ".tmp": "SEMANTICS",
		".segment-00000000000000000002-" +
			strings.Repeat("0", 32) + ".tmp": crashActiveSegmentName,
	}
	for temporary, final := range links {
		linkTemporaryForTest(t, path, temporary, final)
	}
	if err := directory.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
	return path, opts, commands
}

func recoverStorageAfterCrash(
	t *testing.T,
	path string,
	opts Options,
	commands [][]byte,
) *Storage {
	t.Helper()
	recovery, err := BeginStandaloneRecovery(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := recovery.Close(); err != nil {
			t.Errorf("recovery cleanup: %v", err)
		}
	}()
	seen := 0
	if err := recovery.Scan(context.Background(), func(command []byte) error {
		if cap(command) != len(command) {
			return errors.New("borrowed command capacity exceeds length")
		}
		if seen >= len(commands) || !bytes.Equal(command, commands[seen]) {
			return fmt.Errorf("unexpected recovered command at position %d", seen)
		}
		seen++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if seen != len(commands) {
		t.Fatalf("replayed=%d want=%d", seen, len(commands))
	}
	storage, err := recovery.Finish(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := storage.Close(); err != nil {
			t.Errorf("storage cleanup: %v", err)
		}
	})
	return storage
}

func assertCrashAnchorsUnchanged(
	t *testing.T,
	path string,
	before map[string]discoverySnapshot,
) {
	t.Helper()
	after := snapshotDiscoveryDirectory(t, path)
	for _, name := range []string{"IDENTITY", "SEMANTICS"} {
		if after[name] != before[name] {
			t.Fatalf("immutable metadata %s changed", name)
		}
	}
}

func storageCrashRecoveryChild(
	t *testing.T,
	path, point string,
	expectFailure bool,
) {
	t.Helper()
	opts := storageCrashOptions(t)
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
	if expectFailure {
		if !errors.Is(err, ErrInvalidTemporaryArtifact) || callbacks != 2 {
			t.Fatalf("callbacks=%d scan error=%v", callbacks, err)
		}
		stopStorageCrashAt(point, "validation-failed")
		t.Fatal("validation-failure crash point was not reached")
	}
	if err != nil || callbacks != 2 {
		t.Fatalf("callbacks=%d scan error=%v", callbacks, err)
	}
	stopStorageCrashAt(point, "scan-validated")

	access := directoryFinishAccess(recovery.directory)
	nativeOpen := access.open
	nativeSync := access.syncDirectory
	nativeRemove := access.remove
	nativeWriter := access.openWriter
	access.open = func(
		name string,
		mode filesystem.AccessMode,
	) (finishFile, error) {
		file, err := nativeOpen(name, mode)
		if file == nil {
			return nil, err
		}
		return &storageCrashFinishFile{
			finishFile: file,
			name:       name,
			point:      point,
		}, err
	}
	syncs := 0
	access.syncDirectory = func() error {
		if err := nativeSync(); err != nil {
			return err
		}
		syncs++
		if syncs == 1 {
			stopStorageCrashAt(point, "directory-synced-before-cleanup")
		} else if syncs == 2 {
			stopStorageCrashAt(point, "directory-synced-after-cleanup")
		}
		return nil
	}
	removed := 0
	access.remove = func(name string, identity filesystem.FileIdentity) error {
		if err := nativeRemove(name, identity); err != nil {
			return err
		}
		removed++
		stopStorageCrashAt(point, fmt.Sprintf("temporary-removed-%d", removed))
		return nil
	}
	access.openWriter = func(
		preparation *wal.WriterPreparation,
		dir *filesystem.Directory,
		state wal.WriterState,
	) (storageLog, error) {
		log, err := nativeWriter(preparation, dir, state)
		if err == nil && log != nil {
			stopStorageCrashAt(point, "writer-opened")
		}
		return log, err
	}
	storage, err := recovery.finish(context.Background(), access)
	if storage != nil {
		_ = storage.Close()
	}
	t.Fatalf("recovery did not reach %q: %v", point, err)
}

type storageCrashFinishFile struct {
	finishFile
	name  string
	point string
}

func (f *storageCrashFinishFile) Truncate(size int64) error {
	if err := f.finishFile.Truncate(size); err != nil {
		return err
	}
	stopStorageCrashAt(f.point, "tail-truncated")
	return nil
}

func (f *storageCrashFinishFile) Sync() error {
	if err := f.finishFile.Sync(); err != nil {
		return err
	}
	switch f.name {
	case crashActiveSegmentName:
		stopStorageCrashAt(f.point, "segments-synced")
	case "IDENTITY":
		stopStorageCrashAt(f.point, "identity-synced")
	case "SEMANTICS":
		stopStorageCrashAt(f.point, "semantics-synced")
	}
	return nil
}

func storageCrashAppendChild(t *testing.T, path, point string) {
	t.Helper()
	directory, err := filesystem.AcquireDirectory(path)
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	file, err := directory.OpenRegular(
		crashActiveSegmentName, filesystem.AccessReadWrite,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	info, err := file.Info()
	if err != nil {
		t.Fatal(err)
	}

	payload := make([]byte, wal.MinCommandPayloadSize)
	payload[0] = 0x33
	record := make([]byte, wal.MinCommandRecordSize)
	if _, err := wal.EncodeRecord(record, wal.Record{
		Type:    wal.RecordCommand,
		Index:   3,
		Payload: payload,
	}); err != nil {
		t.Fatal(err)
	}
	written := len(record)
	switch point {
	case "full-record":
	case "short-header":
		written = wal.RecordHeaderSize - 1
	case "short-payload":
		written--
	default:
		t.Fatalf("unknown append crash point %q", point)
	}
	if n, err := file.WriteAt(record[:written], info.Size); err != nil ||
		n != written {
		t.Fatalf("write=%d want=%d error=%v", n, written, err)
	}

	// Deliberately omit Sync and terminate before deferred cleanup.
	stopStorageCrashAt(point, point)
	t.Fatal("append crash point was not reached")
}
