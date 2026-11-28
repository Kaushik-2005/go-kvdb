//go:build linux

package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

const finishSegmentName = "00000000000000000001.wal"

func TestRecoveryFinishOrderingAndOwnershipTransfer(t *testing.T) {
	recovery, path, opts := finishFixture(t, true)
	before := snapshotDiscoveryDirectory(t, path)
	var events []string
	access := tracedFinishAccess(recovery.directory, func(event string) error {
		events = append(events, event)
		if opts.Budget.UsedBytes() != wal.MinSegmentTarget ||
			opts.Budget.Outstanding() != 2 {
			t.Fatal("writer resources were not reserved throughout finishing")
		}
		return nil
	})

	storage, err := recovery.finish(context.Background(), access)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()

	var mutations []string
	for _, event := range events {
		if !strings.HasPrefix(event, "open:") &&
			!strings.HasPrefix(event, "info:") &&
			!strings.HasPrefix(event, "close:") {
			mutations = append(mutations, event)
		}
	}
	want := []string{
		"truncate:" + finishSegmentName,
		"sync:" + finishSegmentName,
		"sync:IDENTITY",
		"sync:SEMANTICS",
		"directory-sync:1",
		"remove:" + finishIdentityTemporary(),
		"remove:" + finishSegmentTemporary(),
		"directory-sync:2",
		"open-writer",
	}
	if !reflect.DeepEqual(mutations, want) {
		t.Fatalf("ordering:\n got %v\nwant %v", mutations, want)
	}

	after := snapshotDiscoveryDirectory(t, path)
	delete(before, finishIdentityTemporary())
	delete(before, finishSegmentTemporary())
	active := before[finishSegmentName]
	active.size--
	active.data = active.data[:len(active.data)-1]
	before[finishSegmentName] = active
	if !reflect.DeepEqual(before, after) {
		t.Fatal("unexpected artifact changes during finishing")
	}

	if recovery.phase != recoveryTransferred ||
		recovery.directory != nil || recovery.plan != nil {
		t.Fatal("recovery retained transferred ownership")
	}
	if err := recovery.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := storage.Metadata(); err != nil {
		t.Fatal(err)
	}

	command := make([]byte, wal.MinCommandPayloadSize)
	if index, err := storage.AppendAndSync(command); err != nil || index != 2 {
		t.Fatalf("append index=%d error=%v", index, err)
	}
	if err := storage.Close(); err != nil {
		t.Fatal(err)
	}
	assertRecoveryOwnershipReleased(t, path, opts)

	reopened, err := BeginStandaloneRecovery(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	callbacks := 0
	if err := reopened.Scan(context.Background(), func([]byte) error {
		callbacks++
		return nil
	}); err != nil || callbacks != 2 {
		t.Fatalf("callbacks=%d error=%v", callbacks, err)
	}
	again, err := reopened.Finish(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := again.Close(); err != nil {
		t.Fatal(err)
	}
	assertRecoveryOwnershipReleased(t, path, opts)
}

func TestRecoveryFinishWithoutRepairsStillSynchronizesDirectoryTwice(t *testing.T) {
	recovery, _, _ := finishFixture(t, false)
	syncs := 0
	access := directoryFinishAccess(recovery.directory)
	nativeSync := access.syncDirectory
	access.syncDirectory = func() error {
		syncs++
		return nativeSync()
	}
	storage, err := recovery.finish(context.Background(), access)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	if syncs != 2 {
		t.Fatalf("directory synchronizations=%d want=2", syncs)
	}
	if _, err := recovery.Finish(context.Background()); !errors.Is(
		err, ErrInvalidRecoveryState,
	) {
		t.Fatal(err)
	}
}

func TestRecoveryFinishFailuresRemainRecoverable(t *testing.T) {
	injected := errors.New("injected finish failure")
	stages := []string{
		"open:SEMANTICS",
		"info:SEMANTICS",
		"truncate:" + finishSegmentName,
		"sync:" + finishSegmentName,
		"sync:IDENTITY",
		"sync:SEMANTICS",
		"directory-sync:1",
		"remove:" + finishIdentityTemporary(),
		"remove:" + finishSegmentTemporary(),
		"directory-sync:2",
		"close:" + finishSegmentName,
		"open-writer",
	}
	for _, stage := range stages {
		t.Run(stage, func(t *testing.T) {
			recovery, path, opts := finishFixture(t, true)
			hit := false
			access := tracedFinishAccess(recovery.directory, func(event string) error {
				if event == stage {
					hit = true
					return injected
				}
				return nil
			})

			storage, err := recovery.finish(context.Background(), access)
			if storage != nil || !errors.Is(err, injected) || !hit {
				t.Fatalf("storage=%v hit=%v error=%v", storage, hit, err)
			}
			assertRecoveryFailed(t, recovery)
			if opts.Budget.UsedBytes() != 0 || opts.Budget.Outstanding() != 0 {
				t.Fatal("failed finishing leaked writer reservations")
			}
			assertFinishOwnershipHeld(t, path)
			if err := recovery.Close(); err != nil {
				t.Fatal(err)
			}

			// Revalidate the actual remaining filesystem. No rollback or
			// reuse of the failed recovery object is permitted.
			retry, err := BeginStandaloneRecovery(context.Background(), path, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer retry.Close()
			if err := retry.Scan(context.Background(), func([]byte) error {
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			repaired, err := retry.Finish(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if err := repaired.Close(); err != nil {
				t.Fatal(err)
			}
			assertRecoveryOwnershipReleased(t, path, opts)
		})
	}
}

func TestRecoveryFinishBudgetFailurePrecedesRepairs(t *testing.T) {
	recovery, path, opts := finishFixture(t, true)
	before := snapshotDiscoveryDirectory(t, path)
	limited := storageBudgetForTest(t, wal.MinSegmentTarget-1, 2)
	recovery.options.Budget = limited

	storage, err := recovery.Finish(context.Background())
	if storage != nil || !errors.Is(err, resource.ErrExhausted) {
		t.Fatalf("storage=%v error=%v", storage, err)
	}
	if limited.UsedBytes() != 0 || limited.Outstanding() != 0 {
		t.Fatal("partial writer reservation leaked")
	}
	assertRecoveryFailed(t, recovery)
	assertDiscoveryUnchanged(t, recovery.directory, opts, path, before)
}

func TestRecoveryFinishRejectsChangedNamespaceBeforeRepairs(t *testing.T) {
	recovery, path, opts := finishFixture(t, true)
	writeDiscoveryFile(t, path, "unexpected", []byte{1})
	before := snapshotDiscoveryDirectory(t, path)

	storage, err := recovery.Finish(context.Background())
	if storage != nil || !errors.Is(err, ErrRecoveryTargetChanged) {
		t.Fatalf("storage=%v error=%v", storage, err)
	}
	assertRecoveryFailed(t, recovery)
	assertDiscoveryUnchanged(t, recovery.directory, opts, path, before)
}

func TestRecoveryFinishCancellation(t *testing.T) {
	for _, stage := range []string{
		"truncate:" + finishSegmentName,
		"open-writer",
	} {
		t.Run(stage, func(t *testing.T) {
			recovery, path, opts := finishFixture(t, true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			access := tracedFinishAccess(recovery.directory, func(event string) error {
				if event == stage {
					cancel()
				}
				return nil
			})

			storage, err := recovery.finish(ctx, access)
			if storage != nil || !errors.Is(err, context.Canceled) {
				t.Fatalf("storage=%v error=%v", storage, err)
			}
			assertRecoveryFailed(t, recovery)
			if opts.Budget.UsedBytes() != 0 || opts.Budget.Outstanding() != 0 {
				t.Fatal("cancellation leaked owned buffers")
			}
			assertFinishOwnershipHeld(t, path)
		})
	}
}

func TestRecoveryFinishInvalidCallsPreserveValidatedState(t *testing.T) {
	recovery, path, opts := finishFixture(t, false)
	before := snapshotDiscoveryDirectory(t, path)
	if _, err := recovery.Finish(nil); !errors.Is(err, ErrInvalidOptions) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := recovery.Finish(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if recovery.phase != recoveryValidated || recovery.plan == nil {
		t.Fatal("rejected invocation consumed successful validation")
	}
	assertDiscoveryUnchanged(t, recovery.directory, opts, path, before)

	path2, opts2 := recoveryValidationFixture(t, 0)
	early, err := BeginStandaloneRecovery(context.Background(), path2, opts2)
	if err != nil {
		t.Fatal(err)
	}
	defer early.Close()
	if _, err := early.Finish(context.Background()); !errors.Is(
		err, ErrInvalidRecoveryState,
	) {
		t.Fatal(err)
	}
	if early.phase != recoveryMetadataReady {
		t.Fatal("early Finish changed recovery state")
	}
}

func finishFixture(
	t *testing.T,
	repairs bool,
) (*Recovery, string, Options) {
	t.Helper()
	path, opts := recoveryValidationFixture(t, 1)
	opts.Budget = storageBudgetForTest(t, wal.MinSegmentTarget, 2)
	if repairs {
		data, err := os.ReadFile(filepath.Join(path, finishSegmentName))
		if err != nil {
			t.Fatal(err)
		}
		writeDiscoveryFile(t, path, finishSegmentName, append(data, 0))
		linkTemporaryForTest(t, path, finishIdentityTemporary(), "IDENTITY")
		linkTemporaryForTest(t, path, finishSegmentTemporary(), finishSegmentName)
	}

	recovery, err := BeginStandaloneRecovery(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := recovery.Close(); err != nil {
			t.Errorf("recovery cleanup: %v", err)
		}
	})
	if err := recovery.Scan(context.Background(), func([]byte) error {
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return recovery, path, opts
}

func finishIdentityTemporary() string {
	return ".identity-" + strings.Repeat("0", 32) + ".tmp"
}

func finishSegmentTemporary() string {
	return ".segment-00000000000000000001-" +
		strings.Repeat("0", 32) + ".tmp"
}

func assertFinishOwnershipHeld(t *testing.T, path string) {
	t.Helper()
	directory, err := filesystem.AcquireDirectory(path)
	if directory != nil {
		_ = directory.Close()
		t.Fatal("failed recovery released ownership prematurely")
	}
	if !errors.Is(err, filesystem.ErrLockContended) {
		t.Fatal(err)
	}
}

type tracedFinishFile struct {
	finishFile
	name string
	step func(string) error
}

func (f *tracedFinishFile) Info() (filesystem.FileInfo, error) {
	if err := f.step("info:" + f.name); err != nil {
		return filesystem.FileInfo{}, err
	}
	return f.finishFile.Info()
}

func (f *tracedFinishFile) Truncate(size int64) error {
	if err := f.step("truncate:" + f.name); err != nil {
		return err
	}
	return f.finishFile.Truncate(size)
}

func (f *tracedFinishFile) Sync() error {
	if err := f.step("sync:" + f.name); err != nil {
		return err
	}
	return f.finishFile.Sync()
}

func (f *tracedFinishFile) Close() error {
	// Actually close the descriptor even when injecting a close error.
	err := f.finishFile.Close()
	return errors.Join(err, f.step("close:"+f.name))
}

func tracedFinishAccess(
	directory *filesystem.Directory,
	step func(string) error,
) finishAccess {
	access := directoryFinishAccess(directory)
	nativeOpen := access.open
	nativeSync := access.syncDirectory
	nativeRemove := access.remove
	nativeWriter := access.openWriter

	access.open = func(
		name string,
		mode filesystem.AccessMode,
	) (finishFile, error) {
		if err := step("open:" + name); err != nil {
			return nil, err
		}
		file, err := nativeOpen(name, mode)
		if file == nil {
			return nil, err
		}
		return &tracedFinishFile{finishFile: file, name: name, step: step}, err
	}
	syncs := 0
	access.syncDirectory = func() error {
		syncs++
		label := "directory-sync:1"
		if syncs == 2 {
			label = "directory-sync:2"
		}
		if err := step(label); err != nil {
			return err
		}
		return nativeSync()
	}
	access.remove = func(name string, identity filesystem.FileIdentity) error {
		if err := step("remove:" + name); err != nil {
			return err
		}
		return nativeRemove(name, identity)
	}
	access.openWriter = func(
		preparation *wal.WriterPreparation,
		dir *filesystem.Directory,
		state wal.WriterState,
	) (storageLog, error) {
		if err := step("open-writer"); err != nil {
			return nil, err
		}
		return nativeWriter(preparation, dir, state)
	}
	return access
}
