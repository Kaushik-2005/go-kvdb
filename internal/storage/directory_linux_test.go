//go:build linux

package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"

	"golang.org/x/sys/unix"
)

func TestInspectDirectoryInventory(t *testing.T) {
	directory, opts, path := discoveryFixture(t)
	token := strings.Repeat("0", 32)
	files := map[string][]byte{
		"IDENTITY":                    {1},
		"SEMANTICS":                   {1},
		"00000000000000000002.wal":    make([]byte, 80),
		"00000000000000000001.wal":    make([]byte, 80),
		".identity-" + token + ".tmp": {1},
		".segment-00000000000000000003-" + token + ".tmp": make([]byte, 80),
	}
	for name, data := range files {
		writeDiscoveryFile(t, path, name, data)
	}
	before := snapshotDiscoveryDirectory(t, path)

	inventory, err := inspectDirectory(context.Background(), directory, opts)
	if err != nil {
		t.Fatal(err)
	}
	if inventory.entryCount != 7 || inventory.identity == nil ||
		inventory.semantics == nil || len(inventory.segments) != 2 ||
		len(inventory.temporaries) != 2 ||
		inventory.publishedWALBytes != 160 {
		t.Fatalf("incorrect inventory: %+v", inventory)
	}
	if inventory.segments[0].number != 1 ||
		inventory.segments[1].number != 2 ||
		inventory.temporaries[0].finalName != "IDENTITY" ||
		inventory.temporaries[1].finalName != "00000000000000000003.wal" {
		t.Fatal("incorrect sorting or temporary-target classification")
	}
	if err := inventory.checkInitializationEmpty(); !errors.Is(err, ErrAlreadyInitialized) {
		t.Fatal(err)
	}
	if err := inventory.checkRecoveryPresence(); err != nil {
		t.Fatal(err)
	}
	assertDiscoveryUnchanged(t, directory, opts, path, before)
}

func TestInspectLOCKOnlyDirectory(t *testing.T) {
	directory, opts, path := discoveryFixture(t)
	before := snapshotDiscoveryDirectory(t, path)
	inventory, err := inspectDirectory(context.Background(), directory, opts)
	if err != nil || inventory.entryCount != 1 {
		t.Fatalf("inventory=%v error=%v", inventory, err)
	}
	if err := inventory.checkInitializationEmpty(); err != nil {
		t.Fatal(err)
	}
	if err := inventory.checkRecoveryPresence(); !errors.Is(err, ErrUninitialized) {
		t.Fatal(err)
	}
	assertDiscoveryUnchanged(t, directory, opts, path, before)
}

func TestInspectRejectsUnknownAndNonRegularArtifacts(t *testing.T) {
	for _, kind := range []string{"unknown", "symlink", "directory", "fifo"} {
		t.Run(kind, func(t *testing.T) {
			directory, opts, path := discoveryFixture(t)
			switch kind {
			case "unknown":
				writeDiscoveryFile(t, path, "notes.txt", []byte("preserve"))
			case "symlink":
				target := filepath.Join(t.TempDir(), "target")
				if err := os.WriteFile(target, []byte("preserve"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, filepath.Join(path, "IDENTITY")); err != nil {
					t.Fatal(err)
				}
			case "directory":
				if err := os.Mkdir(filepath.Join(path, "SEMANTICS"), 0700); err != nil {
					t.Fatal(err)
				}
			case "fifo":
				if err := unix.Mkfifo(
					filepath.Join(path, "00000000000000000001.wal"), 0600,
				); err != nil {
					t.Fatal(err)
				}
			}

			before := snapshotDiscoveryDirectory(t, path)
			inventory, err := inspectDirectory(context.Background(), directory, opts)
			if inventory != nil || !errors.Is(err, ErrUnexpectedArtifact) {
				t.Fatalf("inventory=%v error=%v", inventory, err)
			}
			if kind != "unknown" && !errors.Is(err, filesystem.ErrNotRegular) {
				t.Fatalf("nonregular cause lost: %v", err)
			}
			assertDiscoveryUnchanged(t, directory, opts, path, before)
		})
	}
}

func TestInspectDirectoryResourceLimits(t *testing.T) {
	for _, kind := range []string{"entries", "segments", "temporaries", "WAL bytes"} {
		t.Run(kind, func(t *testing.T) {
			directory, opts, path := discoveryFixture(t)
			var want error

			switch kind {
			case "entries":
				writeDiscoveryFile(t, path, "IDENTITY", nil)
				writeDiscoveryFile(t, path, "SEMANTICS", nil)
				opts.MaxDirectoryEntries = 2
				want = filesystem.ErrEntryLimitExceeded
			case "segments":
				writeDiscoveryFile(t, path, "00000000000000000001.wal", nil)
				writeDiscoveryFile(t, path, "00000000000000000002.wal", nil)
				opts.MaxSegments = 1
				want = wal.ErrSegmentLimitExceeded
			case "temporaries":
				token := strings.Repeat("0", 32)
				writeDiscoveryFile(t, path, ".identity-"+token+".tmp", nil)
				writeDiscoveryFile(t, path, ".semantics-"+token+".tmp", nil)
				opts.MaxTemporaryArtifacts = 1
				want = ErrTemporaryArtifactLimitExceeded
			case "WAL bytes":
				writeDiscoveryFile(t, path, "00000000000000000001.wal", make([]byte, 80))
				writeDiscoveryFile(t, path, "00000000000000000002.wal", make([]byte, 81))
				opts.MaxWALBytes = 160
				want = wal.ErrWALSizeLimitExceeded
			}

			before := snapshotDiscoveryDirectory(t, path)
			inventory, err := inspectDirectory(context.Background(), directory, opts)
			if inventory != nil || !errors.Is(err, want) {
				t.Fatalf("inventory=%v error=%v", inventory, err)
			}
			assertDiscoveryUnchanged(t, directory, opts, path, before)
		})
	}
}

func TestInspectHardLinkedTemporaryDoesNotDoubleCountWAL(t *testing.T) {
	directory, opts, path := discoveryFixture(t)
	name := "00000000000000000001.wal"
	temp := ".segment-00000000000000000001-" +
		strings.Repeat("0", 32) + ".tmp"
	writeDiscoveryFile(t, path, name, make([]byte, 80))
	if err := os.Link(filepath.Join(path, name), filepath.Join(path, temp)); err != nil {
		t.Fatal(err)
	}
	opts.MaxDirectoryEntries = 3
	opts.MaxSegments = 1
	opts.MaxTemporaryArtifacts = 1
	opts.MaxWALBytes = 80
	before := snapshotDiscoveryDirectory(t, path)

	inventory, err := inspectDirectory(context.Background(), directory, opts)
	if err != nil || inventory.publishedWALBytes != 80 ||
		len(inventory.temporaries) != 1 ||
		!inventory.temporaries[0].file.info.Identity.Same(
			inventory.segments[0].file.info.Identity,
		) {
		t.Fatalf("inventory=%v error=%v", inventory, err)
	}
	assertDiscoveryUnchanged(t, directory, opts, path, before)
}

func TestInspectCancellationAndOperationalErrors(t *testing.T) {
	for _, kind := range []string{"canceled", "list", "stat", "cancel during stat"} {
		t.Run(kind, func(t *testing.T) {
			directory, opts, path := discoveryFixture(t)
			writeDiscoveryFile(t, path, "IDENTITY", nil)
			before := snapshotDiscoveryDirectory(t, path)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			injected := errors.New("injected inspection failure")
			access := inventoryAccess{
				list: directory.ReadEntries,
				stat: directory.StatRegular,
			}
			want := error(injected)
			switch kind {
			case "canceled":
				cancel()
				want = context.Canceled
			case "list":
				access.list = func(uint64) ([]string, error) {
					return []string{"LOCK"}, injected
				}
			case "stat":
				access.stat = func(string) (filesystem.FileInfo, error) {
					return filesystem.FileInfo{}, injected
				}
			case "cancel during stat":
				stat := access.stat
				access.stat = func(name string) (filesystem.FileInfo, error) {
					info, err := stat(name)
					cancel()
					return info, err
				}
				want = context.Canceled
			}

			inventory, err := inspectDirectoryWith(ctx, access, opts)
			if inventory != nil || !errors.Is(err, want) {
				t.Fatalf("inventory=%v error=%v", inventory, err)
			}
			assertDiscoveryUnchanged(t, directory, opts, path, before)
		})
	}
}

func TestInspectPublishedByteArithmeticDoesNotWrap(t *testing.T) {
	directory, opts, path := discoveryFixture(t)
	for _, name := range []string{
		"00000000000000000001.wal",
		"00000000000000000002.wal",
		"00000000000000000003.wal",
	} {
		writeDiscoveryFile(t, path, name, nil)
	}
	before := snapshotDiscoveryDirectory(t, path)
	opts.MaxWALBytes = ^uint64(0)
	access := inventoryAccess{
		list: directory.ReadEntries,
		stat: func(name string) (filesystem.FileInfo, error) {
			info, err := directory.StatRegular(name)
			if name == "00000000000000000003.wal" {
				info.Size = 80
			} else {
				info.Size = int64(1<<63 - 1)
			}
			return info, err
		},
	}
	inventory, err := inspectDirectoryWith(context.Background(), access, opts)
	if inventory != nil || !errors.Is(err, wal.ErrWALSizeLimitExceeded) {
		t.Fatalf("inventory=%v error=%v", inventory, err)
	}
	assertDiscoveryUnchanged(t, directory, opts, path, before)
}

func discoveryFixture(t *testing.T) (*filesystem.Directory, Options, string) {
	t.Helper()
	path := t.TempDir()
	directory, err := filesystem.AcquireDirectory(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := directory.Close(); err != nil {
			t.Errorf("discovery fixture cleanup: %v", err)
		}
	})

	// Discovery owns bounded filename/metadata bookkeeping, not payload buffers.
	budget := storageBudgetForTest(t, 1, 1)
	return directory, DefaultOptions(budget), path
}

func writeDiscoveryFile(t *testing.T, path, name string, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(path, name), data, 0600); err != nil {
		t.Fatal(err)
	}
}

type discoverySnapshot struct {
	mode   os.FileMode
	size   int64
	data   string
	target string
}

func snapshotDiscoveryDirectory(
	t *testing.T,
	path string,
) map[string]discoverySnapshot {
	t.Helper()
	entries, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string]discoverySnapshot, len(entries))
	for _, entry := range entries {
		name := filepath.Join(path, entry.Name())
		info, err := os.Lstat(name)
		if err != nil {
			t.Fatal(err)
		}
		snapshot := discoverySnapshot{mode: info.Mode(), size: info.Size()}
		if info.Mode().IsRegular() {
			data, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			snapshot.data = string(data)
		} else if info.Mode()&os.ModeSymlink != 0 {
			target, err := os.Readlink(name)
			if err != nil {
				t.Fatal(err)
			}
			snapshot.target = target
		}
		result[entry.Name()] = snapshot
	}
	return result
}

func assertDiscoveryUnchanged(
	t *testing.T,
	directory *filesystem.Directory,
	opts Options,
	path string,
	before map[string]discoverySnapshot,
) {
	t.Helper()
	if !reflect.DeepEqual(before, snapshotDiscoveryDirectory(t, path)) {
		t.Fatal("discovery modified directory entries or contents")
	}
	if opts.Budget.UsedBytes() != 0 || opts.Budget.Outstanding() != 0 {
		t.Fatal("discovery changed payload-buffer accounting")
	}
	other, err := filesystem.AcquireDirectory(path)
	if other != nil {
		_ = other.Close()
		t.Fatal("discovery released borrowed ownership")
	}
	if !errors.Is(err, filesystem.ErrLockContended) {
		t.Fatal(err)
	}

	// Keep bytes imported for an explicit check that snapshot data is preserved.
	for name, snapshot := range before {
		if snapshot.mode.IsRegular() {
			current, err := os.ReadFile(filepath.Join(path, name))
			if err != nil || !bytes.Equal(current, []byte(snapshot.data)) {
				t.Fatalf("file %q changed: %v", name, err)
			}
		}
	}
}
