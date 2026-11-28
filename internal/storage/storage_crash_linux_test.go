//go:build linux

package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

const (
	storageCrashExitCode = 77
	storageCrashMarker   = "GOKVDB_STORAGE_CRASH_REACHED:"
	storageCrashEnv      = "GOKVDB_STORAGE_CRASH_SUBPROCESS"
)

func TestStorageInitializationProcessCrashes(t *testing.T) {
	finals := []string{"IDENTITY", "SEMANTICS", initialSegmentName}
	points := []string{
		"temporary-created",
		"temporary-written",
		"file-synced",
		"linked",
		"publication-synced",
		"temporary-removed",
		"publication-complete",
	}
	type crashCase struct {
		target int
		point  string
	}
	var cases []crashCase
	for target := range finals {
		for _, point := range points {
			cases = append(cases, crashCase{target: target, point: point})
		}
	}
	cases = append(cases, crashCase{target: 2, point: "writer-opened"})

	for _, test := range cases {
		target := finals[test.target]
		t.Run(target+"/"+test.point, func(t *testing.T) {
			path := t.TempDir()
			opts := storageCrashOptions(t)
			runStorageCrashProcess(t, "initialize", path, target, test.point)

			// The child must have released OS-level ownership by exiting.
			assertRecoveryOwnershipReleased(t, path, opts)
			before := snapshotDiscoveryDirectory(t, path)

			published := test.point == "linked" ||
				test.point == "publication-synced" ||
				test.point == "temporary-removed" ||
				test.point == "publication-complete" ||
				test.point == "writer-opened"
			hasTemporary := test.point != "temporary-removed" &&
				test.point != "publication-complete" &&
				test.point != "writer-opened"

			allowed := map[string]bool{"LOCK": true}
			for _, previous := range finals[:test.target] {
				allowed[previous] = true
			}
			if published {
				allowed[target] = true
			}
			temporaryCount := 0
			for name, file := range before {
				if allowed[name] {
					continue
				}
				classification, err := classifyArtifactName(name)
				if err != nil || !isTemporaryKind(classification.kind) ||
					classification.finalName != target || !hasTemporary {
					t.Fatalf("unexpected crash artifact %q: %v", name, err)
				}
				temporaryCount++
				wantSize := int64(IdentitySize)
				if test.target == 1 {
					wantSize = SemanticsSize
				}
				if test.target == 2 {
					wantSize = wal.SegmentPrefixSize
				}
				if test.point == "temporary-created" {
					wantSize = 0
				}
				if file.size != wantSize {
					t.Fatalf("temporary size=%d want=%d", file.size, wantSize)
				}
			}
			wantTemporaries := 0
			if hasTemporary {
				wantTemporaries = 1
			}
			if temporaryCount != wantTemporaries ||
				len(before) != len(allowed)+wantTemporaries {
				t.Fatalf("unexpected remaining namespace: %v", before)
			}
			for name := range allowed {
				if _, exists := before[name]; !exists {
					t.Fatalf("missing expected artifact %q", name)
				}
			}

			recoverable := test.target == 2 && published
			if !recoverable {
				recovery, err := BeginStandaloneRecovery(
					context.Background(), path, opts,
				)
				if recovery != nil {
					_ = recovery.Close()
					t.Fatal("incomplete initialization unexpectedly opened")
				}
				if !errors.Is(err, ErrIncompleteInitialization) {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(
					before, snapshotDiscoveryDirectory(t, path),
				) {
					t.Fatal("opening incomplete initialization changed artifacts")
				}
				assertRecoveryOwnershipReleased(t, path, opts)
				return
			}

			storage := recoverStorageAfterCrash(t, path, opts, nil)
			if len(snapshotDiscoveryDirectory(t, path)) != 4 {
				t.Fatal("redundant publication temporary was not removed")
			}
			command := make([]byte, wal.MinCommandPayloadSize)
			command[0] = 0x44
			if index, err := storage.AppendAndSync(command); err != nil || index != 1 {
				t.Fatalf("index=%d error=%v", index, err)
			}
			if err := storage.Close(); err != nil {
				t.Fatal(err)
			}
			assertCrashAnchorsUnchanged(t, path, before)
			assertRecoveryOwnershipReleased(t, path, opts)
		})
	}
}

func TestStorageCrashProcessHelper(t *testing.T) {
	if os.Getenv(storageCrashEnv) != "1" {
		t.Skip("subprocess helper")
	}
	separator := -1
	for index, argument := range os.Args {
		if argument == "--" {
			separator = index
			break
		}
	}
	if separator < 0 || len(os.Args[separator+1:]) != 4 {
		t.Fatal("expected scenario, path, target, and crash point")
	}
	args := os.Args[separator+1:]
	scenario, path, target, point := args[0], args[1], args[2], args[3]
	switch scenario {
	case "initialize":
		storageCrashInitializationChild(t, path, target, point)
	case "recover":
		storageCrashRecoveryChild(t, path, point, false)
	case "validation-failure":
		storageCrashRecoveryChild(t, path, point, true)
	case "append":
		storageCrashAppendChild(t, path, point)
	default:
		t.Fatalf("unknown crash scenario %q", scenario)
	}
	t.Fatal("child returned without reaching its crash point")
}

func runStorageCrashProcess(
	t *testing.T,
	scenario, path, target, point string,
) {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	command := exec.CommandContext(
		ctx, executable,
		"-test.run=^TestStorageCrashProcessHelper$",
		"-test.timeout=15s",
		"--", scenario, path, target, point,
	)
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, storageCrashEnv+"=") {
			command.Env = append(command.Env, entry)
		}
	}
	command.Env = append(command.Env, storageCrashEnv+"=1")
	output, err := command.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("crash child timed out: %v; output=%s", ctx.Err(), output)
	}
	var exitError *exec.ExitError
	if !errors.As(err, &exitError) ||
		exitError.ExitCode() != storageCrashExitCode {
		t.Fatalf("unexpected child exit: error=%v output=%s", err, output)
	}
	if !strings.Contains(string(output), storageCrashMarker+point+"\n") {
		t.Fatalf("child did not confirm crash point %q: %s", point, output)
	}
}

func stopStorageCrashAt(wanted, reached string) {
	if wanted == reached {
		fmt.Println(storageCrashMarker + reached)
		os.Exit(storageCrashExitCode)
	}
}

func storageCrashOptions(t *testing.T) Options {
	t.Helper()
	opts := initializationOptionsForTest(t)
	opts.SegmentTarget = wal.MinSegmentTarget
	return opts
}

func storageCrashInitializationChild(
	t *testing.T,
	path, target, point string,
) {
	t.Helper()
	opts := storageCrashOptions(t)
	access := initializationAccessForTest()
	nativeCreate := access.create
	nativePublish := access.publish
	nativeOpenWriter := access.openWriter
	temporaryNames := make(map[*filesystem.File]string)

	access.create = func(
		dir *filesystem.Directory,
		name string,
	) (initializationFile, error) {
		file, err := nativeCreate(dir, name)
		if file != nil {
			temporaryNames[file.nativeFile()] = name
		}
		if err == nil && file != nil {
			classification, classifyErr := classifyArtifactName(name)
			if classifyErr != nil {
				return file, classifyErr
			}
			if classification.finalName == target {
				stopStorageCrashAt(point, "temporary-created")
			}
		}
		return file, err
	}
	access.publish = func(
		dir *filesystem.Directory,
		file initializationFile,
		final string,
	) error {
		if final != target || point == "writer-opened" {
			return nativePublish(dir, file, final)
		}
		if point == "publication-complete" {
			if err := nativePublish(dir, file, final); err != nil {
				return err
			}
			stopStorageCrashAt(point, "publication-complete")
			return nil
		}

		// Reproduce intermediate publication states through the coordinator
		// seam. Complete publications above use the real PublishNew method.
		stopStorageCrashAt(point, "temporary-written")
		if err := file.nativeFile().Sync(); err != nil {
			return err
		}
		stopStorageCrashAt(point, "file-synced")

		temporary := temporaryNames[file.nativeFile()]
		if temporary == "" {
			return ErrStorageInvariant
		}
		if err := os.Link(
			filepath.Join(path, temporary),
			filepath.Join(path, final),
		); err != nil {
			return err
		}
		stopStorageCrashAt(point, "linked")
		if err := dir.Sync(); err != nil {
			return err
		}
		stopStorageCrashAt(point, "publication-synced")

		info, err := file.Info()
		if err != nil {
			return err
		}
		if err := dir.RemoveRegular(temporary, info.Identity); err != nil {
			return err
		}
		stopStorageCrashAt(point, "temporary-removed")
		return dir.Sync()
	}
	access.openWriter = func(
		preparation *wal.WriterPreparation,
		dir *filesystem.Directory,
		state wal.WriterState,
	) (storageLog, error) {
		log, err := nativeOpenWriter(preparation, dir, state)
		if err == nil && log != nil {
			stopStorageCrashAt(point, "writer-opened")
		}
		return log, err
	}

	storage, err := initializeStandaloneWith(
		context.Background(), path, opts, access,
	)
	if storage != nil {
		_ = storage.Close()
	}
	t.Fatalf("initialization did not reach %q: %v", point, err)
}
