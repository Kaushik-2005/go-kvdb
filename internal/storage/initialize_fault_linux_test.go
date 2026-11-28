//go:build linux

package storage

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

func TestInitializationPublicationFailuresPreserveArtifacts(t *testing.T) {
	finals := []string{"IDENTITY", "SEMANTICS", initialSegmentName}
	for targetIndex, target := range finals {
		for stage := filesystem.PublicationSourceValidation; stage <= filesystem.PublicationFinalDirectorySync; stage++ {
			t.Run(target+"/"+strconv.Itoa(int(stage)), func(t *testing.T) {
				path := t.TempDir()
				opts := initializationOptionsForTest(t)
				access := initializationAccessForTest()
				nativeCreate := access.create
				nativePublish := access.publish
				access.create = func(
					dir *filesystem.Directory,
					name string,
				) (initializationFile, error) {
					file, err := nativeCreate(dir, name)
					if file == nil {
						return nil, err
					}
					return &initializationFaultFile{
						initializationFile: file,
						name:               name,
					}, err
				}
				injected := errors.New("publication failure")
				attempts := 0
				var failedTemporary string
				access.publish = func(
					dir *filesystem.Directory,
					file initializationFile,
					final string,
				) error {
					attempts++
					if final != target {
						return nativePublish(dir, file, final)
					}
					failedTemporary = file.(*initializationFaultFile).name
					return simulateInitializationPublication(
						path, dir, file, failedTemporary, final, stage, injected,
					)
				}

				storage, err := initializeStandaloneWith(
					context.Background(), path, opts, access,
				)
				var publication *filesystem.PublicationError
				if storage != nil || !errors.Is(err, injected) ||
					!errors.As(err, &publication) || publication.Stage != stage {
					t.Fatalf("storage=%v error=%v", storage, err)
				}
				if attempts != targetIndex+1 {
					t.Fatalf("publication attempts=%d", attempts)
				}

				snapshot := snapshotDiscoveryDirectory(t, path)
				expectedNames := map[string]bool{"LOCK": true}
				for _, previous := range finals[:targetIndex] {
					expectedNames[previous] = true
				}
				if stage >= filesystem.PublicationFirstDirectorySync {
					expectedNames[target] = true
				}
				if stage != filesystem.PublicationFinalDirectorySync {
					expectedNames[failedTemporary] = true
				}
				if len(snapshot) != len(expectedNames) {
					t.Fatalf("unexpected remaining artifacts: %v", snapshot)
				}
				for name := range snapshot {
					if !expectedNames[name] {
						t.Fatalf("unexpected artifact %q", name)
					}
				}
				assertRecoveryOwnershipReleased(t, path, opts)

				// Reinitialization must preserve even incomplete artifacts.
				repeated, err := InitializeStandalone(
					context.Background(), path, opts,
				)
				if repeated != nil || !errors.Is(err, ErrAlreadyInitialized) {
					t.Fatalf("storage=%v error=%v", repeated, err)
				}
				if !reflect.DeepEqual(snapshot, snapshotDiscoveryDirectory(t, path)) {
					t.Fatal("reinitialization modified failed initialization")
				}

				recovery, err := BeginStandaloneRecovery(
					context.Background(), path, opts,
				)
				recoverable := target == initialSegmentName &&
					stage >= filesystem.PublicationFirstDirectorySync
				if !recoverable {
					if recovery != nil ||
						!errors.Is(err, ErrIncompleteInitialization) {
						t.Fatalf("recovery=%v error=%v", recovery, err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				defer recovery.Close()
				if err := recovery.Scan(context.Background(), func([]byte) error {
					t.Fatal("new segment contained a command")
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				opened, err := recovery.Finish(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				if err := opened.Close(); err != nil {
					t.Fatal(err)
				}
				assertRecoveryOwnershipReleased(t, path, opts)
			})
		}
	}
}

func TestInitializationFileFailuresStopBeforeLaterPublication(t *testing.T) {
	injected := errors.New("initial file failure")
	for _, mode := range []string{"create", "short write", "read", "close"} {
		t.Run(mode, func(t *testing.T) {
			path := t.TempDir()
			opts := initializationOptionsForTest(t)
			access := initializationAccessForTest()
			nativeCreate := access.create
			closes := 0
			access.create = func(
				dir *filesystem.Directory,
				name string,
			) (initializationFile, error) {
				file, err := nativeCreate(dir, name)
				if file == nil {
					return nil, err
				}
				wrapped := &initializationFaultFile{
					initializationFile: file,
					name:               name,
					close: func() error {
						closes++
						err := file.Close()
						if mode == "close" {
							return errors.Join(err, injected)
						}
						return err
					},
				}
				if mode == "create" {
					return wrapped, injected
				}
				if mode == "short write" {
					wrapped.write = func(src []byte, offset int64) (int, error) {
						return file.WriteAt(src[:len(src)/2], offset)
					}
				}
				if mode == "read" {
					wrapped.read = func([]byte, int64) (int, error) {
						return 0, injected
					}
				}
				return wrapped, err
			}

			storage, err := initializeStandaloneWith(
				context.Background(), path, opts, access,
			)
			want := error(injected)
			if mode == "short write" {
				want = io.ErrShortWrite
			}
			if storage != nil || !errors.Is(err, want) || closes != 1 {
				t.Fatalf("storage=%v closes=%d error=%v", storage, closes, err)
			}
			snapshot := snapshotDiscoveryDirectory(t, path)
			if len(snapshot) != 2 {
				t.Fatalf("unexpected artifacts: %v", snapshot)
			}
			if _, exists := snapshot["SEMANTICS"]; exists {
				t.Fatal("initialization continued after failure")
			}
			if mode == "close" {
				if _, exists := snapshot["IDENTITY"]; !exists {
					t.Fatal("published IDENTITY was rolled back")
				}
			}
			assertRecoveryOwnershipReleased(t, path, opts)
		})
	}
}

func TestInitializationRandomnessFailurePrecedesPublication(t *testing.T) {
	injected := errors.New("random source failure")
	for _, mode := range []string{"error", "short", "zero until canceled"} {
		t.Run(mode, func(t *testing.T) {
			path := t.TempDir()
			opts := initializationOptionsForTest(t)
			access := initializationAccessForTest()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			calls := 0
			access.random = func(dst []byte) (int, error) {
				calls++
				clear(dst)
				switch mode {
				case "error":
					return 0, injected
				case "short":
					return len(dst) - 1, nil
				default:
					if calls == 3 {
						cancel()
					}
					return len(dst), nil
				}
			}
			storage, err := initializeStandaloneWith(ctx, path, opts, access)
			want := error(injected)
			if mode == "short" {
				want = io.ErrUnexpectedEOF
			}
			if mode == "zero until canceled" {
				want = context.Canceled
			}
			if storage != nil || !errors.Is(err, want) {
				t.Fatalf("storage=%v error=%v", storage, err)
			}
			if snapshot := snapshotDiscoveryDirectory(t, path); len(snapshot) != 1 {
				t.Fatalf("randomness failure left published artifacts: %v", snapshot)
			}
			assertRecoveryOwnershipReleased(t, path, opts)
		})
	}
}

func TestInitializationWriterFailureLeavesRecoverableDatabase(t *testing.T) {
	for _, cancelAfterOpen := range []bool{false, true} {
		name := "writer constructor failure"
		if cancelAfterOpen {
			name = "cancellation after writer creation"
		}
		t.Run(name, func(t *testing.T) {
			path := t.TempDir()
			opts := initializationOptionsForTest(t)
			access := initializationAccessForTest()
			nativeOpen := access.openWriter
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			injected := errors.New("writer open failure")
			access.openWriter = func(
				preparation *wal.WriterPreparation,
				dir *filesystem.Directory,
				state wal.WriterState,
			) (storageLog, error) {
				if !cancelAfterOpen {
					return nil, injected
				}
				log, err := nativeOpen(preparation, dir, state)
				cancel()
				return log, err
			}

			storage, err := initializeStandaloneWith(ctx, path, opts, access)
			want := error(injected)
			if cancelAfterOpen {
				want = context.Canceled
			}
			if storage != nil || !errors.Is(err, want) {
				t.Fatalf("storage=%v error=%v", storage, err)
			}
			if len(snapshotDiscoveryDirectory(t, path)) != 4 {
				t.Fatal("completed publication was rolled back")
			}
			assertRecoveryOwnershipReleased(t, path, opts)

			recovery, err := BeginStandaloneRecovery(context.Background(), path, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer recovery.Close()
			if err := recovery.Scan(context.Background(), func([]byte) error {
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			opened, err := recovery.Finish(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if err := opened.Close(); err != nil {
				t.Fatal(err)
			}
			assertRecoveryOwnershipReleased(t, path, opts)
		})
	}
}

type initializationFaultFile struct {
	initializationFile
	name  string
	write func([]byte, int64) (int, error)
	read  func([]byte, int64) (int, error)
	close func() error
}

func (f *initializationFaultFile) WriteAt(src []byte, offset int64) (int, error) {
	if f.write != nil {
		return f.write(src, offset)
	}
	return f.initializationFile.WriteAt(src, offset)
}

func (f *initializationFaultFile) ReadAt(dst []byte, offset int64) (int, error) {
	if f.read != nil {
		return f.read(dst, offset)
	}
	return f.initializationFile.ReadAt(dst, offset)
}

func (f *initializationFaultFile) Close() error {
	if f.close != nil {
		return f.close()
	}
	return f.initializationFile.Close()
}

// Model publication interruption states at the coordinator boundary.
// The filesystem package separately tests the actual PublishNew primitive.
func simulateInitializationPublication(
	path string,
	dir *filesystem.Directory,
	file initializationFile,
	temporary, final string,
	fail filesystem.PublicationStage,
	cause error,
) error {
	steps := []struct {
		stage filesystem.PublicationStage
		run   func() error
	}{
		{
			filesystem.PublicationSourceValidation,
			func() error { return nil },
		},
		{
			filesystem.PublicationFileSync,
			file.nativeFile().Sync,
		},
		{
			filesystem.PublicationLink,
			func() error {
				return os.Link(
					filepath.Join(path, temporary),
					filepath.Join(path, final),
				)
			},
		},
		{
			filesystem.PublicationFirstDirectorySync,
			dir.Sync,
		},
		{
			filesystem.PublicationTempRemoval,
			func() error {
				info, err := file.Info()
				if err != nil {
					return err
				}
				return dir.RemoveRegular(temporary, info.Identity)
			},
		},
		{
			filesystem.PublicationFinalDirectorySync,
			dir.Sync,
		},
	}
	for _, step := range steps {
		if step.stage == fail {
			return &filesystem.PublicationError{Stage: fail, Err: cause}
		}
		if err := step.run(); err != nil {
			return &filesystem.PublicationError{Stage: step.stage, Err: err}
		}
	}
	return nil
}
