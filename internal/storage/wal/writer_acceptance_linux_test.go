//go:build linux

package wal

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"go-kvdb/internal/storage/filesystem"
)

func TestWriterExactRotationCapacityReservation(t *testing.T) {
	for _, exact := range []bool{false, true} {
		name := "one byte short"
		if exact {
			name = "exact"
		}
		t.Run(name, func(t *testing.T) {
			fixture := newWriterFixture(t)
			var existingBytes uint64
			for _, segment := range fixture.state.Segments {
				existingBytes += uint64(segment.ValidatedEnd)
			}

			fixture.options.SegmentTarget = MinSegmentTarget
			fixture.options.MaxSegments = uint64(len(fixture.state.Segments)) + 1
			fixture.options.MaxDirectoryEntries = fixture.state.DirectoryEntries + 2
			fixture.options.MaxTemporaryArtifacts = 1
			fixture.options.MaxWALBytes =
				existingBytes + SegmentPrefixSize + MaxCommandRecordSize
			if !exact {
				fixture.options.MaxWALBytes--
			}
			log := openRotationWriterForTest(t, fixture)

			if !exact {
				log.active = &writerFaultFile{
					writerFile: log.active,
					info: func() (filesystem.FileInfo, error) {
						t.Fatal("capacity rejection inspected the active descriptor")
						return filesystem.FileInfo{}, nil
					},
				}
				log.access.stat = func(string) (filesystem.FileInfo, error) {
					t.Fatal("capacity rejection inspected the namespace")
					return filesystem.FileInfo{}, nil
				}
				log.access.create = func(string) (writerFile, error) {
					t.Fatal("capacity rejection created a successor")
					return nil, nil
				}
			}

			index, err := log.AppendAndSync(make([]byte, MaxCommandPayloadSize))
			if !exact {
				if index != 0 {
					t.Fatal("capacity rejection returned an index")
				}
				assertAppendFailure(
					t, err, AppendNotStarted, LogUsable, ErrWALSizeLimitExceeded,
				)
				if log.failed {
					t.Fatal("predictable exhaustion failed the writer")
				}
				if err := log.Close(); err != nil {
					t.Fatal(err)
				}
				fixture.assertClean(t)
				return
			}

			if err != nil || index != fixture.state.LastIndex+1 ||
				log.walBytes != fixture.options.MaxWALBytes ||
				log.segmentCount != fixture.options.MaxSegments ||
				log.directoryEntries != fixture.state.DirectoryEntries+1 {
				t.Fatalf("exact capacity: index=%d error=%v", index, err)
			}
			assertOriginalWriterFiles(t, fixture)
			if err := log.Close(); err != nil {
				t.Fatal(err)
			}
			fixture.snapshot = snapshotScannerFiles(t, fixture.path)
			fixture.assertClean(t)
		})
	}
}

func TestWriterRejectsReplacedPublishedActiveFile(t *testing.T) {
	fixture, log := newAppendLogForTest(t)
	oldInfo, err := log.active.Info()
	if err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(fixture.path, log.activeName)
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	// The writer still holds the old inode open, preventing its immediate
	// reuse while we simulate replacement of the published directory entry.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, content, 0600); err != nil {
		t.Fatal(err)
	}
	replacement, err := fixture.dir.StatRegular(log.activeName)
	if err != nil {
		t.Fatal(err)
	}
	if replacement.Identity.Same(oldInfo.Identity) {
		t.Fatal("fixture did not replace the file identity")
	}

	index, err := log.AppendAndSync(make([]byte, MinCommandPayloadSize))
	if index != 0 {
		t.Fatal("replaced active file returned a successful index")
	}
	assertAppendFailure(
		t, err, AppendNotStarted, LogFailed, ErrSegmentChanged,
	)
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	after, err := fixture.dir.StatRegular(log.activeName)
	if err != nil || !after.Identity.Same(replacement.Identity) {
		t.Fatalf("writer changed the replacement entry: %v", err)
	}
	fixture.assertClean(t)
}

func TestWriterRotatesOversizedRecoveredActiveOnNextCommand(t *testing.T) {
	body := scanSegmentBytes(t, 1, 1)
	body = append(body, recordBytesForTest(t, Record{
		Type:    RecordCommand,
		Index:   1,
		Payload: make([]byte, MaxCommandPayloadSize),
	})...)
	body = append(body, scanCommandBytes(t, 2)...)

	fixture := newWriterFixture(t, body)
	fixture.options.SegmentTarget = MinSegmentTarget
	log := openRotationWriterForTest(t, fixture)
	if log.activeSize <= fixture.options.SegmentTarget {
		t.Fatal("fixture does not have an oversized active segment")
	}

	index, err := log.AppendAndSync(make([]byte, MinCommandPayloadSize))
	if err != nil || index != 3 || log.activeNumber != 2 ||
		log.activeSize != SegmentPrefixSize+MinCommandRecordSize {
		t.Fatalf("index=%d error=%v", index, err)
	}
	assertOriginalWriterFiles(t, fixture)
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	state := writerHandoffForKnownFixture(t, fixture.dir, fixture.options)
	if state.LastIndex != 3 || len(state.Segments) != 2 ||
		state.Segments[1].FirstCommandIndex != 3 {
		t.Fatalf("incorrect historical-segment continuation: %+v", state)
	}
	fixture.snapshot = snapshotScannerFiles(t, fixture.path)
	fixture.assertClean(t)
}

func TestWriterMaximumSegmentNumberPermitsFittingAppend(t *testing.T) {
	fixture := newWriterFixture(t)
	fixture.options.SegmentTarget = MinSegmentTarget
	log := openRotationWriterForTest(t, fixture)

	// Boundary-counter unit test; this does not construct a maximum-length
	// physical segment chain.
	log.activeNumber = ^uint64(0)

	index, err := log.AppendAndSync(make([]byte, MinCommandPayloadSize))
	if err != nil || index != fixture.state.LastIndex+1 ||
		log.activeNumber != ^uint64(0) {
		t.Fatalf("fitting append: index=%d error=%v", index, err)
	}
	before := snapshotScannerFiles(t, fixture.path)

	next, err := log.AppendAndSync(make([]byte, MaxCommandPayloadSize))
	if next != 0 || log.lastIndex != index || log.failed {
		t.Fatal("segment exhaustion changed command history or writer health")
	}
	assertAppendFailure(
		t, err, AppendNotStarted, LogUsable, ErrSegmentNumberExhausted,
	)
	if !reflect.DeepEqual(before, snapshotScannerFiles(t, fixture.path)) {
		t.Fatal("exhausted rotation changed filesystem contents")
	}

	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	fixture.snapshot = before
	fixture.assertClean(t)
}

func TestWriterPostPublicationFailureClosesBothHandles(t *testing.T) {
	fixture, log := newAppendLogForTest(t)
	log.options.SegmentTarget = MinSegmentTarget

	primary := errors.New("published successor verification failed")
	oldCloseFailure := errors.New("predecessor close failure")
	newCloseFailure := errors.New("successor close failure")
	oldCloses, newCloses := 0, 0

	previous := log.active
	log.active = &writerFaultFile{
		writerFile: previous,
		close: func() error {
			oldCloses++
			return errors.Join(previous.Close(), oldCloseFailure)
		},
	}

	create := log.access.create
	publish := log.access.publish
	stat := log.access.stat
	published := false
	var finalName string

	log.access.create = func(name string) (writerFile, error) {
		file, err := create(name)
		if err != nil {
			return nil, err
		}
		return &writerFaultFile{
			writerFile: file,
			close: func() error {
				newCloses++
				return errors.Join(file.Close(), newCloseFailure)
			},
		}, nil
	}
	log.access.publish = func(file writerFile, name string) error {
		if err := publish(file, name); err != nil {
			return err
		}
		finalName = name
		published = true
		return nil
	}
	log.access.stat = func(name string) (filesystem.FileInfo, error) {
		if published && name == finalName {
			return filesystem.FileInfo{}, primary
		}
		return stat(name)
	}

	index, err := log.AppendAndSync(make([]byte, MaxCommandPayloadSize))
	if index != 0 || !published || log.predecessor == nil ||
		log.active == nil || log.rotationFile != nil {
		t.Fatal("post-publication failure lost handle ownership")
	}
	assertAppendFailure(t, err, AppendNotStarted, LogFailed, primary)
	if !errors.Is(err, ErrSegmentChanged) {
		t.Fatal("published-name verification cause was lost")
	}
	if err := fixture.dir.Close(); !errors.Is(err, filesystem.ErrOpenFiles) {
		t.Fatalf("directory released ownership with live WAL handles: %v", err)
	}

	log.access.stat = func(string) (filesystem.FileInfo, error) {
		t.Fatal("failed writer performed another namespace inspection")
		return filesystem.FileInfo{}, nil
	}
	log.active = &writerFaultFile{
		writerFile: log.active,
		info: func() (filesystem.FileInfo, error) {
			t.Fatal("failed writer performed another descriptor inspection")
			return filesystem.FileInfo{}, nil
		},
	}
	if index, err := log.AppendAndSync(make([]byte, MinCommandPayloadSize)); index != 0 {
		t.Fatal("failed writer returned another index")
	} else {
		assertAppendFailure(t, err, AppendNotStarted, LogFailed, ErrLogFailed)
	}

	closeErr := log.Close()
	if !errors.Is(closeErr, oldCloseFailure) ||
		!errors.Is(closeErr, newCloseFailure) ||
		oldCloses != 1 || newCloses != 1 {
		t.Fatalf("cleanup error=%v old closes=%d new closes=%d",
			closeErr, oldCloses, newCloses)
	}
	if err := log.Close(); err != nil || oldCloses != 1 || newCloses != 1 {
		t.Fatal("repeated cleanup retried descriptor closure")
	}

	info, err := fixture.dir.StatRegular(finalName)
	if err != nil || info.Size != SegmentPrefixSize {
		t.Fatalf("published successor was changed or removed: %v", err)
	}
	assertOriginalWriterFiles(t, fixture)
	fixture.snapshot = snapshotScannerFiles(t, fixture.path)
	fixture.assertClean(t)
}

func TestWriterCrashAfterCommandSyncBeforeReturn(t *testing.T) {
	fixture := newWriterFixture(t)
	if err := fixture.dir.Close(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	command := exec.CommandContext(
		ctx, os.Args[0],
		"-test.run=^TestWriterCommandSyncCrashHelper$",
		"--", fixture.path,
	)
	command.Env = append(os.Environ(), "GOKVDB_APPEND_SYNC_CRASH=1")
	output, err := command.CombinedOutput()
	var exitError *exec.ExitError
	if !errors.As(err, &exitError) || exitError.ExitCode() != 77 {
		t.Fatalf("helper error=%v output=%s", err, output)
	}

	directory, err := filesystem.AcquireDirectory(fixture.path)
	if err != nil {
		t.Fatal(err)
	}
	fixture.dir = directory
	t.Cleanup(func() {
		if err := directory.Close(); err != nil {
			t.Error(err)
		}
	})

	state := writerHandoffForKnownFixture(t, directory, fixture.options)
	if state.LastIndex != fixture.state.LastIndex+1 {
		t.Fatalf("synchronized command missing after restart: %+v", state)
	}
	reopened, err := OpenStandaloneWriter(directory, state, fixture.options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reopened.Close(); err != nil {
			t.Error(err)
		}
	})

	index, err := reopened.AppendAndSync(make([]byte, MinCommandPayloadSize))
	if err != nil || index != state.LastIndex+1 {
		t.Fatalf("append after restart: index=%d error=%v", index, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	// Earlier WAL bytes remain intact; metadata remains immutable.
	for name, before := range fixture.snapshot {
		after, err := os.ReadFile(filepath.Join(fixture.path, name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParseSegmentName(name); err == nil {
			if !bytes.HasPrefix(after, before) {
				t.Fatalf("earlier WAL bytes changed in %q", name)
			}
		} else if !bytes.Equal(before, after) {
			t.Fatalf("metadata changed in %q", name)
		}
	}

	final := writerHandoffForKnownFixture(t, directory, fixture.options)
	if final.LastIndex != index {
		t.Fatal("reopened writer produced inconsistent history")
	}
	fixture.snapshot = snapshotScannerFiles(t, fixture.path)
	fixture.assertClean(t)
}

func TestWriterCommandSyncCrashHelper(t *testing.T) {
	if os.Getenv("GOKVDB_APPEND_SYNC_CRASH") != "1" {
		t.Skip("subprocess helper")
	}
	path := os.Args[len(os.Args)-1]
	directory, err := filesystem.AcquireDirectory(path)
	if err != nil {
		t.Fatal(err)
	}

	budget := writerBudgetForTest(t, 272*1024*1024, 262144)
	opts := writerOptionsForTest(budget)
	state := writerHandoffForKnownFixture(t, directory, opts)
	log, err := OpenStandaloneWriter(directory, state, opts)
	if err != nil {
		t.Fatal(err)
	}
	active := log.active
	log.active = &appendFaultFile{
		writerFile: active,
		sync: func() error {
			if err := active.Sync(); err != nil {
				return err
			}
			// Terminate before confirmed bookkeeping and the return value.
			os.Exit(77)
			return nil
		},
	}

	_, err = log.AppendAndSync(make([]byte, MinCommandPayloadSize))
	t.Fatalf("helper did not exit after command synchronization: %v", err)
}
