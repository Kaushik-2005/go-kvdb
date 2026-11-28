//go:build linux

package wal

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"go-kvdb/internal/storage/filesystem"
)

func TestAppendAndSyncRotationOrdering(t *testing.T) {
	// The successor number is 2 while its first command index is 4.
	fixture := newWriterFixture(t, scanSegmentBytes(t, 1, 1, 1, 2, 3))
	fixture.options.SegmentTarget = MinSegmentTarget
	log := openRotationWriterForTest(t, fixture)

	command := bytes.Repeat([]byte{0xC3}, MaxCommandPayloadSize)
	var trace []string
	previousClosed := false
	previous := log.active

	log.active = &writerFaultFile{
		writerFile: &appendFaultFile{
			writerFile: previous,
			sync: func() error {
				trace = append(trace, "seal-sync")
				return previous.Sync()
			},
			write: func([]byte, int64) (int, error) {
				t.Fatal("rotation appended to predecessor")
				return 0, nil
			},
		},
		close: func() error {
			trace = append(trace, "predecessor-close")
			err := previous.Close()
			previousClosed = err == nil
			return err
		},
	}

	create := log.access.create
	publish := log.access.publish
	log.access.random = func(dst []byte) (int, error) {
		trace = append(trace, "random")
		for index := range dst {
			dst[index] = byte(index + 1)
		}
		return len(dst), nil
	}
	log.access.create = func(name string) (writerFile, error) {
		trace = append(trace, "create")
		assertRotationTempName(t, name, 2)

		encoded, err := DecodeRecordView(
			log.buffers.record[:MaxCommandRecordSize],
		)
		if err != nil || encoded.Index != 4 ||
			!bytes.Equal(encoded.Payload, command) {
			t.Fatal("waiting command was not encoded before successor creation")
		}

		file, err := create(name)
		if err != nil {
			return nil, err
		}
		return &appendFaultFile{
			writerFile: file,
			write: func(src []byte, offset int64) (int, error) {
				if offset == 0 {
					trace = append(trace, "prefix-write")
					if len(src) != SegmentPrefixSize {
						t.Fatal("incorrect prefix length")
					}
				} else {
					trace = append(trace, "command-write")
					if !previousClosed || offset != SegmentPrefixSize {
						t.Fatal("command write preceded successful predecessor closure")
					}
				}
				return file.WriteAt(src, offset)
			},
			sync: func() error {
				trace = append(trace, "command-sync")
				return file.Sync()
			},
		}, nil
	}
	log.access.publish = func(file writerFile, name string) error {
		trace = append(trace, "publish")
		return publish(file, name)
	}

	index, err := log.AppendAndSync(command)
	if err != nil || index != 4 {
		t.Fatalf("index=%d error=%v", index, err)
	}
	wantTrace := []string{
		"seal-sync", "random", "create", "prefix-write",
		"publish", "predecessor-close", "command-write", "command-sync",
	}
	if !reflect.DeepEqual(trace, wantTrace) {
		t.Fatalf("trace=%v want=%v", trace, wantTrace)
	}
	if log.activeNumber != 2 || log.activeSize != MinSegmentTarget ||
		log.activeCommands != 1 || log.lastIndex != 4 ||
		log.segmentCount != 2 || log.rotationFile != nil ||
		log.predecessor != nil {
		t.Fatal("incorrect post-rotation bookkeeping")
	}

	content, err := os.ReadFile(filepath.Join(fixture.path, log.activeName))
	if err != nil {
		t.Fatal(err)
	}
	record, err := DecodeRecordView(content[FileHeaderSize:SegmentPrefixSize])
	if err != nil {
		t.Fatal(err)
	}
	descriptor, err := DecodeSegmentDescriptorPayload(record.Payload)
	if err != nil || descriptor.SegmentNumber != 2 ||
		descriptor.FirstCommandIndex != 4 ||
		descriptor.DatabaseID != fixture.state.DatabaseID {
		t.Fatalf("descriptor=%+v error=%v", descriptor, err)
	}
	assertOriginalWriterFiles(t, fixture)

	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	fixture.snapshot = snapshotScannerFiles(t, fixture.path)
	fixture.assertClean(t)
}

func TestAppendAndSyncRotationBoundaries(t *testing.T) {
	for _, extra := range []int{0, 1} {
		fixture, log := newAppendLogForTest(t)
		log.options.SegmentTarget = MinSegmentTarget

		beforeNumber := log.activeNumber
		payloadSize := int(MinSegmentTarget-log.activeSize) -
			RecordHeaderSize + extra
		index, err := log.AppendAndSync(make([]byte, payloadSize))
		if err != nil || index != fixture.state.LastIndex+1 {
			t.Fatalf("extra=%d index=%d error=%v", extra, index, err)
		}
		if extra == 0 {
			if log.activeNumber != beforeNumber ||
				log.activeSize != MinSegmentTarget {
				t.Fatal("exact fit rotated or used an incorrect offset")
			}
		} else if log.activeNumber != beforeNumber+1 {
			t.Fatal("one-byte overflow did not rotate")
		}

		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
		fixture.snapshot = snapshotScannerFiles(t, fixture.path)
		fixture.assertClean(t)
	}
}

func TestAppendAndSyncEmptySegmentAndFullShutdown(t *testing.T) {
	fixture := newWriterFixture(t, scanSegmentBytes(t, 1, 1))
	fixture.options.SegmentTarget = MinSegmentTarget
	log := openRotationWriterForTest(t, fixture)

	index, err := log.AppendAndSync(make([]byte, MaxCommandPayloadSize))
	if err != nil || index != 1 || log.activeNumber != 1 ||
		log.activeSize != MinSegmentTarget {
		t.Fatalf("index=%d error=%v", index, err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err := fixture.dir.ReadEntries(128)
	if err != nil || len(entries) != 4 {
		t.Fatalf("shutdown created a successor: entries=%v error=%v", entries, err)
	}
	fixture.snapshot = snapshotScannerFiles(t, fixture.path)
	fixture.assertClean(t)
}

func TestAppendAndSyncRotationPreparationFailures(t *testing.T) {
	for _, mode := range []string{
		"seal-sync", "random", "create", "create-with-handle",
		"prefix-short", "prefix-error", "predecessor-close",
	} {
		t.Run(mode, func(t *testing.T) {
			fixture, log := newAppendLogForTest(t)
			log.options.SegmentTarget = MinSegmentTarget
			beforeIndex := log.lastIndex
			injected := errors.New("injected rotation failure")
			want := error(injected)

			if mode == "seal-sync" {
				log.active = &appendFaultFile{
					writerFile: log.active,
					sync:       func() error { return injected },
				}
			}
			if mode == "predecessor-close" {
				previous := log.active
				log.active = &writerFaultFile{
					writerFile: previous,
					close: func() error {
						return errors.Join(previous.Close(), injected)
					},
				}
			}

			create := log.access.create
			log.access.random = func(dst []byte) (int, error) {
				if mode == "random" {
					return 0, injected
				}
				clear(dst)
				return len(dst), nil
			}
			log.access.create = func(name string) (writerFile, error) {
				if mode == "create" {
					return nil, injected
				}
				file, err := create(name)
				if err != nil {
					return nil, err
				}
				if mode == "create-with-handle" {
					return file, injected
				}
				if mode == "prefix-short" || mode == "prefix-error" {
					return &appendFaultFile{
						writerFile: file,
						write: func([]byte, int64) (int, error) {
							if mode == "prefix-short" {
								return 10, nil
							}
							return SegmentPrefixSize, injected
						},
					}, nil
				}
				return file, nil
			}
			if mode == "prefix-short" {
				want = io.ErrShortWrite
			}

			index, err := log.AppendAndSync(make([]byte, MaxCommandPayloadSize))
			if index != 0 || log.lastIndex != beforeIndex {
				t.Fatal("rotation failure consumed a command index")
			}
			assertAppendFailure(t, err, AppendNotStarted, LogFailed, want)

			if mode == "predecessor-close" &&
				(log.activeNumber != 3 || log.activeSize != SegmentPrefixSize ||
					log.segmentCount != 3) {
				t.Fatal("published successor was not retained after close failure")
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

func TestAppendAndSyncPublicationFailures(t *testing.T) {
	for _, stage := range []filesystem.PublicationStage{
		filesystem.PublicationSourceValidation,
		filesystem.PublicationFileSync,
		filesystem.PublicationLink,
		filesystem.PublicationFirstDirectorySync,
		filesystem.PublicationTempRemoval,
		filesystem.PublicationFinalDirectorySync,
	} {
		fixture, log := newAppendLogForTest(t)
		log.options.SegmentTarget = MinSegmentTarget
		injected := errors.New("injected publication failure")
		create := log.access.create
		publish := log.access.publish
		var temporaryName, finalName string
		publications := 0

		log.access.create = func(name string) (writerFile, error) {
			temporaryName = name
			return create(name)
		}
		log.access.publish = func(file writerFile, name string) error {
			publications++
			finalName = name

			// Model permitted visible states at the consuming boundary.
			// Exact filesystem-stage ordering has separate filesystem tests.
			if stage == filesystem.PublicationFinalDirectorySync {
				if err := publish(file, name); err != nil {
					t.Fatal(err)
				}
			} else {
				if stage >= filesystem.PublicationLink {
					if err := file.Sync(); err != nil {
						t.Fatal(err)
					}
				}
				if stage >= filesystem.PublicationFirstDirectorySync {
					if err := os.Link(
						filepath.Join(fixture.path, temporaryName),
						filepath.Join(fixture.path, name),
					); err != nil {
						t.Fatal(err)
					}
				}
				if stage == filesystem.PublicationTempRemoval {
					if err := fixture.dir.Sync(); err != nil {
						t.Fatal(err)
					}
				}
			}
			return &filesystem.PublicationError{Stage: stage, Err: injected}
		}

		index, err := log.AppendAndSync(make([]byte, MaxCommandPayloadSize))
		if index != 0 {
			t.Fatal("publication failure returned a command index")
		}
		assertAppendFailure(t, err, AppendNotStarted, LogFailed, injected)
		var publicationError *filesystem.PublicationError
		if !errors.As(err, &publicationError) || publicationError.Stage != stage {
			t.Fatalf("publication stage lost: %v", err)
		}

		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
		tempExists := stage != filesystem.PublicationFinalDirectorySync
		finalExists := stage >= filesystem.PublicationFirstDirectorySync
		assertPathExists(t, filepath.Join(fixture.path, temporaryName), tempExists)
		assertPathExists(t, filepath.Join(fixture.path, finalName), finalExists)
		if tempExists && finalExists {
			tempInfo, err := os.Stat(filepath.Join(fixture.path, temporaryName))
			if err != nil {
				t.Fatal(err)
			}
			finalInfo, err := os.Stat(filepath.Join(fixture.path, finalName))
			if err != nil {
				t.Fatal(err)
			}
			if !os.SameFile(tempInfo, finalInfo) {
				t.Fatal("publication names do not share an inode")
			}
		}
		if publications != 1 {
			t.Fatal("publication was retried")
		}
		assertOriginalWriterFiles(t, fixture)
		fixture.snapshot = snapshotScannerFiles(t, fixture.path)
		fixture.assertClean(t)
	}
}

func TestAppendAndSyncCommandFailureAfterRotation(t *testing.T) {
	for _, mode := range []string{"write", "sync"} {
		t.Run(mode, func(t *testing.T) {
			fixture, log := newAppendLogForTest(t)
			log.options.SegmentTarget = MinSegmentTarget
			beforeIndex := log.lastIndex
			injected := errors.New("successor command failure")
			create := log.access.create

			log.access.create = func(name string) (writerFile, error) {
				file, err := create(name)
				if err != nil {
					return nil, err
				}
				return &appendFaultFile{
					writerFile: file,
					write: func(src []byte, offset int64) (int, error) {
						if offset == SegmentPrefixSize && mode == "write" {
							return 0, injected
						}
						return file.WriteAt(src, offset)
					},
					sync: func() error {
						if mode == "sync" {
							return injected
						}
						return file.Sync()
					},
				}, nil
			}

			index, err := log.AppendAndSync(make([]byte, MaxCommandPayloadSize))
			if index != 0 || log.lastIndex != beforeIndex ||
				log.activeNumber != 3 || log.activeSize != SegmentPrefixSize {
				t.Fatal("incorrect failed successor-command bookkeeping")
			}
			assertAppendFailure(
				t, err, AppendMayHavePersisted, LogFailed, injected,
			)
			if err := log.Close(); err != nil {
				t.Fatal(err)
			}
			assertOriginalWriterFiles(t, fixture)
			fixture.snapshot = snapshotScannerFiles(t, fixture.path)
			fixture.assertClean(t)
		})
	}
}

func TestRotationRetainsFailedTemporaryHandleForCleanup(t *testing.T) {
	fixture, log := newAppendLogForTest(t)
	log.options.SegmentTarget = MinSegmentTarget
	create := log.access.create
	publicationFailure := errors.New("publication failed")
	closeFailure := errors.New("temporary close failed")
	closes := 0

	log.access.create = func(name string) (writerFile, error) {
		file, err := create(name)
		if err != nil {
			return nil, err
		}
		return &writerFaultFile{
			writerFile: file,
			close: func() error {
				closes++
				return errors.Join(file.Close(), closeFailure)
			},
		}, nil
	}
	log.access.publish = func(writerFile, string) error {
		return publicationFailure
	}

	index, err := log.AppendAndSync(make([]byte, MaxCommandPayloadSize))
	if index != 0 {
		t.Fatal("failed publication returned an index")
	}
	assertAppendFailure(
		t, err, AppendNotStarted, LogFailed, publicationFailure,
	)
	if err := log.Close(); !errors.Is(err, closeFailure) {
		t.Fatalf("temporary close failure lost: %v", err)
	}
	if err := log.Close(); err != nil || closes != 1 {
		t.Fatalf("repeated close: error=%v calls=%d", err, closes)
	}
	fixture.snapshot = snapshotScannerFiles(t, fixture.path)
	fixture.assertClean(t)
}

func TestWriterReopenAfterRotation(t *testing.T) {
	fixture := newWriterFixture(t, scanSegmentBytes(t, 1, 1, 1, 2, 3))
	fixture.options.SegmentTarget = MinSegmentTarget
	log := openRotationWriterForTest(t, fixture)

	if index, err := log.AppendAndSync(make([]byte, MaxCommandPayloadSize)); err != nil || index != 4 {
		t.Fatalf("first append: index=%d error=%v", index, err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fixture.dir.Close(); err != nil {
		t.Fatal(err)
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
	reopened, err := OpenStandaloneWriter(directory, state, fixture.options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reopened.Close(); err != nil {
			t.Error(err)
		}
	})
	if index, err := reopened.AppendAndSync(make([]byte, MinCommandPayloadSize)); err != nil || index != 5 || reopened.activeNumber != 3 {
		t.Fatalf("reopened append: index=%d error=%v", index, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	final := writerHandoffForKnownFixture(t, directory, fixture.options)
	if final.LastIndex != 5 || len(final.Segments) != 3 {
		t.Fatal("reopened history lost segment or command ordering")
	}
	fixture.snapshot = snapshotScannerFiles(t, fixture.path)
	fixture.assertClean(t)
}

func openRotationWriterForTest(t *testing.T, fixture *writerFixture) *Log {
	t.Helper()
	log, err := OpenStandaloneWriter(
		fixture.dir, fixture.state, fixture.options,
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := log.Close(); err != nil {
			t.Error(err)
		}
	})
	return log
}

func assertOriginalWriterFiles(t *testing.T, fixture *writerFixture) {
	t.Helper()
	for name, before := range fixture.snapshot {
		after, err := os.ReadFile(filepath.Join(fixture.path, name))
		if err != nil || !bytes.Equal(before, after) {
			t.Fatalf("rotation changed original file %q: %v", name, err)
		}
	}
}

func assertPathExists(t *testing.T, path string, want bool) {
	t.Helper()
	_, err := os.Lstat(path)
	if want && err != nil {
		t.Fatal(err)
	}
	if !want && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("path %q unexpectedly exists or failed inspection: %v", path, err)
	}
}

func assertRotationTempName(t *testing.T, name string, number uint64) {
	t.Helper()
	var final [SegmentNameSize]byte
	if _, err := FormatSegmentName(final[:], number); err != nil {
		t.Fatal(err)
	}
	prefix := ".segment-" + string(final[:20]) + "-"
	if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ".tmp") ||
		len(name) != len(prefix)+32+4 {
		t.Fatalf("noncanonical temporary name %q", name)
	}
	token := name[len(prefix) : len(prefix)+32]
	decoded, err := hex.DecodeString(token)
	if err != nil || len(decoded) != 16 || strings.ToLower(token) != token {
		t.Fatalf("invalid temporary token %q", token)
	}
}

// Test-only handoff for fixtures with known metadata and opaque WAL history.
// This does not replace the future database-wide recovery coordinator.
func writerHandoffForKnownFixture(
	t *testing.T,
	directory *filesystem.Directory,
	opts WriterOptions,
) WriterState {
	t.Helper()
	entries, err := directory.ReadEntries(opts.MaxDirectoryEntries)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, name := range entries {
		if name == "LOCK" || name == "IDENTITY" || name == "SEMANTICS" {
			continue
		}
		if _, err := ParseSegmentName(name); err != nil {
			t.Fatalf("fixture has an unresolved artifact %q", name)
		}
		names = append(names, name)
	}

	result, err := ScanStandalone(
		context.Background(), directory, names,
		ScanOptions{
			DatabaseID:  scanDatabaseID(),
			MaxSegments: opts.MaxSegments,
			MaxWALBytes: opts.MaxWALBytes,
			Budget:      opts.Budget,
		},
		func(CommandRecordView) error { return nil },
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := result.IncompleteTail(); exists {
		t.Fatal("fixture requires a repair before writer handoff")
	}

	state := WriterState{
		DatabaseID:       scanDatabaseID(),
		LastIndex:        result.LastIndex(),
		DirectoryEntries: uint64(len(entries)),
	}
	for position := 0; position < result.SegmentCount(); position++ {
		segment, err := result.Segment(position)
		if err != nil {
			t.Fatal(err)
		}
		state.Segments = append(state.Segments, segment)
	}
	for _, name := range entries {
		if name == "LOCK" {
			continue
		}
		file, err := directory.OpenRegular(name, filesystem.AccessReadOnly)
		if err != nil {
			t.Fatal(err)
		}
		syncErr := file.Sync()
		closeErr := file.Close()
		if err := errors.Join(syncErr, closeErr); err != nil {
			t.Fatal(err)
		}
	}
	if err := directory.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := directory.Sync(); err != nil {
		t.Fatal(err)
	}
	return state
}
