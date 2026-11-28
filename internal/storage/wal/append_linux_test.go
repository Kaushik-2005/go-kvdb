//go:build linux

package wal

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"

	"go-kvdb/internal/storage/filesystem"
)

func TestAppendPreparedSuccess(t *testing.T) {
	for _, payloadSize := range []int{
		MinCommandPayloadSize, MaxCommandPayloadSize,
	} {
		t.Run(strconv.Itoa(payloadSize), func(t *testing.T) {
			fixture, log := newAppendLogForTest(t)
			command := bytes.Repeat([]byte{0x37}, payloadSize)
			wantCommand := bytes.Clone(command)
			beforeIndex := log.lastIndex
			beforeSize := log.activeSize
			beforeWAL := log.walBytes
			beforeCommands := log.activeCommands
			activeName := log.activeName
			original := log.active
			var trace []string

			log.active = &appendFaultFile{
				writerFile: original,
				write: func(src []byte, offset int64) (int, error) {
					trace = append(trace, "write")
					if offset != int64(beforeSize) ||
						log.lastIndex != beforeIndex ||
						log.activeSize != beforeSize {
						t.Fatal("write used incorrect confirmed state")
					}
					return original.WriteAt(src, offset)
				},
				sync: func() error {
					trace = append(trace, "sync")
					if log.lastIndex != beforeIndex ||
						log.activeSize != beforeSize {
						t.Fatal("bookkeeping advanced before synchronization")
					}
					return original.Sync()
				},
			}

			plan, err := log.prepareAppend(command)
			if err != nil || plan.rotation {
				t.Fatalf("prepare: plan=%v error=%v", plan, err)
			}
			if !reflect.DeepEqual(
				fixture.snapshot, snapshotScannerFiles(t, fixture.path),
			) {
				t.Fatal("preparation modified filesystem contents")
			}
			if fixture.options.Budget.UsedBytes() != MinSegmentTarget ||
				fixture.options.Budget.Outstanding() != 2 {
				t.Fatal("append preparation allocated another payload buffer")
			}

			// Preparation owns its encoded copy.
			clear(command)
			index, err := log.appendPrepared(plan)
			if err != nil || index != beforeIndex+1 {
				t.Fatalf("append: index=%d error=%v", index, err)
			}
			if !reflect.DeepEqual(trace, []string{"write", "sync"}) {
				t.Fatalf("trace=%v", trace)
			}
			recordSize := uint64(RecordHeaderSize + payloadSize)
			if log.activeSize != beforeSize+recordSize ||
				log.walBytes != beforeWAL+recordSize ||
				log.activeCommands != beforeCommands+1 ||
				log.lastIndex != index || log.prepared != nil || log.failed {
				t.Fatal("incorrect confirmed append bookkeeping")
			}

			content, err := os.ReadFile(filepath.Join(fixture.path, activeName))
			if err != nil {
				t.Fatal(err)
			}
			record, err := DecodeRecordView(content[int(beforeSize):])
			if err != nil || record.Index != index ||
				!bytes.Equal(record.Payload, wantCommand) {
				t.Fatalf("stored record=%+v error=%v", record, err)
			}
			if !bytes.Equal(
				content[:int(beforeSize)], fixture.snapshot[activeName],
			) {
				t.Fatal("append changed the earlier active prefix")
			}

			if err := log.Close(); err != nil {
				t.Fatal(err)
			}
			fixture.snapshot = snapshotScannerFiles(t, fixture.path)
			fixture.assertClean(t)
		})
	}
}

func TestPrepareAppendCapacityBeforeIO(t *testing.T) {
	tests := []struct {
		name   string
		change func(*Log)
		size   int
		want   error
	}{
		{"invalid envelope", func(*Log) {}, 0, ErrInvalidEncoding},
		{"WAL capacity", func(log *Log) {
			log.options.MaxWALBytes = log.walBytes
		}, MinCommandPayloadSize, ErrWALSizeLimitExceeded},
		{"index exhaustion", func(log *Log) {
			log.lastIndex = ^uint64(0)
			log.indexExhausted = true
		}, MinCommandPayloadSize, ErrIndexExhausted},
		{"rotation segment capacity", func(log *Log) {
			log.options.SegmentTarget = MinSegmentTarget
			log.options.MaxSegments = log.segmentCount
		}, MaxCommandPayloadSize, ErrSegmentLimitExceeded},
		{"rotation peak directory capacity", func(log *Log) {
			log.options.SegmentTarget = MinSegmentTarget
			log.options.MaxDirectoryEntries = log.directoryEntries + 1
		}, MaxCommandPayloadSize, ErrDirectoryEntryLimitExceeded},
		{"segment number exhaustion", func(log *Log) {
			// Inject a boundary counter without constructing an enormous chain.
			log.options.SegmentTarget = MinSegmentTarget
			log.activeNumber = ^uint64(0)
		}, MaxCommandPayloadSize, ErrSegmentNumberExhausted},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture, log := newAppendLogForTest(t)
			test.change(log)
			log.active = &writerFaultFile{
				writerFile: log.active,
				info: func() (filesystem.FileInfo, error) {
					t.Fatal("capacity rejection performed descriptor inspection")
					return filesystem.FileInfo{}, nil
				},
			}
			log.access.stat = func(string) (filesystem.FileInfo, error) {
				t.Fatal("capacity rejection performed namespace inspection")
				return filesystem.FileInfo{}, nil
			}

			plan, err := log.prepareAppend(make([]byte, test.size))
			if plan != nil {
				t.Fatal("rejected append returned a plan")
			}
			assertAppendFailure(
				t, err, AppendNotStarted, LogUsable, test.want,
			)
			if log.failed || log.prepared != nil {
				t.Fatal("predictable rejection disabled the writer")
			}
			if err := log.Close(); err != nil {
				t.Fatal(err)
			}
			fixture.assertClean(t)
		})
	}
}

func TestPrepareAppendEncodesBeforeRotation(t *testing.T) {
	fixture, log := newAppendLogForTest(t)
	log.options.SegmentTarget = MinSegmentTarget
	command := bytes.Repeat([]byte{0x6A}, MaxCommandPayloadSize)

	plan, err := log.prepareAppend(command)
	if err != nil || !plan.rotation || plan.size != MaxCommandRecordSize {
		t.Fatalf("plan=%v error=%v", plan, err)
	}
	record, err := DecodeRecordView(log.buffers.record[:plan.size])
	if err != nil || record.Index != fixture.state.LastIndex+1 ||
		!bytes.Equal(record.Payload, command) {
		t.Fatalf("encoded record=%+v error=%v", record, err)
	}
	if !reflect.DeepEqual(
		fixture.snapshot, snapshotScannerFiles(t, fixture.path),
	) {
		t.Fatal("rotation preparation modified filesystem contents")
	}

	// Close discards the prepared append. Rotation is implemented next.
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	if plan.owner != nil {
		t.Fatal("close retained prepared ownership")
	}
	fixture.assertClean(t)
}

func TestAppendWriteAndSyncFailures(t *testing.T) {
	injected := errors.New("injected persistence failure")
	tests := []struct {
		name      string
		progress  int
		writeErr  error
		syncErr   error
		want      error
		wantSyncs int
	}{
		{"zero error", 0, injected, nil, injected, 0},
		{"partial error", 10, injected, nil, injected, 0},
		{"full progress with error", MinCommandRecordSize, injected, nil, injected, 0},
		{"zero short write", 0, nil, nil, io.ErrShortWrite, 0},
		{"partial short write", 10, nil, nil, io.ErrShortWrite, 0},
		{"invalid progress", MinCommandRecordSize + 1, nil, nil, ErrWriterInvariant, 0},
		{"sync failure", MinCommandRecordSize, nil, injected, injected, 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture, log := newAppendLogForTest(t)
			beforeIndex, beforeSize, beforeWAL :=
				log.lastIndex, log.activeSize, log.walBytes
			writes, syncs := 0, 0
			log.active = &appendFaultFile{
				writerFile: log.active,
				write: func([]byte, int64) (int, error) {
					writes++
					return test.progress, test.writeErr
				},
				sync: func() error {
					syncs++
					return test.syncErr
				},
			}

			plan, err := log.prepareAppend(make([]byte, MinCommandPayloadSize))
			if err != nil {
				t.Fatal(err)
			}
			index, err := log.appendPrepared(plan)
			if index != 0 {
				t.Fatalf("failed append returned index %d", index)
			}
			assertAppendFailure(
				t, err, AppendMayHavePersisted, LogFailed, test.want,
			)
			if writes != 1 || syncs != test.wantSyncs ||
				log.lastIndex != beforeIndex || log.activeSize != beforeSize ||
				log.walBytes != beforeWAL || !log.failed ||
				log.prepared != nil {
				t.Fatal("incorrect failure ordering or confirmed bookkeeping")
			}

			log.active = &appendFaultFile{
				writerFile: log.active,
				info: func() (filesystem.FileInfo, error) {
					t.Fatal("failed writer inspected its descriptor")
					return filesystem.FileInfo{}, nil
				},
				write: func([]byte, int64) (int, error) {
					t.Fatal("failed writer attempted another write")
					return 0, nil
				},
				sync: func() error {
					t.Fatal("failed writer attempted another sync")
					return nil
				},
			}
			log.access.stat = func(string) (filesystem.FileInfo, error) {
				t.Fatal("failed writer inspected the namespace")
				return filesystem.FileInfo{}, nil
			}
			next, err := log.prepareAppend(make([]byte, MinCommandPayloadSize))
			if next != nil {
				t.Fatal("failed writer returned another plan")
			}
			assertAppendFailure(
				t, err, AppendNotStarted, LogFailed, ErrLogFailed,
			)

			if err := log.Close(); err != nil {
				t.Fatal(err)
			}
			fixture.assertClean(t)
		})
	}
}

func TestAppendDetectsUnexpectedActiveFileState(t *testing.T) {
	fixture, log := newAppendLogForTest(t)
	injected := errors.New("active verification failed")
	log.active = &writerFaultFile{
		writerFile: log.active,
		info: func() (filesystem.FileInfo, error) {
			return filesystem.FileInfo{}, injected
		},
	}
	plan, err := log.prepareAppend(make([]byte, MinCommandPayloadSize))
	if plan != nil {
		t.Fatal("invalid active file returned a plan")
	}
	assertAppendFailure(
		t, err, AppendNotStarted, LogFailed, injected,
	)
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	fixture.assertClean(t)
}

func TestAppendRejectsChangedEncodedBuffer(t *testing.T) {
	fixture, log := newAppendLogForTest(t)
	plan, err := log.prepareAppend(make([]byte, MinCommandPayloadSize))
	if err != nil {
		t.Fatal(err)
	}
	log.buffers.record[4] ^= 1

	index, err := log.appendPrepared(plan)
	if index != 0 {
		t.Fatal("invalid encoded record returned an index")
	}
	assertAppendFailure(
		t, err, AppendNotStarted, LogFailed, ErrWriterInvariant,
	)
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	fixture.assertClean(t)
}

func TestAppendPreparationIsSingleOutstanding(t *testing.T) {
	fixture, log := newAppendLogForTest(t)
	if _, err := log.prepareAppend(make([]byte, MinCommandPayloadSize)); err != nil {
		t.Fatal(err)
	}
	next, err := log.prepareAppend(make([]byte, MinCommandPayloadSize))
	if next != nil {
		t.Fatal("second preparation returned a plan")
	}
	assertAppendFailure(
		t, err, AppendNotStarted, LogFailed, ErrWriterInvariant,
	)
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	fixture.assertClean(t)
}

func TestAppendFailedSyncLeavesReplayableCompleteCommand(t *testing.T) {
	fixture, log := newAppendLogForTest(t)
	original := log.active
	beforeIndex := log.lastIndex
	injected := errors.New("sync failure")
	log.active = &appendFaultFile{
		writerFile: original,
		sync: func() error {
			return injected
		},
	}

	plan, err := log.prepareAppend(make([]byte, MinCommandPayloadSize))
	if err != nil {
		t.Fatal(err)
	}
	index, err := log.appendPrepared(plan)
	if index != 0 {
		t.Fatal("sync failure returned a successful index")
	}
	assertAppendFailure(
		t, err, AppendMayHavePersisted, LogFailed, injected,
	)
	if log.lastIndex != beforeIndex {
		t.Fatal("sync failure advanced the confirmed index")
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	// A complete command can remain observable after failed synchronization.
	// This scan does not establish its durability or expose recovered KV state.
	result, err := ScanStandalone(
		context.Background(), fixture.dir, fixture.names, fixture.opts,
		func(CommandRecordView) error { return nil },
	)
	if err != nil || result.LastIndex() != beforeIndex+1 {
		t.Fatalf("surviving command: result=%v error=%v", result, err)
	}
	fixture.snapshot = snapshotScannerFiles(t, fixture.path)
	fixture.assertClean(t)
}

func TestAppendPartialWriteLeavesTailWithoutRepair(t *testing.T) {
	fixture, log := newAppendLogForTest(t)
	original := log.active
	beforeIndex, beforeSize := log.lastIndex, log.activeSize
	injected := errors.New("partial write failure")

	log.active = &appendFaultFile{
		writerFile: original,
		write: func(src []byte, offset int64) (int, error) {
			n, err := original.WriteAt(src[:RecordHeaderSize+1], offset)
			return n, errors.Join(err, injected)
		},
		sync: func() error {
			t.Fatal("partial write was synchronized")
			return nil
		},
	}
	plan, err := log.prepareAppend(make([]byte, MinCommandPayloadSize))
	if err != nil {
		t.Fatal(err)
	}
	index, err := log.appendPrepared(plan)
	if index != 0 {
		t.Fatal("partial write returned a successful index")
	}
	assertAppendFailure(
		t, err, AppendMayHavePersisted, LogFailed, injected,
	)
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	result, err := ScanStandalone(
		context.Background(), fixture.dir, fixture.names, fixture.opts,
		func(CommandRecordView) error { return nil },
	)
	if err != nil {
		t.Fatal(err)
	}
	tail, ok := result.IncompleteTail()
	if !ok || tail.Kind != TailShortPayload ||
		tail.TruncateOffset != int64(beforeSize) ||
		tail.ObservedSize != int64(beforeSize)+RecordHeaderSize+1 ||
		result.LastIndex() != beforeIndex {
		t.Fatalf("unexpected surviving tail: %+v", tail)
	}
	fixture.snapshot = snapshotScannerFiles(t, fixture.path)
	fixture.assertClean(t)
}

func TestAppendMaximumIndexDoesNotWrap(t *testing.T) {
	fixture, log := newAppendLogForTest(t)

	// Inject a boundary state and mock persistence rather than constructing
	// or writing an artificial MaxUint64-length history.
	log.lastIndex = ^uint64(0) - 1
	log.active = &appendFaultFile{
		writerFile: log.active,
		write: func(src []byte, offset int64) (int, error) {
			return len(src), nil
		},
		sync: func() error { return nil },
	}

	plan, err := log.prepareAppend(make([]byte, MinCommandPayloadSize))
	if err != nil {
		t.Fatal(err)
	}
	index, err := log.appendPrepared(plan)
	if err != nil || index != ^uint64(0) ||
		log.lastIndex != ^uint64(0) || !log.indexExhausted {
		t.Fatalf("maximum append: index=%d error=%v", index, err)
	}
	next, err := log.prepareAppend(make([]byte, MinCommandPayloadSize))
	if next != nil {
		t.Fatal("exhausted index produced another plan")
	}
	assertAppendFailure(
		t, err, AppendNotStarted, LogUsable, ErrIndexExhausted,
	)
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	fixture.assertClean(t)
}

func newAppendLogForTest(t *testing.T) (*writerFixture, *Log) {
	t.Helper()
	fixture := newWriterFixture(t)
	log, err := OpenStandaloneWriter(
		fixture.dir, fixture.state, fixture.options,
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := log.Close(); err != nil {
			t.Errorf("append writer cleanup: %v", err)
		}
	})
	return fixture, log
}

func assertAppendFailure(
	t *testing.T,
	err error,
	persistence PersistenceState,
	health LogHealth,
	cause error,
) {
	t.Helper()
	var appendError *AppendError
	if !errors.As(err, &appendError) ||
		appendError.Persistence != persistence ||
		appendError.Health != health ||
		appendError.Err == nil || !errors.Is(err, cause) {
		t.Fatalf("append error=%v want persistence=%d health=%d cause=%v",
			err, persistence, health, cause)
	}
}

type appendFaultFile struct {
	writerFile
	write func([]byte, int64) (int, error)
	sync  func() error
	info  func() (filesystem.FileInfo, error)
}

func (file *appendFaultFile) WriteAt(src []byte, offset int64) (int, error) {
	if file.write != nil {
		return file.write(src, offset)
	}
	return file.writerFile.WriteAt(src, offset)
}

func (file *appendFaultFile) Sync() error {
	if file.sync != nil {
		return file.sync()
	}
	return file.writerFile.Sync()
}

func (file *appendFaultFile) Info() (filesystem.FileInfo, error) {
	if file.info != nil {
		return file.info()
	}
	return file.writerFile.Info()
}
