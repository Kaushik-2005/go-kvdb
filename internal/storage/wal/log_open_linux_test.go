//go:build linux

package wal

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"go-kvdb/internal/storage/filesystem"
)

func TestOpenStandaloneWriterAndClose(t *testing.T) {
	fixture := newWriterFixture(t)
	log, err := OpenStandaloneWriter(
		fixture.dir, fixture.state, fixture.options,
	)
	if err != nil {
		t.Fatal(err)
	}

	active := fixture.state.Segments[len(fixture.state.Segments)-1]
	if log.activeName != active.Name ||
		log.activeNumber != active.Number ||
		log.activeSize != uint64(active.ValidatedEnd) ||
		log.activeCommands != active.CommandCount ||
		log.lastIndex != fixture.state.LastIndex ||
		log.segmentCount != 2 ||
		log.walBytes != 2*(SegmentPrefixSize+MinCommandRecordSize) {
		t.Fatal("incorrect confirmed writer bookkeeping")
	}
	if fixture.options.Budget.UsedBytes() != MinSegmentTarget ||
		fixture.options.Budget.Outstanding() != 2 {
		t.Fatal("incorrect writer resource ownership")
	}
	if err := fixture.dir.Close(); !errors.Is(err, filesystem.ErrOpenFiles) {
		t.Fatalf("directory released ownership with writer open: %v", err)
	}

	// The constructor must not retain the caller's mutable metadata slice.
	for position := range fixture.state.Segments {
		fixture.state.Segments[position] = SegmentInfo{}
	}
	if log.activeName != active.Name || log.activeNumber != active.Number {
		t.Fatal("writer retained mutable caller metadata")
	}

	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	fixture.assertClean(t)
}

func TestWriterPreparationTransfersOwnership(t *testing.T) {
	fixture := newWriterFixture(t)
	preparation, err := PrepareStandaloneWriter(fixture.options)
	if err != nil {
		t.Fatal(err)
	}
	log, err := preparation.Open(fixture.dir, fixture.state)
	if err != nil {
		t.Fatal(err)
	}

	preparation.Close()
	if fixture.options.Budget.UsedBytes() != MinSegmentTarget ||
		fixture.options.Budget.Outstanding() != 2 {
		t.Fatal("preparation cleanup released transferred buffers")
	}
	if another, err := preparation.Open(fixture.dir, fixture.state); another != nil || !errors.Is(err, ErrWriterInvariant) {
		t.Fatalf("repeated transfer: log=%v error=%v", another, err)
	}

	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	fixture.assertClean(t)
}

func TestWriterRejectsInconsistentHandoff(t *testing.T) {
	mutations := []struct {
		name   string
		mutate func(*WriterState)
	}{
		{"zero database ID", func(s *WriterState) {
			s.DatabaseID = [16]byte{}
		}},
		{"empty chain", func(s *WriterState) {
			s.Segments = nil
		}},
		{"segment number", func(s *WriterState) {
			s.Segments[0].Number = 2
		}},
		{"filename", func(s *WriterState) {
			s.Segments[0].Name = "1.wal"
		}},
		{"invalid identity", func(s *WriterState) {
			s.Segments[0].Identity = filesystem.FileIdentity{}
		}},
		{"duplicate identity", func(s *WriterState) {
			s.Segments[1].Identity = s.Segments[0].Identity
		}},
		{"first index", func(s *WriterState) {
			s.Segments[1].FirstCommandIndex = 3
		}},
		{"global last index", func(s *WriterState) {
			s.LastIndex++
		}},
		{"command count", func(s *WriterState) {
			s.Segments[0].CommandCount++
		}},
		{"validated end", func(s *WriterState) {
			s.Segments[0].ValidatedEnd = SegmentPrefixSize - 1
		}},
		{"observed size", func(s *WriterState) {
			s.Segments[0].ObservedSize--
		}},
		{"empty sealed segment", func(s *WriterState) {
			s.Segments[0].CommandCount = 0
			s.Segments[0].LastCommandIndex = 0
			s.Segments[0].ValidatedEnd = SegmentPrefixSize
		}},
		{"directory count", func(s *WriterState) {
			s.DirectoryEntries++
		}},
	}

	for _, mutation := range mutations {
		t.Run(mutation.name, func(t *testing.T) {
			fixture := newWriterFixture(t)
			state := fixture.state
			state.Segments = append([]SegmentInfo(nil), state.Segments...)
			mutation.mutate(&state)

			log, err := OpenStandaloneWriter(
				fixture.dir, state, fixture.options,
			)
			if log != nil || !errors.Is(err, ErrInvalidWriterState) {
				t.Fatalf("log=%v error=%v", log, err)
			}
			fixture.assertClean(t)
		})
	}
}

func TestWriterConstructorCapacityLimits(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*WriterOptions)
		want   error
	}{
		{"segments", func(o *WriterOptions) {
			o.MaxSegments = 1
		}, ErrSegmentLimitExceeded},
		{"WAL bytes", func(o *WriterOptions) {
			o.MaxWALBytes = 2*(SegmentPrefixSize+MinCommandRecordSize) - 1
		}, ErrWALSizeLimitExceeded},
		{"directory entries", func(o *WriterOptions) {
			o.MaxDirectoryEntries = 4
		}, ErrDirectoryEntryLimitExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newWriterFixture(t)
			opts := fixture.options
			test.mutate(&opts)
			log, err := OpenStandaloneWriter(fixture.dir, fixture.state, opts)
			if log != nil || !errors.Is(err, test.want) {
				t.Fatalf("log=%v error=%v", log, err)
			}
			fixture.assertClean(t)
		})
	}
}

func TestWriterAcceptsEmptyActiveAndRepairedMetadata(t *testing.T) {
	fixture := newWriterFixture(t,
		scanSegmentBytes(t, 1, 1, 1),
		scanSegmentBytes(t, 2, 2),
	)
	// ObservedSize can retain the old pre-truncation observation.
	fixture.state.Segments[1].ObservedSize += 9

	log, err := OpenStandaloneWriter(
		fixture.dir, fixture.state, fixture.options,
	)
	if err != nil {
		t.Fatal(err)
	}
	if log.activeSize != SegmentPrefixSize || log.activeCommands != 0 ||
		log.lastIndex != 1 {
		t.Fatal("incorrect repaired active-segment state")
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	fixture.assertClean(t)
}

func TestWriterAcceptsOversizedHistoricalActive(t *testing.T) {
	body := scanSegmentBytes(t, 1, 1)
	body = append(body, recordBytesForTest(t, Record{
		Type:    RecordCommand,
		Index:   1,
		Payload: bytes.Repeat([]byte{0xA5}, MaxCommandPayloadSize),
	})...)
	body = append(body, scanCommandBytes(t, 2)...)

	fixture := newWriterFixture(t, body)
	opts := fixture.options
	opts.SegmentTarget = MinSegmentTarget

	log, err := OpenStandaloneWriter(fixture.dir, fixture.state, opts)
	if err != nil {
		t.Fatal(err)
	}
	if log.activeSize <= opts.SegmentTarget {
		t.Fatal("fixture did not exceed the lowered segment target")
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	fixture.assertClean(t)
}

func TestWriterRejectsRemainingTemporaryArtifacts(t *testing.T) {
	fixture := newWriterFixture(t)
	name := ".semantics-00000000000000000000000000000001.tmp"
	if err := os.WriteFile(filepath.Join(fixture.path, name), nil, 0600); err != nil {
		t.Fatal(err)
	}
	fixture.snapshot = snapshotScannerFiles(t, fixture.path)

	log, err := OpenStandaloneWriter(
		fixture.dir, fixture.state, fixture.options,
	)
	if log != nil || !errors.Is(err, ErrInvalidWriterState) {
		t.Fatalf("log=%v error=%v", log, err)
	}
	fixture.assertClean(t)
}

func TestWriterRejectsUnexpectedCurrentSize(t *testing.T) {
	fixture := newWriterFixture(t)
	active := fixture.state.Segments[len(fixture.state.Segments)-1]
	if err := os.Truncate(
		filepath.Join(fixture.path, active.Name), active.ValidatedEnd+1,
	); err != nil {
		t.Fatal(err)
	}
	fixture.snapshot = snapshotScannerFiles(t, fixture.path)

	log, err := OpenStandaloneWriter(
		fixture.dir, fixture.state, fixture.options,
	)
	if log != nil || !errors.Is(err, ErrSegmentChanged) {
		t.Fatalf("log=%v error=%v", log, err)
	}
	fixture.assertClean(t)
}

func TestWriterConstructorCleanupPreservesBothErrors(t *testing.T) {
	fixture := newWriterFixture(t)
	preparation, err := PrepareStandaloneWriter(fixture.options)
	if err != nil {
		t.Fatal(err)
	}
	access := writerDirectoryAccess(fixture.dir)
	open := access.open
	primary := errors.New("active inspection failure")
	secondary := errors.New("active close failure")
	closes := 0

	access.open = func(name string) (writerFile, error) {
		file, err := open(name)
		if err != nil {
			return nil, err
		}
		return &writerFaultFile{
			writerFile: file,
			info: func() (filesystem.FileInfo, error) {
				return filesystem.FileInfo{}, primary
			},
			close: func() error {
				closes++
				return errors.Join(file.Close(), secondary)
			},
		}, nil
	}

	log, err := preparation.open(fixture.dir, fixture.state, access)
	if log != nil || !errors.Is(err, primary) ||
		!errors.Is(err, secondary) || closes != 1 {
		t.Fatalf("log=%v error=%v closes=%d", log, err, closes)
	}
	preparation.Close()
	fixture.assertClean(t)
}

func TestWriterCloseFailureStillReleasesBuffers(t *testing.T) {
	fixture := newWriterFixture(t)
	preparation, err := PrepareStandaloneWriter(fixture.options)
	if err != nil {
		t.Fatal(err)
	}
	access := writerDirectoryAccess(fixture.dir)
	open := access.open
	injected := errors.New("active close failure")
	closes := 0

	access.open = func(name string) (writerFile, error) {
		file, err := open(name)
		if err != nil {
			return nil, err
		}
		return &writerFaultFile{
			writerFile: file,
			close: func() error {
				closes++
				return errors.Join(file.Close(), injected)
			},
		}, nil
	}

	log, err := preparation.open(fixture.dir, fixture.state, access)
	if err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); !errors.Is(err, injected) {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil || closes != 1 {
		t.Fatalf("repeated close: error=%v closes=%d", err, closes)
	}
	fixture.assertClean(t)
}

type writerFixture struct {
	*scannerFixture
	state   WriterState
	options WriterOptions
}

func newWriterFixture(t *testing.T, bodies ...[]byte) *writerFixture {
	t.Helper()
	if len(bodies) == 0 {
		bodies = [][]byte{
			scanSegmentBytes(t, 1, 1, 1),
			scanSegmentBytes(t, 2, 2, 2),
		}
	}
	scanner := newScannerFixture(t, bodies...)
	scanner.opts.Budget = writerBudgetForTest(
		t, 272*1024*1024, 262144,
	)

	// Build valid metadata without importing the parent storage package.
	// Keeping that dependency out avoids a future storage -> wal -> storage cycle.
	var identity [32]byte
	copy(identity[:8], "GOKVDBID")
	binary.LittleEndian.PutUint16(identity[8:10], 1)
	identity[10] = StandaloneMode
	id := scanDatabaseID()
	copy(identity[12:28], id[:])
	refreshCRC(identity[:], 28)

	var semantics [48]byte
	copy(semantics[:8], "GOKVDBSM")
	binary.LittleEndian.PutUint16(semantics[8:10], 1)
	binary.LittleEndian.PutUint32(semantics[12:16], 1)
	copy(semantics[16:32], id[:])
	refreshCRC(semantics[:], 44)

	writeWriterFixtureFile(t, scanner.dir, "IDENTITY", identity[:])
	writeWriterFixtureFile(t, scanner.dir, "SEMANTICS", semantics[:])

	result, err := ScanStandalone(
		context.Background(), scanner.dir, scanner.names, scanner.opts,
		func(CommandRecordView) error { return nil },
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := result.IncompleteTail(); exists {
		t.Fatal("writer fixture unexpectedly contains an incomplete tail")
	}

	state := WriterState{
		DatabaseID:       id,
		LastIndex:        result.LastIndex(),
		DirectoryEntries: uint64(len(bodies)) + 3,
	}
	for position := 0; position < result.SegmentCount(); position++ {
		segment, err := result.Segment(position)
		if err != nil {
			t.Fatal(err)
		}
		state.Segments = append(state.Segments, segment)

		file, err := scanner.dir.OpenRegular(
			segment.Name, filesystem.AccessReadOnly,
		)
		if err != nil {
			t.Fatal(err)
		}
		syncErr := file.Sync()
		closeErr := file.Close()
		if err := errors.Join(syncErr, closeErr); err != nil {
			t.Fatal(err)
		}
	}
	if err := scanner.dir.Sync(); err != nil {
		t.Fatal(err)
	}
	scanner.snapshot = snapshotScannerFiles(t, scanner.path)

	return &writerFixture{
		scannerFixture: scanner,
		state:          state,
		options:        writerOptionsForTest(scanner.opts.Budget),
	}
}

func writeWriterFixtureFile(
	t *testing.T,
	directory *filesystem.Directory,
	name string,
	data []byte,
) {
	t.Helper()
	file, err := directory.CreateExclusive(name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			t.Error(err)
		}
	}()
	n, err := file.WriteAt(data, 0)
	if err != nil || n != len(data) {
		t.Fatalf("fixture write %q: n=%d error=%v", name, n, err)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
}

type writerFaultFile struct {
	writerFile
	info  func() (filesystem.FileInfo, error)
	close func() error
}

func (file *writerFaultFile) Info() (filesystem.FileInfo, error) {
	if file.info != nil {
		return file.info()
	}
	return file.writerFile.Info()
}

func (file *writerFaultFile) Close() error {
	if file.close != nil {
		return file.close()
	}
	return file.writerFile.Close()
}
