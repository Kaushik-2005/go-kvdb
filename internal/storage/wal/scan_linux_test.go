//go:build linux

package wal

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
)

func TestScanStandaloneOrderedHistory(t *testing.T) {
	fixture := newScannerFixture(t,
		scanSegmentBytes(t, 1, 1, 1, 2),
		scanSegmentBytes(t, 2, 3, 3),
	)
	names := []string{fixture.names[1], fixture.names[0]}
	before := append([]string(nil), names...)

	var indexes []uint64
	result, err := ScanStandalone(
		context.Background(), fixture.dir, names, fixture.opts,
		func(view CommandRecordView) error {
			indexes = append(indexes, view.Index)
			if len(view.Command) != MinCommandPayloadSize ||
				cap(view.Command) != len(view.Command) {
				t.Fatal("incorrect borrowed payload bounds")
			}
			if view.EndOffset-view.Offset != MinCommandRecordSize {
				t.Fatal("incorrect record offsets")
			}
			if view.Index == 3 {
				if view.SegmentNumber != 2 || view.Offset != SegmentPrefixSize {
					t.Fatalf("incorrect successor view: %+v", view)
				}
			}
			if fixture.opts.Budget.UsedBytes() != MaxCommandRecordSize ||
				fixture.opts.Budget.Outstanding() != 1 {
				t.Fatal("scanner does not own exactly one scratch reservation")
			}
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(names, before) ||
		!reflect.DeepEqual(indexes, []uint64{1, 2, 3}) {
		t.Fatalf("names=%v indexes=%v", names, indexes)
	}
	if result.LastIndex() != 3 || result.SegmentCount() != 2 {
		t.Fatal("incorrect scan result")
	}
	first, err := result.Segment(0)
	if err != nil || first.CommandCount != 2 ||
		first.FirstCommandIndex != 1 || first.LastCommandIndex != 2 ||
		first.ValidatedEnd != first.ObservedSize {
		t.Fatalf("first segment=%+v error=%v", first, err)
	}
	if _, ok := result.IncompleteTail(); ok {
		t.Fatal("complete history returned a tail")
	}
	if _, err := result.Segment(-1); !errors.Is(err, ErrSegmentOutOfRange) {
		t.Fatal(err)
	}
	if _, err := result.Segment(2); !errors.Is(err, ErrSegmentOutOfRange) {
		t.Fatal(err)
	}

	// Metadata access returns values rather than mutable internal references.
	first.CommandCount = 999
	again, _ := result.Segment(0)
	if again.CommandCount != 2 {
		t.Fatal("caller modified result metadata")
	}
	fixture.assertClean(t)
}

func TestScanStandaloneEveryActiveTruncation(t *testing.T) {
	record := scanCommandBytes(t, 2)
	for length := 0; length <= len(record); length++ {
		body := scanSegmentBytes(t, 1, 1, 1)
		body = append(body, record[:length]...)
		fixture := newScannerFixture(t, body)

		calls := 0
		result, err := ScanStandalone(
			context.Background(), fixture.dir, fixture.names, fixture.opts,
			func(CommandRecordView) error {
				calls++
				return nil
			},
		)
		if err != nil {
			t.Fatalf("truncation %d: %v", length, err)
		}
		tail, hasTail := result.IncompleteTail()
		if length == 0 || length == len(record) {
			if hasTail {
				t.Fatalf("complete boundary %d returned a tail", length)
			}
		} else {
			wantKind := TailShortHeader
			if length >= RecordHeaderSize {
				wantKind = TailShortPayload
			}
			if !hasTail || tail.Kind != wantKind ||
				tail.TruncateOffset != SegmentPrefixSize+MinCommandRecordSize ||
				tail.ObservedSize != int64(len(body)) ||
				!tail.Identity.Same(tail.Identity) {
				t.Fatalf("truncation %d: tail=%+v", length, tail)
			}
		}
		wantCalls := 1
		if length == len(record) {
			wantCalls = 2
		}
		if calls != wantCalls {
			t.Fatalf("truncation %d: callbacks=%d", length, calls)
		}
		fixture.assertClean(t)
	}
}

func TestScanStandaloneEmptyActiveAndShortPrefixes(t *testing.T) {
	for length := 0; length < SegmentPrefixSize; length++ {
		body := scanSegmentBytes(t, 1, 1)
		fixture := newScannerFixture(t, body[:length])
		result, err := ScanStandalone(
			context.Background(), fixture.dir, fixture.names, fixture.opts,
			func(CommandRecordView) error {
				t.Fatal("short prefix reached callback")
				return nil
			},
		)
		if result != nil || err == nil {
			t.Fatalf("short prefix %d accepted", length)
		}
		fixture.assertClean(t)
	}

	fixture := newScannerFixture(t,
		scanSegmentBytes(t, 1, 1, 1),
		scanSegmentBytes(t, 2, 2),
	)
	result, err := ScanStandalone(
		context.Background(), fixture.dir, fixture.names, fixture.opts,
		func(CommandRecordView) error { return nil },
	)
	if err != nil {
		t.Fatal(err)
	}
	active, _ := result.Segment(1)
	if active.FirstCommandIndex != 2 || active.LastCommandIndex != 0 ||
		active.CommandCount != 0 || active.ValidatedEnd != SegmentPrefixSize ||
		result.LastIndex() != 1 {
		t.Fatalf("incorrect empty active metadata: %+v", active)
	}
	fixture.assertClean(t)

	empty := newScannerFixture(t, scanSegmentBytes(t, 1, 1))
	result, err = ScanStandalone(
		context.Background(), empty.dir, empty.names, empty.opts,
		func(CommandRecordView) error { return nil },
	)
	if err != nil || result.LastIndex() != 0 {
		t.Fatalf("empty database: result=%v error=%v", result, err)
	}
	empty.assertClean(t)
}

func TestScanStandalonePreflightAndFatalRecords(t *testing.T) {
	laterBadPrefix := scanSegmentBytes(t, 2, 2, 2)
	laterBadPrefix[0] ^= 1

	badPayload := scanSegmentBytes(t, 1, 1, 1, 2, 3, 4, 5, 6, 7)
	badPayload[SegmentPrefixSize+3*MinCommandRecordSize+RecordHeaderSize] ^= 1

	badHeader := scanSegmentBytes(t, 1, 1, 1)
	badHeader[SegmentPrefixSize+4] ^= 1

	duplicateDescriptor := scanSegmentBytes(t, 1, 1, 1)
	duplicateDescriptor = append(
		duplicateDescriptor,
		duplicateDescriptor[FileHeaderSize:SegmentPrefixSize]...,
	)

	sealedTail := scanSegmentBytes(t, 1, 1, 1)
	sealedTail = append(sealedTail, scanCommandBytes(t, 2)[:10]...)

	tests := []struct {
		name   string
		bodies [][]byte
		want   error
		calls  int
	}{
		{"later prefix", [][]byte{
			scanSegmentBytes(t, 1, 1, 1), laterBadPrefix,
		}, ErrChecksumMismatch, 0},
		{"middle corruption", [][]byte{badPayload}, ErrChecksumMismatch, 3},
		{"header corruption", [][]byte{badHeader}, ErrChecksumMismatch, 0},
		{"duplicate descriptor", [][]byte{duplicateDescriptor}, ErrInvalidSegmentChain, 1},
		{"wrong first index", [][]byte{
			scanSegmentBytes(t, 1, 2, 2),
		}, ErrIndexDiscontinuity, 0},
		{"wrong command index", [][]byte{
			scanSegmentBytes(t, 1, 1, 2),
		}, ErrIndexDiscontinuity, 0},
		{"repeated index", [][]byte{
			scanSegmentBytes(t, 1, 1, 1, 1),
		}, ErrIndexDiscontinuity, 1},
		{"successor gap", [][]byte{
			scanSegmentBytes(t, 1, 1, 1),
			scanSegmentBytes(t, 2, 3, 3),
		}, ErrIndexDiscontinuity, 1},
		{"empty sealed", [][]byte{
			scanSegmentBytes(t, 1, 1),
			scanSegmentBytes(t, 2, 1),
		}, ErrInvalidSegmentChain, 0},
		{"sealed tail", [][]byte{
			sealedTail, scanSegmentBytes(t, 2, 2),
		}, ErrInvalidTail, 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newScannerFixture(t, test.bodies...)
			calls := 0
			result, err := ScanStandalone(
				context.Background(), fixture.dir, fixture.names, fixture.opts,
				func(CommandRecordView) error {
					calls++
					return nil
				},
			)
			if result != nil || !errors.Is(err, test.want) || calls != test.calls {
				t.Fatalf("result=%v error=%v callbacks=%d", result, err, calls)
			}
			fixture.assertClean(t)
		})
	}
}

func TestScanStandaloneNamesAndLimits(t *testing.T) {
	fixture := newScannerFixture(t,
		scanSegmentBytes(t, 1, 1, 1),
		scanSegmentBytes(t, 2, 2, 2),
	)
	for _, names := range [][]string{
		nil,
		{"1.wal"},
		{fixture.names[0], fixture.names[0]},
		{fixture.names[1]},
		{fixture.names[0], "00000000000000000003.wal"},
		{"18446744073709551615.wal"},
	} {
		result, err := ScanStandalone(
			context.Background(), fixture.dir, names, fixture.opts,
			func(CommandRecordView) error { return nil },
		)
		if result != nil || !errors.Is(err, ErrInvalidSegmentChain) {
			t.Fatalf("names=%v result=%v error=%v", names, result, err)
		}
	}

	opts := fixture.opts
	opts.MaxSegments = 1
	result, err := ScanStandalone(
		context.Background(), fixture.dir, fixture.names, opts,
		func(CommandRecordView) error { return nil },
	)
	if result != nil || !errors.Is(err, ErrSegmentLimitExceeded) {
		t.Fatalf("segment limit: result=%v error=%v", result, err)
	}

	opts = fixture.opts
	opts.MaxSegments = 2
	opts.MaxWALBytes = uint64(2 * (SegmentPrefixSize + MinCommandRecordSize))
	result, err = ScanStandalone(
		context.Background(), fixture.dir, fixture.names, opts,
		func(CommandRecordView) error { return nil },
	)
	if err != nil || result == nil {
		t.Fatalf("exact limits: %v", err)
	}
	opts.MaxWALBytes--
	result, err = ScanStandalone(
		context.Background(), fixture.dir, fixture.names, opts,
		func(CommandRecordView) error {
			t.Fatal("over-limit WAL reached callback")
			return nil
		},
	)
	if result != nil || !errors.Is(err, ErrWALSizeLimitExceeded) {
		t.Fatalf("WAL limit: result=%v error=%v", result, err)
	}
	fixture.assertClean(t)
}

func TestScanStandaloneIdentityUniqueness(t *testing.T) {
	fixture := newScannerFixture(t,
		scanSegmentBytes(t, 1, 1, 1),
		scanSegmentBytes(t, 2, 2),
	)
	second := filepath.Join(fixture.path, fixture.names[1])
	if err := os.Remove(second); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(fixture.path, fixture.names[0]), second); err != nil {
		t.Fatal(err)
	}
	fixture.snapshot = snapshotScannerFiles(t, fixture.path)

	result, err := ScanStandalone(
		context.Background(), fixture.dir, fixture.names, fixture.opts,
		func(CommandRecordView) error {
			t.Fatal("hard-linked segment names reached callback")
			return nil
		},
	)
	if result != nil || !errors.Is(err, ErrInvalidSegmentChain) {
		t.Fatalf("result=%v error=%v", result, err)
	}
	fixture.assertClean(t)
}

func TestScanStandaloneInvalidArgumentsAndBudget(t *testing.T) {
	fixture := newScannerFixture(t, scanSegmentBytes(t, 1, 1))
	visit := func(CommandRecordView) error { return nil }

	for _, mutate := range []func(*ScanOptions){
		func(o *ScanOptions) { o.DatabaseID = [16]byte{} },
		func(o *ScanOptions) { o.MaxSegments = 0 },
		func(o *ScanOptions) { o.MaxWALBytes = 0 },
		func(o *ScanOptions) { o.Budget = nil },
	} {
		opts := fixture.opts
		mutate(&opts)
		result, err := ScanStandalone(
			context.Background(), fixture.dir, fixture.names, opts, visit,
		)
		if result != nil || !errors.Is(err, ErrInvalidScanOptions) {
			t.Fatalf("invalid options: result=%v error=%v", result, err)
		}
	}
	if _, err := ScanStandalone(nil, fixture.dir, fixture.names, fixture.opts, visit); !errors.Is(err, ErrInvalidScanOptions) {
		t.Fatal(err)
	}
	if _, err := ScanStandalone(
		context.Background(), nil, fixture.names, fixture.opts, visit,
	); !errors.Is(err, ErrInvalidScanOptions) {
		t.Fatal(err)
	}
	if _, err := ScanStandalone(
		context.Background(), fixture.dir, fixture.names, fixture.opts, nil,
	); !errors.Is(err, ErrInvalidScanOptions) {
		t.Fatal(err)
	}

	opts := fixture.opts
	opts.Budget, _ = resource.NewBudget(MaxCommandRecordSize-1, 1)
	if _, err := ScanStandalone(
		context.Background(), fixture.dir, fixture.names, opts, visit,
	); !errors.Is(err, resource.ErrExhausted) {
		t.Fatal(err)
	}
	if opts.Budget.UsedBytes() != 0 || opts.Budget.Outstanding() != 0 {
		t.Fatal("failed scratch acquisition changed accounting")
	}

	var uninitialized resource.Budget
	opts.Budget = &uninitialized
	if _, err := ScanStandalone(
		context.Background(), fixture.dir, fixture.names, opts, visit,
	); !errors.Is(err, resource.ErrInvalidLimits) {
		t.Fatal(err)
	}
	fixture.assertClean(t)
}

type scannerFixture struct {
	path     string
	dir      *filesystem.Directory
	names    []string
	opts     ScanOptions
	snapshot map[string][]byte
}

func newScannerFixture(t testing.TB, bodies ...[]byte) *scannerFixture {
	t.Helper()
	path := t.TempDir()
	directory, err := filesystem.AcquireDirectory(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := directory.Close(); err != nil {
			t.Errorf("fixture directory cleanup: %v", err)
		}
	})

	budget, err := resource.NewBudget(MaxCommandRecordSize, 1)
	if err != nil {
		t.Fatal(err)
	}
	fixture := &scannerFixture{
		path: path,
		dir:  directory,
		opts: ScanOptions{
			DatabaseID:  scanDatabaseID(),
			MaxSegments: 64,
			MaxWALBytes: 4 * 1024 * 1024 * 1024,
			Budget:      budget,
		},
	}
	for position, body := range bodies {
		var name [SegmentNameSize]byte
		if _, err := FormatSegmentName(name[:], uint64(position)+1); err != nil {
			t.Fatal(err)
		}
		fixture.names = append(fixture.names, string(name[:]))
		if err := os.WriteFile(filepath.Join(path, string(name[:])), body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	fixture.snapshot = snapshotScannerFiles(t, path)
	return fixture
}

func (fixture *scannerFixture) assertClean(t testing.TB) {
	t.Helper()
	if fixture.opts.Budget.UsedBytes() != 0 ||
		fixture.opts.Budget.Outstanding() != 0 {
		t.Fatal("scanner retained scratch accounting")
	}
	if !reflect.DeepEqual(
		fixture.snapshot, snapshotScannerFiles(t, fixture.path),
	) {
		t.Fatal("scanner changed file contents or directory entries")
	}
	other, err := filesystem.AcquireDirectory(fixture.path)
	if other != nil {
		_ = other.Close()
		t.Fatal("scanner released borrowed directory ownership")
	}
	if !errors.Is(err, filesystem.ErrLockContended) {
		t.Fatalf("ownership check: %v", err)
	}
}

func snapshotScannerFiles(t testing.TB, path string) map[string][]byte {
	t.Helper()
	entries, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string][]byte, len(entries))
	for _, entry := range entries {
		content, err := os.ReadFile(filepath.Join(path, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		result[entry.Name()] = content
	}
	return result
}

func scanDatabaseID() [16]byte {
	return [16]byte{15: 1}
}

func scanSegmentBytes(
	t testing.TB,
	number uint64,
	first uint64,
	indexes ...uint64,
) []byte {
	t.Helper()
	body := make([]byte, SegmentPrefixSize)
	if _, err := EncodeFileHeader(body[:FileHeaderSize], FileHeader{StandaloneMode}); err != nil {
		t.Fatal(err)
	}
	var payload [SegmentDescriptorPayloadSize]byte
	if _, err := EncodeSegmentDescriptorPayload(payload[:], SegmentDescriptor{
		DatabaseID:        scanDatabaseID(),
		SegmentNumber:     number,
		FirstCommandIndex: first,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeRecord(body[FileHeaderSize:], Record{
		Type: RecordSegmentDescriptor, Payload: payload[:],
	}); err != nil {
		t.Fatal(err)
	}
	for _, index := range indexes {
		body = append(body, scanCommandBytes(t, index)...)
	}
	return body
}

func scanCommandBytes(t testing.TB, index uint64) []byte {
	t.Helper()
	return recordBytesForTest(t, Record{
		Type:    RecordCommand,
		Index:   index,
		Payload: bytes.Repeat([]byte{byte(index)}, MinCommandPayloadSize),
	})
}
