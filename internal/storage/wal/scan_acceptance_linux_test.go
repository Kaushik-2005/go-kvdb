//go:build linux

package wal

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"go-kvdb/internal/resource"
)

func TestScanPreflightFieldsWithValidChecksums(t *testing.T) {
	tests := []struct {
		name   string
		mutate func([]byte)
		want   error
	}{
		{
			name: "database identity",
			mutate: func(body []byte) {
				body[FileHeaderSize+RecordHeaderSize] ^= 1
				refreshRecordCRCs(body[FileHeaderSize:SegmentPrefixSize])
			},
			want: ErrInvalidSegmentChain,
		},
		{
			name: "descriptor number",
			mutate: func(body []byte) {
				offset := FileHeaderSize + RecordHeaderSize + 16
				binary.LittleEndian.PutUint64(body[offset:offset+8], 3)
				refreshRecordCRCs(body[FileHeaderSize:SegmentPrefixSize])
			},
			want: ErrInvalidSegmentChain,
		},
		{
			name: "unsupported mode",
			mutate: func(body []byte) {
				body[10] = 2
				refreshCRC(body, 12)
			},
			want: ErrUnsupportedMode,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			second := scanSegmentBytes(t, 2, 2, 2)
			test.mutate(second)
			fixture := newScannerFixture(t,
				scanSegmentBytes(t, 1, 1, 1),
				second,
			)

			result, err := ScanStandalone(
				context.Background(), fixture.dir, fixture.names, fixture.opts,
				func(CommandRecordView) error {
					t.Fatal("invalid later prefix allowed a callback")
					return nil
				},
			)
			if result != nil || !errors.Is(err, test.want) {
				t.Fatalf("result=%v error=%v", result, err)
			}
			fixture.assertClean(t)
		})
	}
}

func TestScanIncompleteFirstCommand(t *testing.T) {
	record := scanCommandBytes(t, 1)
	for length := 1; length < len(record); length++ {
		body := scanSegmentBytes(t, 1, 1)
		body = append(body, record[:length]...)
		fixture := newScannerFixture(t, body)

		result, err := ScanStandalone(
			context.Background(), fixture.dir, fixture.names, fixture.opts,
			func(CommandRecordView) error {
				t.Fatal("incomplete first command reached callback")
				return nil
			},
		)
		if err != nil {
			t.Fatalf("length %d: %v", length, err)
		}
		segment, err := result.Segment(0)
		if err != nil {
			t.Fatal(err)
		}
		tail, ok := result.IncompleteTail()
		wantKind := TailShortHeader
		if length >= RecordHeaderSize {
			wantKind = TailShortPayload
		}
		if !ok || tail.Kind != wantKind ||
			tail.TruncateOffset != SegmentPrefixSize ||
			segment.ValidatedEnd != SegmentPrefixSize ||
			segment.CommandCount != 0 || segment.LastCommandIndex != 0 ||
			segment.FirstCommandIndex != 1 || result.LastIndex() != 0 {
			t.Fatalf("length %d: segment=%+v tail=%+v",
				length, segment, tail)
		}
		fixture.assertClean(t)
	}
}

func TestScanInvalidCompleteHeaderIsNotAnIncompleteTail(t *testing.T) {
	tests := []struct {
		name   string
		mutate func([]byte)
		want   error
	}{
		{
			name: "wrong index",
			mutate: func(record []byte) {
				binary.LittleEndian.PutUint64(record[8:16], 2)
			},
			want: ErrIndexDiscontinuity,
		},
		{
			name: "nonzero term",
			mutate: func(record []byte) {
				binary.LittleEndian.PutUint64(record[16:24], 1)
			},
			want: ErrInvalidEncoding,
		},
		{
			name: "oversized length",
			mutate: func(record []byte) {
				binary.LittleEndian.PutUint32(record[:4], ^uint32(0))
			},
			want: ErrInvalidEncoding,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			record := scanCommandBytes(t, 1)
			test.mutate(record)
			refreshCRC(record, 28)

			// The payload is incomplete, but the complete header is invalid.
			body := scanSegmentBytes(t, 1, 1)
			body = append(body, record[:RecordHeaderSize+1]...)
			fixture := newScannerFixture(t, body)

			result, err := ScanStandalone(
				context.Background(), fixture.dir, fixture.names, fixture.opts,
				func(CommandRecordView) error {
					t.Fatal("invalid header reached callback")
					return nil
				},
			)
			if result != nil || !errors.Is(err, test.want) {
				t.Fatalf("result=%v error=%v", result, err)
			}
			fixture.assertClean(t)
		})
	}
}

func TestScanObservedWALLimitIncludesIncompleteTail(t *testing.T) {
	body := scanSegmentBytes(t, 1, 1)
	record := scanCommandBytes(t, 1)
	body = append(body, record[:RecordHeaderSize+1]...)
	fixture := newScannerFixture(t, body)
	opts := fixture.opts
	opts.MaxWALBytes = SegmentPrefixSize

	result, err := ScanStandalone(
		context.Background(), fixture.dir, fixture.names, opts,
		func(CommandRecordView) error {
			t.Fatal("over-limit file reached callback")
			return nil
		},
	)
	if result != nil || !errors.Is(err, ErrWALSizeLimitExceeded) {
		t.Fatalf("result=%v error=%v", result, err)
	}
	fixture.assertClean(t)
}

func TestScanMaximumRecordFollowedBySmallRecord(t *testing.T) {
	maximumPayload := bytes.Repeat([]byte{0xA5}, MaxCommandPayloadSize)
	first := recordBytesForTest(t, Record{
		Type:    RecordCommand,
		Index:   1,
		Payload: maximumPayload,
	})
	second := scanCommandBytes(t, 2)

	body := scanSegmentBytes(t, 1, 1)
	body = append(body, first...)
	body = append(body, second...)
	fixture := newScannerFixture(t, body)

	calls := 0
	result, err := ScanStandalone(
		context.Background(), fixture.dir, fixture.names, fixture.opts,
		func(view CommandRecordView) error {
			calls++
			var want []byte
			var wantOffset int64
			switch view.Index {
			case 1:
				want = maximumPayload
				wantOffset = SegmentPrefixSize
			case 2:
				want = second[RecordHeaderSize:]
				wantOffset = SegmentPrefixSize + MaxCommandRecordSize
			default:
				t.Fatalf("unexpected index %d", view.Index)
			}
			if !bytes.Equal(view.Command, want) ||
				cap(view.Command) != len(want) ||
				view.Offset != wantOffset ||
				view.EndOffset != wantOffset+RecordHeaderSize+int64(len(want)) {
				t.Fatalf("incorrect view at index %d", view.Index)
			}
			if fixture.opts.Budget.UsedBytes() != MaxCommandRecordSize ||
				fixture.opts.Budget.Outstanding() != 1 {
				t.Fatal("maximum record changed scratch allocation accounting")
			}
			return nil
		},
	)
	if err != nil || result == nil || result.LastIndex() != 2 || calls != 2 {
		t.Fatalf("result=%v error=%v callbacks=%d", result, err, calls)
	}
	fixture.assertClean(t)
}

func TestScanSharedBudgetPreservesOtherOwnership(t *testing.T) {
	for _, reservationLimit := range []uint64{1, 2} {
		fixture := newScannerFixture(t, scanSegmentBytes(t, 1, 1, 1))
		budget, err := resource.NewBudget(
			MaxCommandRecordSize+17, reservationLimit,
		)
		if err != nil {
			t.Fatal(err)
		}
		existing, err := budget.Acquire(17)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(existing.Release)

		opts := fixture.opts
		opts.Budget = budget
		calls := 0
		result, err := ScanStandalone(
			context.Background(), fixture.dir, fixture.names, opts,
			func(CommandRecordView) error {
				calls++
				if budget.UsedBytes() != MaxCommandRecordSize+17 ||
					budget.Outstanding() != 2 {
					t.Fatal("incorrect shared accounting during callback")
				}
				return nil
			},
		)
		if reservationLimit == 1 {
			if result != nil || !errors.Is(err, resource.ErrExhausted) ||
				calls != 0 {
				t.Fatalf("count exhaustion: result=%v error=%v callbacks=%d",
					result, err, calls)
			}
		} else if err != nil || result == nil || calls != 1 {
			t.Fatalf("shared budget: result=%v error=%v callbacks=%d",
				result, err, calls)
		}

		if budget.UsedBytes() != 17 || budget.Outstanding() != 1 {
			t.Fatal("scanner released or leaked another owner's accounting")
		}
		existing.Release()
		if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
			t.Fatal("shared budget did not return to zero")
		}
		fixture.assertClean(t)
	}
}

func TestScanPrefixReadPreservesIOAndCancellation(t *testing.T) {
	for _, mode := range []string{"io", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			fixture := newScannerFixture(t, scanSegmentBytes(t, 1, 1, 1))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			injected := errors.New("injected prefix read failure")
			access := directoryScanAccess(fixture.dir)
			open := access.open

			access.open = func(name string) (scanFile, error) {
				file, err := open(name)
				if err != nil {
					return nil, err
				}
				return &scannerFaultFile{
					scanFile: file,
					read: func(dst []byte, offset int64) (int, error) {
						if mode == "io" {
							return 0, injected
						}
						n, err := file.ReadAt(dst, offset)
						cancel()
						return n, err
					},
				}, nil
			}

			result, err := scanStandalone(
				ctx, access, fixture.names, fixture.opts,
				func(CommandRecordView) error {
					t.Fatal("failed prefix read reached callback")
					return nil
				},
			)
			want := injected
			if mode == "cancel" {
				want = context.Canceled
			}
			if result != nil || !errors.Is(err, want) {
				t.Fatalf("result=%v error=%v", result, err)
			}
			fixture.assertClean(t)
		})
	}
}

func TestScanPreflightCloseFailurePreventsCallbacks(t *testing.T) {
	fixture := newScannerFixture(t, scanSegmentBytes(t, 1, 1, 1))
	access := directoryScanAccess(fixture.dir)
	open := access.open
	injected := errors.New("preflight close failure")

	access.open = func(name string) (scanFile, error) {
		file, err := open(name)
		if err != nil {
			return nil, err
		}
		return &scannerFaultFile{
			scanFile: file,
			close: func() error {
				return errors.Join(file.Close(), injected)
			},
		}, nil
	}

	result, err := scanStandalone(
		context.Background(), access, fixture.names, fixture.opts,
		func(CommandRecordView) error {
			t.Fatal("preflight close failure allowed a callback")
			return nil
		},
	)
	if result != nil || !errors.Is(err, injected) {
		t.Fatalf("result=%v error=%v", result, err)
	}
	fixture.assertClean(t)
}
