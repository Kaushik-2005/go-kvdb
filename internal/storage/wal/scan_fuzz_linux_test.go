//go:build linux

package wal

import (
	"bytes"
	"context"
	"testing"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
)

func FuzzScanStandalone(f *testing.F) {
	seed := scanSegmentBytes(f, 1, 1, 1, 2)
	fixture := newScannerFixture(f, seed)
	identity, err := fixture.dir.StatRegular(fixture.names[0])
	if err != nil {
		f.Fatal(err)
	}

	f.Add([]byte{})
	f.Add(seed)
	f.Add(bytes.Clone(seed[:len(seed)-1]))
	corrupted := bytes.Clone(seed)
	corrupted[len(corrupted)-1] ^= 1
	f.Add(corrupted)

	f.Fuzz(func(t *testing.T, src []byte) {
		const inputLimit = SegmentPrefixSize + 2*MaxCommandRecordSize
		if len(src) > inputLimit {
			t.Skip()
		}
		before := bytes.Clone(src)
		budget, err := resource.NewBudget(MaxCommandRecordSize, 1)
		if err != nil {
			t.Fatal(err)
		}
		info := filesystem.FileInfo{
			Identity: identity.Identity,
			Size:     int64(len(src)),
		}
		openFiles := 0
		access := scanAccess{
			stat: func(string) (filesystem.FileInfo, error) {
				return info, nil
			},
			open: func(string) (scanFile, error) {
				openFiles++
				reader := bytes.NewReader(src)
				return &scannerFaultFile{
					read: reader.ReadAt,
					info: func() (filesystem.FileInfo, error) {
						return info, nil
					},
					close: func() error {
						openFiles--
						return nil
					},
				}, nil
			},
		}

		var callbacks uint64
		result, err := scanStandalone(
			context.Background(), access, fixture.names,
			ScanOptions{
				DatabaseID:  scanDatabaseID(),
				MaxSegments: 1,
				MaxWALBytes: inputLimit,
				Budget:      budget,
			},
			func(view CommandRecordView) error {
				callbacks++
				if view.Index != callbacks ||
					cap(view.Command) != len(view.Command) ||
					view.Offset < SegmentPrefixSize ||
					view.EndOffset > int64(len(src)) {
					t.Fatal("invalid callback view")
				}
				return nil
			},
		)
		if err != nil && result != nil {
			t.Fatal("failed scan returned a result")
		}
		if err == nil && (result == nil || result.LastIndex() != callbacks) {
			t.Fatal("successful scan returned inconsistent metadata")
		}
		if openFiles != 0 || budget.UsedBytes() != 0 ||
			budget.Outstanding() != 0 {
			t.Fatal("scanner leaked handles or scratch accounting")
		}
		if !bytes.Equal(src, before) {
			t.Fatal("scanner modified its source")
		}
	})
}
