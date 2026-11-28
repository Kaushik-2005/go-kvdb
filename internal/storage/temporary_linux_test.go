//go:build linux

package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

func TestValidateTemporaryArtifactsAcceptsRedundantLinks(t *testing.T) {
	for _, withTail := range []bool{false, true} {
		name := "clean active segment"
		if withTail {
			name = "eligible active tail"
		}
		t.Run(name, func(t *testing.T) {
			dir, opts, path := temporaryFixture(t)
			if withTail {
				file, err := os.OpenFile(
					filepath.Join(path, "00000000000000000001.wal"),
					os.O_WRONLY|os.O_APPEND, 0,
				)
				if err != nil {
					t.Fatal(err)
				}
				_, writeErr := file.Write([]byte{0})
				closeErr := file.Close()
				if err := errors.Join(writeErr, closeErr); err != nil {
					t.Fatal(err)
				}
			}

			links := map[string]string{
				".identity-" + strings.Repeat("0", 32) + ".tmp":  "IDENTITY",
				".identity-" + strings.Repeat("1", 32) + ".tmp":  "IDENTITY",
				".semantics-" + strings.Repeat("0", 32) + ".tmp": "SEMANTICS",
				".segment-00000000000000000001-" +
					strings.Repeat("0", 32) + ".tmp": "00000000000000000001.wal",
			}
			for temporary, final := range links {
				linkTemporaryForTest(t, path, temporary, final)
			}

			inventory, metadata, scan := temporaryInputs(t, dir, opts)
			if _, found := scan.IncompleteTail(); found != withTail {
				t.Fatalf("tail found=%v want=%v", found, withTail)
			}
			before := snapshotDiscoveryDirectory(t, path)

			got, err := validateTemporaryArtifacts(
				context.Background(), dir, inventory, metadata, scan,
			)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(links) {
				t.Fatalf("candidates=%d want=%d", len(got), len(links))
			}
			for _, candidate := range got {
				if links[candidate.temporary.name] != candidate.final.name {
					t.Fatalf("wrong relationship: %#v", candidate)
				}
				if !candidate.temporary.info.Identity.Same(
					candidate.final.info.Identity,
				) {
					t.Fatal("accepted different file identities")
				}
			}
			assertDiscoveryUnchanged(t, dir, opts, path, before)
		})
	}
}

func TestValidateTemporaryArtifactsWithoutTemporaries(t *testing.T) {
	dir, opts, path := temporaryFixture(t)
	inventory, metadata, scan := temporaryInputs(t, dir, opts)
	before := snapshotDiscoveryDirectory(t, path)

	got, err := validateTemporaryArtifacts(
		context.Background(), dir, inventory, metadata, scan,
	)
	if err != nil || len(got) != 0 {
		t.Fatalf("candidates=%v error=%v", got, err)
	}
	assertDiscoveryUnchanged(t, dir, opts, path, before)
}

func TestValidateTemporaryArtifactsRejectsUnsafeRelationships(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(*testing.T, string)
	}{
		{
			name: "orphan successor",
			prepare: func(t *testing.T, path string) {
				writeDiscoveryFile(
					t, path,
					".segment-00000000000000000002-"+
						strings.Repeat("0", 32)+".tmp",
					[]byte{1},
				)
			},
		},
		{
			name: "same contents different inode",
			prepare: func(t *testing.T, path string) {
				writeDiscoveryFile(
					t, path,
					".identity-"+strings.Repeat("0", 32)+".tmp",
					encodedLoadIdentity(t),
				)
			},
		},
		{
			name: "linked to wrong valid final file",
			prepare: func(t *testing.T, path string) {
				linkTemporaryForTest(
					t, path,
					".identity-"+strings.Repeat("0", 32)+".tmp",
					"SEMANTICS",
				)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir, opts, path := temporaryFixture(t)
			test.prepare(t, path)
			inventory, metadata, scan := temporaryInputs(t, dir, opts)
			before := snapshotDiscoveryDirectory(t, path)

			got, err := validateTemporaryArtifacts(
				context.Background(), dir, inventory, metadata, scan,
			)
			if got != nil || !errors.Is(err, ErrInvalidTemporaryArtifact) {
				t.Fatalf("candidates=%v error=%v", got, err)
			}
			assertDiscoveryUnchanged(t, dir, opts, path, before)
		})
	}
}

func TestValidateTemporaryArtifactsRejectsChangedTargets(t *testing.T) {
	for _, changeFinal := range []bool{false, true} {
		name := "temporary changed"
		if changeFinal {
			name = "final changed"
		}
		t.Run(name, func(t *testing.T) {
			dir, opts, path := temporaryFixture(t)
			temp := ".identity-" + strings.Repeat("0", 32) + ".tmp"
			linkTemporaryForTest(t, path, temp, "IDENTITY")
			inventory, metadata, scan := temporaryInputs(t, dir, opts)
			before := snapshotDiscoveryDirectory(t, path)

			target := temp
			if changeFinal {
				target = "IDENTITY"
			}
			stat := func(name string) (filesystem.FileInfo, error) {
				info, err := dir.StatRegular(name)
				if name == target {
					info.Size++
				}
				return info, err
			}
			got, err := validateTemporaryArtifactsWith(
				context.Background(), stat, inventory, metadata, scan,
			)
			if got != nil ||
				!errors.Is(err, ErrInvalidTemporaryArtifact) ||
				!errors.Is(err, ErrRecoveryTargetChanged) {
				t.Fatalf("candidates=%v error=%v", got, err)
			}
			assertDiscoveryUnchanged(t, dir, opts, path, before)
		})
	}
}

func TestValidateTemporaryArtifactsDiscardsPartialCandidates(t *testing.T) {
	dir, opts, path := temporaryFixture(t)
	linkTemporaryForTest(
		t, path,
		".identity-"+strings.Repeat("0", 32)+".tmp", "IDENTITY",
	)
	// This sorts after the valid identity link.
	writeDiscoveryFile(
		t, path, ".semantics-"+strings.Repeat("0", 32)+".tmp",
		encodedLoadSemantics(t),
	)
	inventory, metadata, scan := temporaryInputs(t, dir, opts)
	before := snapshotDiscoveryDirectory(t, path)

	got, err := validateTemporaryArtifacts(
		context.Background(), dir, inventory, metadata, scan,
	)
	if got != nil || !errors.Is(err, ErrInvalidTemporaryArtifact) {
		t.Fatalf("candidates=%v error=%v", got, err)
	}
	assertDiscoveryUnchanged(t, dir, opts, path, before)
}

func TestValidateTemporaryArtifactsRechecksEarlierCandidates(t *testing.T) {
	dir, opts, path := temporaryFixture(t)
	temp := ".identity-" + strings.Repeat("0", 32) + ".tmp"
	linkTemporaryForTest(t, path, temp, "IDENTITY")
	inventory, metadata, scan := temporaryInputs(t, dir, opts)
	before := snapshotDiscoveryDirectory(t, path)

	tempChecks := 0
	stat := func(name string) (filesystem.FileInfo, error) {
		info, err := dir.StatRegular(name)
		if name == temp {
			tempChecks++
			if tempChecks > 1 {
				info.Identity = filesystem.FileIdentity{}
			}
		}
		return info, err
	}
	got, err := validateTemporaryArtifactsWith(
		context.Background(), stat, inventory, metadata, scan,
	)
	if got != nil || !errors.Is(err, ErrRecoveryTargetChanged) {
		t.Fatalf("candidates=%v error=%v", got, err)
	}
	if tempChecks != 2 {
		t.Fatalf("temporary inspections=%d want=2", tempChecks)
	}
	assertDiscoveryUnchanged(t, dir, opts, path, before)
}

func TestValidateTemporaryArtifactsCancellationAndStatFailure(t *testing.T) {
	injected := errors.New("injected temporary inspection failure")
	for _, mode := range []string{"before", "during", "stat"} {
		t.Run(mode, func(t *testing.T) {
			dir, opts, path := temporaryFixture(t)
			linkTemporaryForTest(
				t, path,
				".identity-"+strings.Repeat("0", 32)+".tmp", "IDENTITY",
			)
			inventory, metadata, scan := temporaryInputs(t, dir, opts)
			before := snapshotDiscoveryDirectory(t, path)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "before" {
				cancel()
			}

			calls := 0
			stat := func(name string) (filesystem.FileInfo, error) {
				calls++
				if mode == "stat" {
					return filesystem.FileInfo{}, injected
				}
				info, err := dir.StatRegular(name)
				if mode == "during" {
					cancel()
				}
				return info, err
			}

			got, err := validateTemporaryArtifactsWith(
				ctx, stat, inventory, metadata, scan,
			)
			want := error(context.Canceled)
			if mode == "stat" {
				want = injected
			}
			if got != nil || !errors.Is(err, want) {
				t.Fatalf("candidates=%v error=%v", got, err)
			}
			if mode == "before" && calls != 0 {
				t.Fatal("inspection performed after initial cancellation")
			}
			assertDiscoveryUnchanged(t, dir, opts, path, before)
		})
	}
}

func temporaryFixture(
	t *testing.T,
) (*filesystem.Directory, Options, string) {
	t.Helper()
	dir, opts, path, _ := metadataLoadFixture(t)
	opts.Budget = storageBudgetForTest(t, wal.MaxCommandRecordSize, 1)

	prefix := make([]byte, wal.SegmentPrefixSize)
	if _, err := wal.EncodeFileHeader(
		prefix[:wal.FileHeaderSize],
		wal.FileHeader{Mode: wal.StandaloneMode},
	); err != nil {
		t.Fatal(err)
	}

	payload := make([]byte, wal.SegmentDescriptorPayloadSize)
	if _, err := wal.EncodeSegmentDescriptorPayload(
		payload,
		wal.SegmentDescriptor{
			DatabaseID:        metadataLoadID(),
			SegmentNumber:     1,
			FirstCommandIndex: 1,
		},
	); err != nil {
		t.Fatal(err)
	}
	if _, err := wal.EncodeRecord(
		prefix[wal.FileHeaderSize:],
		wal.Record{
			Type:    wal.RecordSegmentDescriptor,
			Payload: payload,
		},
	); err != nil {
		t.Fatal(err)
	}
	writeDiscoveryFile(t, path, "00000000000000000001.wal", prefix)
	return dir, opts, path
}

func temporaryInputs(
	t *testing.T,
	dir *filesystem.Directory,
	opts Options,
) (*directoryInventory, *validatedMetadata, *wal.ScanResult) {
	t.Helper()
	ctx := context.Background()
	inventory := metadataInventory(t, dir, opts)
	metadata, err := loadMetadata(ctx, dir, inventory, opts.Budget)
	if err != nil {
		t.Fatal(err)
	}

	names := make([]string, len(inventory.segments))
	for index, segment := range inventory.segments {
		names[index] = segment.file.name
	}
	scan, err := wal.ScanStandalone(
		ctx, dir, names,
		wal.ScanOptions{
			DatabaseID:  metadata.value.Identity.DatabaseID,
			MaxSegments: opts.MaxSegments,
			MaxWALBytes: opts.MaxWALBytes,
			Budget:      opts.Budget,
		},
		func(wal.CommandRecordView) error {
			t.Fatal("empty fixture unexpectedly contained a command")
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	return inventory, metadata, scan
}

func linkTemporaryForTest(
	t *testing.T,
	path, temporary, final string,
) {
	t.Helper()
	if err := os.Link(
		filepath.Join(path, final),
		filepath.Join(path, temporary),
	); err != nil {
		t.Fatal(err)
	}
}
