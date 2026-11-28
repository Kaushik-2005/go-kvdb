//go:build linux

package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
)

func TestLoadMetadataSuccess(t *testing.T) {
	dir, opts, path, inventory := metadataLoadFixture(t)
	before := snapshotDiscoveryDirectory(t, path)

	got, err := loadMetadata(
		context.Background(), dir, inventory, opts.Budget,
	)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil ||
		got.value.Identity.Mode != ModeStandalone ||
		got.value.Semantics.ProfileID != supportedProfile ||
		got.value.Identity.DatabaseID != got.value.Semantics.DatabaseID {
		t.Fatalf("unexpected metadata: %#v", got)
	}
	if !got.identity.info.Identity.Same(inventory.identity.info.Identity) ||
		!got.semantics.info.Identity.Same(inventory.semantics.info.Identity) {
		t.Fatal("validated file identities were not retained")
	}

	// Returned metadata owns its fixed-width IDs.
	copied := got.value
	copied.Identity.DatabaseID[0] ^= 0xff
	if copied.Identity.DatabaseID == got.value.Identity.DatabaseID {
		t.Fatal("metadata copy changed the original")
	}
	assertDiscoveryUnchanged(t, dir, opts, path, before)
}

func TestLoadMetadataRejectsEveryShortenedLength(t *testing.T) {
	for _, name := range []string{"IDENTITY", "SEMANTICS"} {
		size := IdentitySize
		if name == "SEMANTICS" {
			size = SemanticsSize
		}
		for length := 0; length < size; length++ {
			t.Run(fmt.Sprintf("%s/%d", name, length), func(t *testing.T) {
				dir, opts, path, _ := metadataLoadFixture(t)
				writeDiscoveryFile(t, path, name, make([]byte, length))
				inventory := metadataInventory(t, dir, opts)
				before := snapshotDiscoveryDirectory(t, path)

				got, err := loadMetadata(
					context.Background(), dir, inventory, opts.Budget,
				)
				if got != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("metadata=%v error=%v", got, err)
				}
				assertDiscoveryUnchanged(t, dir, opts, path, before)
			})
		}
	}
}

func TestLoadMetadataRejectsInvalidAnchors(t *testing.T) {
	tests := []struct {
		name   string
		change func(*testing.T, string)
		want   error
	}{
		{
			name: "identity trailing bytes",
			change: func(t *testing.T, path string) {
				data := make([]byte, IdentitySize+1)
				writeDiscoveryFile(t, path, "IDENTITY", data)
			},
			want: ErrInvalidEncoding,
		},
		{
			name: "identity checksum",
			change: func(t *testing.T, path string) {
				data := encodedLoadIdentity(t)
				data[12] ^= 1
				writeDiscoveryFile(t, path, "IDENTITY", data)
			},
			want: ErrChecksumMismatch,
		},
		{
			name: "semantics trailing bytes",
			change: func(t *testing.T, path string) {
				data := make([]byte, SemanticsSize+1)
				writeDiscoveryFile(t, path, "SEMANTICS", data)
			},
			want: ErrInvalidEncoding,
		},
		{
			name: "database ID mismatch",
			change: func(t *testing.T, path string) {
				id := metadataLoadID()
				id[0] = 2
				data := make([]byte, SemanticsSize)
				if _, err := EncodeSemantics(data, Semantics{
					ProfileID: supportedProfile, DatabaseID: id,
				}); err != nil {
					t.Fatal(err)
				}
				writeDiscoveryFile(t, path, "SEMANTICS", data)
			},
			want: ErrMetadataMismatch,
		},
		{
			name: "unsupported profile with valid checksum",
			change: func(t *testing.T, path string) {
				data := encodedLoadSemantics(t)
				data[12] = 2
				writeMetadataChecksum(data)
				writeDiscoveryFile(t, path, "SEMANTICS", data)
			},
			want: ErrUnsupportedProfile,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir, opts, path, _ := metadataLoadFixture(t)
			test.change(t, path)
			inventory := metadataInventory(t, dir, opts)
			before := snapshotDiscoveryDirectory(t, path)

			got, err := loadMetadata(
				context.Background(), dir, inventory, opts.Budget,
			)
			if got != nil || !errors.Is(err, test.want) {
				t.Fatalf("metadata=%v error=%v", got, err)
			}
			assertDiscoveryUnchanged(t, dir, opts, path, before)
		})
	}
}

func TestLoadMetadataValidatesIdentityBeforeOpeningSemantics(t *testing.T) {
	dir, opts, path, _ := metadataLoadFixture(t)
	data := encodedLoadIdentity(t)
	data[0] ^= 1
	writeDiscoveryFile(t, path, "IDENTITY", data)
	inventory := metadataInventory(t, dir, opts)
	before := snapshotDiscoveryDirectory(t, path)

	access := metadataLoadAccess(dir)
	originalOpen := access.open
	var opened []string
	access.open = func(name string) (metadataReadFile, error) {
		opened = append(opened, name)
		return originalOpen(name)
	}

	got, err := loadMetadataWith(
		context.Background(), access, inventory, opts.Budget,
	)
	if got != nil || !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("metadata=%v error=%v", got, err)
	}
	if len(opened) != 1 || opened[0] != "IDENTITY" {
		t.Fatalf("opened files: %v", opened)
	}
	assertDiscoveryUnchanged(t, dir, opts, path, before)
}

func TestLoadMetadataReservesBeforeOpening(t *testing.T) {
	dir, opts, path, inventory := metadataLoadFixture(t)
	before := snapshotDiscoveryDirectory(t, path)
	budget := storageBudgetForTest(t, SemanticsSize-1, 1)

	access := metadataLoadAccess(dir)
	access.open = func(string) (metadataReadFile, error) {
		t.Fatal("opened a file before scratch capacity was available")
		return nil, nil
	}

	got, err := loadMetadataWith(
		context.Background(), access, inventory, budget,
	)
	if got != nil || !errors.Is(err, resource.ErrExhausted) {
		t.Fatalf("metadata=%v error=%v", got, err)
	}
	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("failed reservation changed accounting")
	}
	assertDiscoveryUnchanged(t, dir, opts, path, before)
}

func TestLoadMetadataReadAndCleanupFailures(t *testing.T) {
	injected := errors.New("injected metadata failure")
	tests := []struct {
		name string
		mode string
		want error
	}{
		{"partial read error", "partial", injected},
		{"complete read error", "complete", injected},
		{"short read without error", "short", io.ErrUnexpectedEOF},
		{"descriptor inspection", "info", injected},
		{"close failure", "close", injected},
		{"open returns handle and error", "open", injected},
		{"cancellation during read", "cancel", context.Canceled},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir, opts, path, inventory := metadataLoadFixture(t)
			before := snapshotDiscoveryDirectory(t, path)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			access := metadataLoadAccess(dir)
			originalOpen := access.open
			opens, closes := 0, 0
			access.open = func(name string) (metadataReadFile, error) {
				file, err := originalOpen(name)
				if err != nil {
					return file, err
				}
				opens++
				wrapped := &metadataFaultFile{
					metadataReadFile: file,
					close: func() error {
						closes++
						err := file.Close()
						if test.mode == "close" {
							return errors.Join(err, injected)
						}
						return err
					},
				}
				if test.mode == "open" {
					return wrapped, injected
				}
				if test.mode == "info" {
					wrapped.info = func() (filesystem.FileInfo, error) {
						return filesystem.FileInfo{}, injected
					}
				}
				wrapped.read = func(dst []byte, offset int64) (int, error) {
					if opts.Budget.UsedBytes() != SemanticsSize ||
						opts.Budget.Outstanding() != 1 {
						t.Fatal("metadata scratch is not fully accounted")
					}
					switch test.mode {
					case "partial":
						return 1, injected
					case "complete":
						n, err := file.ReadAt(dst, offset)
						return n, errors.Join(err, injected)
					case "short":
						return 1, nil
					case "cancel":
						cancel()
						return file.ReadAt(dst, offset)
					default:
						return file.ReadAt(dst, offset)
					}
				}
				return wrapped, nil
			}

			got, err := loadMetadataWith(ctx, access, inventory, opts.Budget)
			if got != nil || !errors.Is(err, test.want) {
				t.Fatalf("metadata=%v error=%v", got, err)
			}
			if opens != closes {
				t.Fatalf("opened=%d closed=%d", opens, closes)
			}
			assertDiscoveryUnchanged(t, dir, opts, path, before)
		})
	}
}

func TestLoadMetadataDetectsChangedTargets(t *testing.T) {
	for _, mode := range []string{
		"descriptor size",
		"published identity",
		"identity changes during semantics read",
	} {
		t.Run(mode, func(t *testing.T) {
			dir, opts, path, inventory := metadataLoadFixture(t)
			before := snapshotDiscoveryDirectory(t, path)
			access := metadataLoadAccess(dir)
			originalOpen, originalStat := access.open, access.stat
			semanticsRead := false

			access.open = func(name string) (metadataReadFile, error) {
				file, err := originalOpen(name)
				if err != nil {
					return file, err
				}
				wrapped := &metadataFaultFile{metadataReadFile: file}
				if mode == "descriptor size" {
					wrapped.info = func() (filesystem.FileInfo, error) {
						info, err := file.Info()
						info.Size++
						return info, err
					}
				}
				wrapped.read = func(dst []byte, offset int64) (int, error) {
					n, err := file.ReadAt(dst, offset)
					if name == "SEMANTICS" {
						semanticsRead = true
					}
					return n, err
				}
				return wrapped, nil
			}
			access.stat = func(name string) (filesystem.FileInfo, error) {
				info, err := originalStat(name)
				if name == "IDENTITY" &&
					(mode == "published identity" ||
						(mode == "identity changes during semantics read" &&
							semanticsRead)) {
					info.Identity = inventory.semantics.info.Identity
				}
				return info, err
			}

			got, err := loadMetadataWith(
				context.Background(), access, inventory, opts.Budget,
			)
			if got != nil || !errors.Is(err, ErrRecoveryTargetChanged) {
				t.Fatalf("metadata=%v error=%v", got, err)
			}
			assertDiscoveryUnchanged(t, dir, opts, path, before)
		})
	}
}

func TestLoadMetadataCanceledBeforeOpening(t *testing.T) {
	dir, opts, path, inventory := metadataLoadFixture(t)
	before := snapshotDiscoveryDirectory(t, path)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	access := metadataLoadAccess(dir)
	access.open = func(string) (metadataReadFile, error) {
		t.Fatal("opened a file after cancellation")
		return nil, nil
	}
	got, err := loadMetadataWith(ctx, access, inventory, opts.Budget)
	if got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("metadata=%v error=%v", got, err)
	}
	assertDiscoveryUnchanged(t, dir, opts, path, before)
}

type metadataFaultFile struct {
	metadataReadFile
	read  func([]byte, int64) (int, error)
	info  func() (filesystem.FileInfo, error)
	close func() error
}

func (f *metadataFaultFile) ReadAt(dst []byte, offset int64) (int, error) {
	if f.read != nil {
		return f.read(dst, offset)
	}
	return f.metadataReadFile.ReadAt(dst, offset)
}

func (f *metadataFaultFile) Info() (filesystem.FileInfo, error) {
	if f.info != nil {
		return f.info()
	}
	return f.metadataReadFile.Info()
}

func (f *metadataFaultFile) Close() error {
	if f.close != nil {
		return f.close()
	}
	return f.metadataReadFile.Close()
}

func metadataLoadAccess(dir *filesystem.Directory) metadataReadAccess {
	return metadataReadAccess{
		open: func(name string) (metadataReadFile, error) {
			return dir.OpenRegular(name, filesystem.AccessReadOnly)
		},
		stat: dir.StatRegular,
	}
}

func metadataLoadFixture(
	t *testing.T,
) (*filesystem.Directory, Options, string, *directoryInventory) {
	t.Helper()
	dir, opts, path := discoveryFixture(t)
	opts.Budget = storageBudgetForTest(t, SemanticsSize, 1)

	writeDiscoveryFile(t, path, "IDENTITY", encodedLoadIdentity(t))
	writeDiscoveryFile(t, path, "SEMANTICS", encodedLoadSemantics(t))

	// Discovery checks presence and length accounting here.
	// WAL content validation belongs to the later scanner phase.
	writeDiscoveryFile(
		t, path, "00000000000000000001.wal", make([]byte, 80),
	)
	return dir, opts, path, metadataInventory(t, dir, opts)
}

func metadataInventory(
	t *testing.T,
	dir *filesystem.Directory,
	opts Options,
) *directoryInventory {
	t.Helper()
	inventory, err := inspectDirectory(context.Background(), dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	return inventory
}

func metadataLoadID() [16]byte {
	var id [16]byte
	id[15] = 1
	return id
}

func encodedLoadIdentity(t *testing.T) []byte {
	t.Helper()
	data := make([]byte, IdentitySize)
	if _, err := EncodeIdentity(data, Identity{
		Mode: ModeStandalone, DatabaseID: metadataLoadID(),
	}); err != nil {
		t.Fatal(err)
	}
	return data
}

func encodedLoadSemantics(t *testing.T) []byte {
	t.Helper()
	data := make([]byte, SemanticsSize)
	if _, err := EncodeSemantics(data, Semantics{
		ProfileID: supportedProfile, DatabaseID: metadataLoadID(),
	}); err != nil {
		t.Fatal(err)
	}
	return data
}
