//go:build linux

package filesystem

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"

	"golang.org/x/sys/unix"
)

func TestFileLifecycleAndPositionedIO(t *testing.T) {
	path := t.TempDir()
	directory := acquireForTest(t, path)
	file := createFileForTest(t, directory, "data")

	if n, err := file.WriteAt([]byte("abcdef"), 0); n != 6 || err != nil {
		t.Fatalf("write: n=%d error=%v", n, err)
	}
	if n, err := file.WriteAt([]byte("XY"), 2); n != 2 || err != nil {
		t.Fatalf("overwrite: n=%d error=%v", n, err)
	}

	var dst [8]byte
	n, err := file.ReadAt(dst[:], 0)
	if n != 6 || !errors.Is(err, io.EOF) ||
		string(dst[:n]) != "abXYef" {
		t.Fatalf("read: n=%d error=%v bytes=%q", n, err, dst[:n])
	}

	position, err := unix.Seek(file.fd, 0, io.SeekCurrent)
	if err != nil || position != 0 {
		t.Fatalf("position changed: position=%d error=%v", position, err)
	}

	before, err := file.Info()
	if err != nil || before.Size != 6 {
		t.Fatalf("info=%+v error=%v", before, err)
	}
	named, err := directory.StatRegular("data")
	if err != nil || !before.Identity.Same(named.Identity) {
		t.Fatalf("named info=%+v error=%v", named, err)
	}

	if err := file.Truncate(3); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := directory.Sync(); err != nil {
		t.Fatal(err)
	}
	after, err := file.Info()
	if err != nil || after.Size != 3 ||
		!after.Identity.Same(before.Identity) {
		t.Fatalf("truncated info=%+v error=%v", after, err)
	}

	if err := directory.Close(); !errors.Is(err, ErrOpenFiles) {
		t.Fatalf("directory closed with live child: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if directory.children != 0 {
		t.Fatalf("remaining children=%d", directory.children)
	}
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSafeNamesAccessAndExclusiveCreation(t *testing.T) {
	path := t.TempDir()
	directory := acquireForTest(t, path)

	for _, name := range []string{
		"", ".", "..", "LOCK", "../data", "/tmp/data",
		"nested/data", `nested\data`, "bad\x00name",
	} {
		if _, err := directory.StatRegular(name); !errors.Is(err, ErrInvalidName) {
			t.Fatalf("stat name %q: %v", name, err)
		}
		if file, err := directory.OpenRegular(name, AccessReadOnly); file != nil || !errors.Is(err, ErrInvalidName) {
			t.Fatalf("open name %q: %v", name, err)
		}
		if file, err := directory.CreateExclusive(name); file != nil || !errors.Is(err, ErrInvalidName) {
			t.Fatalf("create name %q: %v", name, err)
		}
		if err := directory.RemoveRegular(name, FileIdentity{}); !errors.Is(err, ErrInvalidName) {
			t.Fatalf("remove name %q: %v", name, err)
		}
	}

	if file, err := directory.OpenRegular("missing", 0); file != nil || !errors.Is(err, ErrInvalidAccess) {
		t.Fatalf("invalid access: %v", err)
	}
	if file, err := directory.OpenRegular("missing", AccessReadWrite); file != nil || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}

	file := createFileForTest(t, directory, "data")
	if _, err := file.WriteAt([]byte("preserve"), 0); err != nil {
		t.Fatal(err)
	}
	if other, err := directory.CreateExclusive("data"); other != nil || !errors.Is(err, fs.ErrExist) {
		t.Fatalf("exclusive collision: %v", err)
	}
	content, err := os.ReadFile(filepath.Join(path, "data"))
	if err != nil || string(content) != "preserve" {
		t.Fatalf("collision modified file: content=%q error=%v", content, err)
	}

	info, err := os.Stat(filepath.Join(path, "data"))
	if err != nil || info.Mode().Perm()&0077 != 0 {
		t.Fatalf("creation permissions: info=%v error=%v", info, err)
	}
	flags, err := unix.FcntlInt(uintptr(file.fd), unix.F_GETFL, 0)
	if err != nil || flags&unix.O_APPEND != 0 {
		t.Fatalf("file flags=%#x error=%v", flags, err)
	}
	flags, err = unix.FcntlInt(uintptr(file.fd), unix.F_GETFD, 0)
	if err != nil || flags&unix.FD_CLOEXEC == 0 {
		t.Fatalf("descriptor flags=%#x error=%v", flags, err)
	}
}

func TestChildNonRegularFiles(t *testing.T) {
	path := t.TempDir()
	directory := acquireForTest(t, path)

	if err := os.Mkdir(filepath.Join(path, "subdir"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(filepath.Join(path, "fifo"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("missing-target", filepath.Join(path, "link")); err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{"subdir", "fifo", "link"} {
		if _, err := directory.StatRegular(name); !errors.Is(err, ErrNotRegular) {
			t.Fatalf("stat %q: %v", name, err)
		}
		if file, err := directory.OpenRegular(name, AccessReadWrite); file != nil || !errors.Is(err, ErrNotRegular) {
			t.Fatalf("open %q: %v", name, err)
		}
		if file, err := directory.CreateExclusive(name); file != nil || !errors.Is(err, fs.ErrExist) {
			t.Fatalf("create %q: %v", name, err)
		}
	}
}

func TestReadOnlyAndInvalidOffsets(t *testing.T) {
	directory := acquireForTest(t, t.TempDir())
	file := createFileForTest(t, directory, "data")
	readOnly, err := directory.OpenRegular("data", AccessReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := readOnly.Close(); err != nil {
			t.Error(err)
		}
	})

	if n, err := readOnly.WriteAt([]byte("x"), 0); n != 0 || !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("read-only write: n=%d error=%v", n, err)
	}
	if err := readOnly.Truncate(0); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("read-only truncate: %v", err)
	}

	const maximum = int64(1<<63 - 1)
	for _, offset := range []int64{-1, maximum} {
		if n, err := file.ReadAt(make([]byte, 2), offset); n != 0 || !errors.Is(err, ErrInvalidOffset) {
			t.Fatalf("invalid read offset: n=%d error=%v", n, err)
		}
		if n, err := file.WriteAt([]byte("xx"), offset); n != 0 || !errors.Is(err, ErrInvalidOffset) {
			t.Fatalf("invalid write offset: n=%d error=%v", n, err)
		}
	}
	if err := file.Truncate(-1); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("negative size: %v", err)
	}
	if n, err := file.ReadAt(nil, maximum); n != 0 || err != nil {
		t.Fatalf("empty read: n=%d error=%v", n, err)
	}
	if n, err := file.WriteAt(nil, maximum); n != 0 || err != nil {
		t.Fatalf("empty write: n=%d error=%v", n, err)
	}
}

func TestFileIdentitiesAndRemoval(t *testing.T) {
	path := t.TempDir()
	directory := acquireForTest(t, path)
	file := createFileForTest(t, directory, "original")
	if err := os.Link(
		filepath.Join(path, "original"), filepath.Join(path, "alias"),
	); err != nil {
		t.Fatal(err)
	}

	original, err := file.Info()
	if err != nil {
		t.Fatal(err)
	}
	alias, err := directory.StatRegular("alias")
	if err != nil || !alias.Identity.Same(original.Identity) {
		t.Fatalf("hard-link identity: %+v %v", alias, err)
	}

	if (FileIdentity{}).Same(FileIdentity{}) ||
		original.Identity.Same(FileIdentity{}) {
		t.Fatal("invalid identity compared equal")
	}
	zeroNumbers := FileIdentity{valid: true}
	if !zeroNumbers.Same(zeroNumbers) {
		t.Fatal("validity incorrectly inferred from numeric fields")
	}
	changedDevice := original.Identity
	changedDevice.device++
	changedInode := original.Identity
	changedInode.inode++
	if original.Identity.Same(changedDevice) ||
		original.Identity.Same(changedInode) {
		t.Fatal("different identity compared equal")
	}

	if err := directory.RemoveRegular("alias", FileIdentity{}); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("invalid expected identity: %v", err)
	}
	if err := directory.RemoveRegular("alias", changedInode); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("mismatched expected identity: %v", err)
	}
	if _, err := directory.StatRegular("alias"); err != nil {
		t.Fatal("failed removal changed alias")
	}
	if err := directory.RemoveRegular("alias", original.Identity); err != nil {
		t.Fatal(err)
	}
	if _, err := directory.StatRegular("alias"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("alias remains: %v", err)
	}
	if _, err := file.Info(); err != nil {
		t.Fatalf("removing alias invalidated open file: %v", err)
	}
}

func TestBoundedRepeatedEnumeration(t *testing.T) {
	path := t.TempDir()
	directory := acquireForTest(t, path)
	want := []string{"LOCK"}

	for index := 0; index < 70; index++ {
		name := fmt.Sprintf("unknown-%03d", index)
		if err := os.WriteFile(filepath.Join(path, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
		want = append(want, name)
	}
	if err := os.Mkdir(filepath.Join(path, "subdir"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("absent", filepath.Join(path, "link")); err != nil {
		t.Fatal(err)
	}
	want = append(want, "subdir", "link")
	sort.Strings(want)

	for repeat := 0; repeat < 3; repeat++ {
		names, err := directory.ReadEntries(uint64(len(want)))
		if err != nil {
			t.Fatal(err)
		}
		sort.Strings(names)
		if !reflect.DeepEqual(names, want) {
			t.Fatalf("entries=%v want=%v", names, want)
		}
	}

	for _, limit := range []uint64{0, uint64(len(want) - 1), ^uint64(0)} {
		names, err := directory.ReadEntries(limit)
		if names != nil || !errors.Is(err, ErrEntryLimitExceeded) {
			t.Fatalf("limit=%d names=%v error=%v", limit, names, err)
		}
	}
	if directory.children != 0 {
		t.Fatal("enumeration retained a child descriptor")
	}
}

func TestDirectoryOperationsRemainAnchoredAfterRename(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "database")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	directory := acquireForTest(t, path)

	moved := filepath.Join(root, "moved")
	if err := os.Rename(path, moved); err != nil {
		t.Fatal(err)
	}
	file := createFileForTest(t, directory, "anchored")
	if _, err := file.WriteAt([]byte("x"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(moved, "anchored")); err != nil {
		t.Fatal(err)
	}
	names, err := directory.ReadEntries(2)
	if err != nil || len(names) != 2 {
		t.Fatalf("anchored enumeration: names=%v error=%v", names, err)
	}
}

func TestInjectedIOProgressAndSynchronization(t *testing.T) {
	directory := acquireForTest(t, t.TempDir())
	file := createFileForTest(t, directory, "data")
	injected := errors.New("injected I/O error")

	readCalls := 0
	file.ops.readAt = func(fd int, dst []byte, offset int64) (int, error) {
		readCalls++
		switch readCalls {
		case 1:
			if offset != 10 {
				t.Fatalf("first read offset=%d", offset)
			}
			copy(dst, "ab")
			return 2, nil
		case 2:
			if offset != 12 {
				t.Fatalf("second read offset=%d", offset)
			}
			copy(dst, "c")
			return 1, injected
		default:
			t.Fatal("read retried after failure")
			return 0, injected
		}
	}
	var dst [5]byte
	n, err := file.ReadAt(dst[:], 10)
	if n != 3 || !errors.Is(err, injected) || string(dst[:n]) != "abc" {
		t.Fatalf("partial read: n=%d error=%v bytes=%q", n, err, dst[:n])
	}

	for _, test := range []struct {
		n    int
		err  error
		want error
	}{
		{0, injected, injected},
		{2, injected, injected},
		{4, injected, injected},
		{0, nil, io.ErrShortWrite},
		{2, nil, io.ErrShortWrite},
		{4, nil, nil},
	} {
		calls := 0
		file.ops.writeAt = func(fd int, src []byte, offset int64) (int, error) {
			calls++
			return test.n, test.err
		}
		n, err := file.WriteAt([]byte("abcd"), 0)
		if n != test.n || !errors.Is(err, test.want) || calls != 1 {
			t.Fatalf("write: n=%d error=%v calls=%d", n, err, calls)
		}
	}

	file.ops.sync = func(int) error { return injected }
	if err := file.Sync(); !errors.Is(err, injected) {
		t.Fatalf("file sync: %v", err)
	}
	directory.syncFD = func(int) error { return injected }
	if err := directory.Sync(); !errors.Is(err, injected) {
		t.Fatalf("directory sync: %v", err)
	}
	file.ops.truncate = func(int, int64) error { return injected }
	if err := file.Truncate(1); !errors.Is(err, injected) {
		t.Fatalf("truncate: %v", err)
	}
}

func TestFileCloseFailureReleasesChildWithoutSync(t *testing.T) {
	directory := acquireForTest(t, t.TempDir())
	file := createFileForTest(t, directory, "data")
	injected := errors.New("injected close error")
	calls := 0

	file.ops.sync = func(int) error {
		t.Error("close unexpectedly synchronized file")
		return nil
	}
	file.ops.close = func(fd int) error {
		calls++
		return errors.Join(unix.Close(fd), injected)
	}

	if err := file.Close(); !errors.Is(err, injected) {
		t.Fatalf("close: %v", err)
	}
	if directory.children != 0 || file.live() {
		t.Fatal("failed close retained child ownership")
	}
	if err := file.Close(); err != nil || calls != 1 {
		t.Fatalf("repeated close: error=%v calls=%d", err, calls)
	}
	if _, err := file.Info(); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed file info: %v", err)
	}
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestZeroValueFile(t *testing.T) {
	var file File
	if n, err := file.ReadAt(nil, 0); n != 0 || !errors.Is(err, ErrClosed) {
		t.Fatalf("zero read: n=%d error=%v", n, err)
	}
	if n, err := file.WriteAt(nil, 0); n != 0 || !errors.Is(err, ErrClosed) {
		t.Fatalf("zero write: n=%d error=%v", n, err)
	}
	if _, err := file.Info(); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if err := file.Sync(); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if err := file.Truncate(0); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	var absent *File
	if err := absent.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestEnumerationFailureReturnsNoPartialList(t *testing.T) {
	injected := errors.New("injected enumeration error")
	reader := &scriptedEntryReader{
		batches: [][]string{{"first"}, {"second"}},
		failAt:  2,
		failure: injected,
	}
	names, err := readEntryNames(reader, 10)
	if names != nil || !errors.Is(err, injected) {
		t.Fatalf("names=%v error=%v", names, err)
	}

	reader = &scriptedEntryReader{
		batches: [][]string{{"one", "two", "three"}},
	}
	names, err = readEntryNames(reader, 2)
	if names != nil || !errors.Is(err, ErrEntryLimitExceeded) {
		t.Fatalf("overflow names=%v error=%v", names, err)
	}
	if reader.requests[0] != 3 {
		t.Fatalf("overflow probe size=%d", reader.requests[0])
	}
}

type scriptedEntryReader struct {
	batches  [][]string
	calls    int
	requests []int
	failAt   int
	failure  error
}

func (r *scriptedEntryReader) Readdirnames(n int) ([]string, error) {
	r.requests = append(r.requests, n)
	r.calls++

	var batch []string
	if r.calls <= len(r.batches) {
		batch = r.batches[r.calls-1]
	}
	if r.calls == r.failAt {
		return batch, r.failure
	}
	if r.calls > len(r.batches) {
		return nil, io.EOF
	}
	return batch, nil
}

func createFileForTest(
	t *testing.T,
	directory *Directory,
	name string,
) *File {
	t.Helper()
	file, err := directory.CreateExclusive(name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := file.Close(); err != nil {
			t.Errorf("file cleanup: %v", err)
		}
	})
	return file
}
