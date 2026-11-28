package filesystem

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"
)

var (
	// ErrInvalidName identifies an unsafe or prohibited child name.
	ErrInvalidName = errors.New("filesystem: invalid child name")

	// ErrInvalidAccess identifies an unsupported access mode.
	ErrInvalidAccess = errors.New("filesystem: invalid access mode")

	// ErrClosed identifies a nil, zero-value, or closed handle.
	ErrClosed = errors.New("filesystem: closed handle")

	// ErrEntryLimitExceeded identifies an exceeded or invalid entry limit.
	ErrEntryLimitExceeded = errors.New("filesystem: directory entry limit exceeded")

	//ErrInvalidOffset identifies negative or overflowing positioned I/O.
	ErrInvalidOffset = errors.New("filesystem: invalid offset")

	// ErrInvalidSize identifies a negative truncation size.
	ErrInvalidSize = errors.New("filesystem: invalid size")
)

// AccessMode restricts ordinary opening to supported to supported access patterns.
type AccessMode uint8

const (
	// AccessReadOnly opens an existing file for reading.
	AccessReadOnly AccessMode = iota + 1

	// AccessReadWrite opens an existing file for reading and writing.
	AccessReadWrite
)

// FileIdentity identifies a filesystem object under the ownership assumptions.
//
// Identity does not establish content integrity or prevent inode reuse.
type FileIdentity struct {
	device uint64
	inode  uint64
	valid  bool
}

// Same reports whether both identifies are valid and identify the same object.
func (id FileIdentity) Same(other FileIdentity) bool {
	return id.valid && other.valid && id.device == other.device && id.inode == other.inode
}

// FileInfo contains descriptor or directory-entry metadata.
type FileInfo struct {
	Identity FileIdentity
	Size     int64
}

// File owns one regular-file descriptor and borrows directory ownership.
//
// File is single-owner and must not be copied.
type File struct {
	noCopy noCopy

	directory *Directory
	fd        int
	name      string
	writable  bool
	created   bool

	initialized bool
	closed      bool

	ops fileOperations

	publicationAttempted bool
}

// These narrow boundaries preserve syscall progress and permit fault injection.
type fileOperations struct {
	readAt   func(int, []byte, int64) (int, error)
	writeAt  func(int, []byte, int64) (int, error)
	info     func(int) (FileInfo, error)
	truncate func(int, int64) error
	sync     func(int) error
	close    func(int) error
}

func (d *Directory) live() bool {
	return d != nil && d.initialized && !d.closed
}

func (f *File) live() bool {
	return f != nil && f.initialized && !f.closed && f.directory.live()
}

// Sync explicitly synchronizes directory metadata.
// It does not synchronize child-file contents.
func (d *Directory) Sync() error {
	if !d.live() {
		return ErrClosed
	}
	if err := d.syncFD(d.dirFD); err != nil {
		return fmt.Errorf("synchronize directory: %w", err)
	}
	return nil
}

// ReadAt fills dst or returns the actual progress and an error.
//
// The descriptor's sequential offset in unchanged. A short read at EOF
// returns io.EOF. No source bytes are retained.
func (f *File) ReadAt(dst []byte, offset int64) (int, error) {
	if !f.live() {
		return 0, ErrClosed
	}
	if err := validatePosition(offset, len(dst)); err != nil {
		return 0, err
	}

	total := 0
	for total < len(dst) {
		n, err := f.ops.readAt(
			f.fd, dst[total:], offset+int64(total),
		)
		total += n
		if err != nil {
			return total, fmt.Errorf("read %q: %w", f.name, err)
		}
		if n == 0 {
			return total, io.EOF
		}
	}
	return total, nil
}

// WriteAt performs a positioned write and preserves its actual progress.
//
// A short write without an OS error becomes io.ErrShortWrite. It does not
// retry a partially completed write, synchronize, or repair the file.
func (f *File) WriteAt(src []byte, offset int64) (int, error) {
	if !f.live() {
		return 0, ErrClosed
	}
	if !f.writable {
		return 0, fs.ErrPermission
	}
	if err := validatePosition(offset, len(src)); err != nil {
		return 0, err
	}
	if len(src) == 0 {
		return 0, nil
	}

	n, err := f.ops.writeAt(f.fd, src, offset)
	if err != nil {
		return n, fmt.Errorf("write %q: %w", f.name, err)
	}
	if n != len(src) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

// Info returns description-based regular-file metadata.
func (f *File) Info() (FileInfo, error) {
	if !f.live() {
		return FileInfo{}, ErrClosed
	}
	info, err := f.ops.info(f.fd)
	if err != nil {
		return FileInfo{}, fmt.Errorf("inspect %q: %w", f.name, err)
	}
	return info, nil
}

// Truncate explicitly changes file size through a writable handle.
// It does not synchronize the resulting change.
func (f *File) Truncate(size int64) error {
	if !f.live() {
		return ErrClosed
	}
	if !f.writable {
		return fs.ErrPermission
	}
	if size < 0 {
		return ErrInvalidSize
	}
	if err := f.ops.truncate(f.fd, size); err != nil {
		return fmt.Errorf("truncate %q: %w", f.name, err)
	}
	return nil
}

// Sync explicitly synchronizes file contains and metadata.
// It does not synchronize the containing directory.
func (f *File) Sync() error {
	if !f.live() {
		return ErrClosed
	}
	if err := f.ops.sync(f.fd); err != nil {
		return fmt.Errorf("synchronize %q: %w", f.name, err)
	}
	return nil
}

// Close attempts descriptor closure exactly once without synchronizing.
//
// The handle is invalidated and its directory child count is released even
// when closure reports an error. Repeated close and zero values are harmless.
func (f *File) Close() error {
	if f == nil || !f.initialized || f.closed {
		return nil
	}

	directory, fd, name := f.directory, f.fd, f.name
	closeFD := f.ops.close

	f.fd = -1
	f.directory = nil
	f.initialized = false
	f.closed = true
	directory.children--

	if err := closeFD(fd); err != nil {
		return fmt.Errorf("close %q: %w", name, err)
	}
	return nil
}

func validateChildName(name string) error {
	if name == "" || name == "." || name == ".." || name == "LOCK" ||
		strings.ContainsAny(name, "/\\\x00") {
		return ErrInvalidName
	}
	return nil
}

func validatePosition(offset int64, size int) error {
	const maxOffset = int64(1<<63 - 1)
	if offset < 0 || uint64(size) > uint64(maxOffset-offset) {
		return ErrInvalidOffset
	}
	return nil
}
