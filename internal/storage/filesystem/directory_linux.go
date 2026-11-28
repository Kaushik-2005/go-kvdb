//go:build linux

package filesystem

import (
	"errors"
	"fmt"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// ReadEntries returns every entry name, including LOCK and unknown names.
//
// Each call starts from a fresh directory description. It uses bounded
// batches and returns no partial list on failure. Zero and unrepresentable
// limits return ErrEntryLimitExceeded.
func (d *Directory) ReadEntries(maxEntries uint64) (
	names []string,
	err error,
) {
	if !d.live() {
		return nil, ErrClosed
	}
	if err := validateEntryLimit(maxEntries); err != nil {
		return nil, err
	}
	if d.children == ^uint64(0) {
		return nil, ErrOpenFiles
	}

	// Opening "." relative to the owned descriptor establishes an independent
	// enumeration position. dup would share the original position.
	fd, err := openLinuxAt(
		d.dirFD, ".",
		unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|
			unix.O_CLOEXEC|unix.O_NONBLOCK,
		0,
	)
	if err != nil {
		return nil, fmt.Errorf("open directory enumeration: %w", err)
	}

	reader := os.NewFile(uintptr(fd), "database directory enumeration")
	if reader == nil {
		closeErr := unix.Close(fd)
		return nil, errors.Join(
			ErrClosed, closeErr,
		)
	}

	d.children++
	defer func() {
		closeErr := reader.Close()
		d.children--
		if closeErr != nil {
			names = nil
			err = errors.Join(
				err, fmt.Errorf("close directory enumeration: %w", closeErr),
			)
		}
	}()

	names, err = readEntryNames(reader, maxEntries)
	if err != nil {
		return nil, fmt.Errorf("enumerate directory: %w", err)
	}
	return names, nil
}

// StatRegular inspects a safe child name without following symbolic links.
func (d *Directory) StatRegular(name string) (FileInfo, error) {
	if !d.live() {
		return FileInfo{}, ErrClosed
	}
	if err := validateChildName(name); err != nil {
		return FileInfo{}, err
	}

	var stat unix.Stat_t
	if err := statLinuxNoFollow(d.dirFD, name, &stat); err != nil {
		return FileInfo{}, fmt.Errorf("inspect child %q: %w", name, err)
	}
	return infoFromLinuxStat(&stat)
}

// OpenRegular opens an existing regular file without creation or truncation.
func (d *Directory) OpenRegular(
	name string,
	access AccessMode,
) (*File, error) {
	if !d.live() {
		return nil, ErrClosed
	}
	if access != AccessReadOnly && access != AccessReadWrite {
		return nil, ErrInvalidAccess
	}

	before, err := d.StatRegular(name)
	if err != nil {
		return nil, err
	}
	if d.children == ^uint64(0) {
		return nil, ErrOpenFiles
	}

	flags := unix.O_RDONLY
	if access == AccessReadWrite {
		flags = unix.O_RDWR
	}
	flags |= unix.O_NOFOLLOW | unix.O_CLOEXEC | unix.O_NONBLOCK

	fd, err := openLinuxAt(d.dirFD, name, flags, 0)
	if err != nil {
		return nil, fmt.Errorf("open child %q: %w", name, err)
	}

	return d.adoptLinuxFile(
		fd, name, access == AccessReadWrite, false, before.Identity,
	)
}

// CreateExclusive creates a new regular file with initial permissions 0600,
// subject to umask. Existing names are never opened or replaced.
func (d *Directory) CreateExclusive(name string) (*File, error) {
	if !d.live() {
		return nil, ErrClosed
	}
	if err := validateChildName(name); err != nil {
		return nil, err
	}
	if d.children == ^uint64(0) {
		return nil, ErrOpenFiles
	}

	fd, err := openLinuxAt(
		d.dirFD, name,
		unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|
			unix.O_CLOEXEC|unix.O_NONBLOCK,
		0600,
	)
	if err != nil {
		return nil, fmt.Errorf("create child %q: %w", name, err)
	}

	// A later validation failure preserves the created directory entry.
	return d.adoptLinuxFile(fd, name, true, true, FileIdentity{})
}

// RemoveRegular unlinks one validated regular-file name.
//
// It does not follow symlinks or synchronize the directory. Identity
// checking is not atomic against unsupported concurrent external replacement.
func (d *Directory) RemoveRegular(
	name string,
	expected FileIdentity,
) error {
	if !d.live() {
		return ErrClosed
	}
	if err := validateChildName(name); err != nil {
		return err
	}
	if !expected.valid {
		return ErrIdentityMismatch
	}

	current, err := d.StatRegular(name)
	if err != nil {
		return err
	}
	if !current.Identity.Same(expected) {
		return ErrIdentityMismatch
	}
	if err := unix.Unlinkat(d.dirFD, name, 0); err != nil {
		return fmt.Errorf("remove child %q: %w", name, err)
	}
	return nil
}

func (d *Directory) adoptLinuxFile(
	fd int,
	name string,
	writable bool,
	created bool,
	expected FileIdentity,
) (file *File, err error) {
	defer func() {
		if file == nil {
			if closeErr := unix.Close(fd); closeErr != nil {
				err = errors.Join(
					err,
					fmt.Errorf("close unsuccessful child open: %w", closeErr),
				)
			}
		}
	}()

	opened, err := linuxFileInfo(fd)
	if err != nil {
		return nil, err
	}
	if expected.valid && !opened.Identity.Same(expected) {
		return nil, ErrIdentityMismatch
	}

	named, err := d.StatRegular(name)
	if err != nil {
		return nil, err
	}
	if !named.Identity.Same(opened.Identity) {
		return nil, ErrIdentityMismatch
	}

	file = &File{
		directory:   d,
		fd:          fd,
		name:        name,
		writable:    writable,
		created:     created,
		initialized: true,
		ops: fileOperations{
			readAt:   linuxReadAt,
			writeAt:  linuxWriteAt,
			info:     linuxFileInfo,
			truncate: unix.Ftruncate,
			sync:     unix.Fsync,
			close:    unix.Close,
		},
	}
	d.children++
	return file, nil
}

func linuxFileInfo(fd int) (FileInfo, error) {
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		return FileInfo{}, err
	}
	return infoFromLinuxStat(&stat)
}

func infoFromLinuxStat(stat *unix.Stat_t) (FileInfo, error) {
	if stat.Mode&unix.S_IFMT != unix.S_IFREG {
		return FileInfo{}, ErrNotRegular
	}
	return FileInfo{
		Identity: FileIdentity{
			device: uint64(stat.Dev),
			inode:  uint64(stat.Ino),
			valid:  true,
		},
		Size: stat.Size,
	}, nil
}

func linuxReadAt(fd int, dst []byte, offset int64) (int, error) {
	for {
		n, err := unix.Pread(fd, dst, offset)
		if n <= 0 && errors.Is(err, unix.EINTR) {
			continue
		}
		// Unix reports -1 on some failures; Go APIs report zero progress.
		if n < 0 {
			n = 0
		}
		return n, err
	}
}

func linuxWriteAt(fd int, src []byte, offset int64) (int, error) {
	for {
		n, err := unix.Pwrite(fd, src, offset)
		if n <= 0 && errors.Is(err, unix.EINTR) {
			continue
		}
		if n < 0 {
			n = 0
		}
		return n, err
	}
}

type entryNameReader interface {
	Readdirnames(int) ([]string, error)
}

func validateEntryLimit(limit uint64) error {
	maxInt := uint64(^uint(0) >> 1)
	if limit == 0 || limit > maxInt {
		return ErrEntryLimitExceeded
	}
	return nil
}

func readEntryNames(reader entryNameReader, limit uint64) ([]string, error) {
	if err := validateEntryLimit(limit); err != nil {
		return nil, err
	}

	var names []string
	for {
		remaining := limit - uint64(len(names))
		batchSize := 64
		if remaining < uint64(batchSize) {
			// Include one probe entry to distinguish exact fit from overflow.
			batchSize = int(remaining) + 1
		}

		batch, err := reader.Readdirnames(batchSize)
		if uint64(len(batch)) > remaining {
			return nil, ErrEntryLimitExceeded
		}
		names = append(names, batch...)

		if err != nil {
			if errors.Is(err, io.EOF) {
				return names, nil
			}
			return nil, err
		}
		if len(batch) == 0 {
			return nil, io.ErrNoProgress
		}
	}
}
