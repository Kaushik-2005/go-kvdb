//go:build linux

package filesystem

import (
	"errors"
	"fmt"
	"strings"

	"golang.org/x/sys/unix"
)

// AcquireDirectory acquires exclusive ownership of an existing directory.
//
// It may create LOCK, but never truncates, removes, or replaces it.
// Ownership remains active until Directory.Close completes/
// All acquired descriptors are closed on unsuccessful acquisition.
func AcquireDirectory(path string) (directory *Directory, err error) {
	if path == "" {
		return nil, fmt.Errorf("open database directory: %w", unix.EINVAL)
	}

	// Preserve "/" while preventing a trailing slash from bypassing
	// O_NOFOLLOW for a final directory component that is a symlink.
	path = strings.TrimRight(path, "/")
	if path == "" {
		path = "/"
	}

	dirFD, err := openLinuxDirectory(path)
	if err != nil {
		return nil, fmt.Errorf("open database directory %q: %w", path, err)
	}
	lockFD := -1

	defer func() {
		if directory != nil {
			return
		}

		// Close directory resources first and the lock descriptor last.
		if closeErr := unix.Close(dirFD); closeErr != nil {
			err = errors.Join(
				err,
				fmt.Errorf("close failed acquisition directory: %w", closeErr),
			)
		}
		if lockFD >= 0 {
			if closeErr := unix.Close(lockFD); closeErr != nil {
				err = errors.Join(
					err,
					fmt.Errorf("close failed acquisition lock: %w", closeErr),
				)
			}
		}
	}()

	var before unix.Stat_t
	statErr := statLinuxNoFollow(dirFD, "LOCK", &before)

	baseFlags := unix.O_RDWR | unix.O_NOFOLLOW | unix.O_CLOEXEC | unix.O_NONBLOCK
	flags := baseFlags

	existed := statErr == nil
	switch {
	case existed:
		if before.Mode&unix.S_IFMT != unix.S_IFREG {
			return nil, fmt.Errorf("inspect LOCK: %w", ErrNotRegular)
		}
	case errors.Is(statErr, unix.ENOENT):
		// Create without replacing an existing entry.
		flags |= unix.O_CREAT | unix.O_EXCL
	default:
		return nil, fmt.Errorf("inspect LOCK: %w", statErr)
	}

	lockFD, err = openLinuxAt(dirFD, "LOCK", flags, 0600)
	if !existed && errors.Is(err, unix.EEXIST) {
		// Another initializer created LOCK after our inspection.
		// Inspect that entry before opening it without creation flags.
		if inspectErr := statLinuxNoFollow(dirFD, "LOCK", &before); inspectErr != nil {
			return nil, fmt.Errorf("inspect concurrently created LOCK: %w", inspectErr)
		}
		if before.Mode&unix.S_IFMT != unix.S_IFREG {
			return nil, fmt.Errorf("inspect concurrently created LOCK: %w", ErrNotRegular)
		}

		existed = true
		lockFD, err = openLinuxAt(dirFD, "LOCK", baseFlags, 0)
	}
	if err != nil {
		return nil, fmt.Errorf("open LOCK: %w", err)
	}

	var opened unix.Stat_t
	if err := unix.Fstat(lockFD, &opened); err != nil {
		return nil, fmt.Errorf("inspect opened LOCK: %w", err)
	}
	if opened.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, fmt.Errorf("inspect opened LOCK: %w", ErrNotRegular)
	}
	if existed && !sameLinuxFile(&before, &opened) {
		return nil, fmt.Errorf("open LOCK: %w", ErrIdentityMismatch)
	}

	for {
		err = unix.Flock(lockFD, unix.LOCK_EX|unix.LOCK_NB)
		if !errors.Is(err, unix.EINTR) {
			break
		}
	}
	if err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, fmt.Errorf(
				"acquire LOCK: %w: %w", ErrLockContended, err,
			)
		}
		return nil, fmt.Errorf("acquire LOCK: %w", err)
	}

	// Confirm that the published LOCK name still identifies our descriptor.
	var named unix.Stat_t
	if err := statLinuxNoFollow(dirFD, "LOCK", &named); err != nil {
		return nil, fmt.Errorf("reinspect LOCK: %w", err)
	}
	if named.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, fmt.Errorf("reinspect LOCK: %w", ErrNotRegular)
	}
	if !sameLinuxFile(&opened, &named) {
		return nil, fmt.Errorf("reinspect LOCK: %w", ErrIdentityMismatch)
	}

	return &Directory{
		dirFD:       dirFD,
		lockFD:      lockFD,
		initialized: true,
		closeFD:     unix.Close,
		syncFD:      unix.Fsync,
	}, nil
}

func openLinuxDirectory(path string) (int, error) {
	for {
		fd, err := unix.Open(
			path,
			unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK,
			0,
		)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return fd, err
	}
}

func openLinuxAt(
	dirFD int,
	name string,
	flags int,
	mode uint32,
) (int, error) {
	for {
		fd, err := unix.Openat(dirFD, name, flags, mode)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return fd, err
	}
}

func statLinuxNoFollow(dirFD int, name string, stat *unix.Stat_t) error {
	for {
		err := unix.Fstatat(dirFD, name, stat, unix.AT_SYMLINK_NOFOLLOW)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

func sameLinuxFile(left, right *unix.Stat_t) bool {
	return left.Dev == right.Dev && left.Ino == right.Ino
}
