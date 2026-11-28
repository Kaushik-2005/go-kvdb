package filesystem

import (
	"errors"
	"fmt"
)

var (
	// ErrLockContended identifies ownership held by another open description.
	ErrLockContended = errors.New("filesystem: directory lock contended")

	// ErrNotRegular identifies an entry that is not a regular file.
	ErrNotRegular = errors.New("filesystem: entry is not a regular file")

	// ErrIdentityMismatch identifies an unexpected file identity change.
	ErrIdentityMismatch = errors.New("filesystem: file identity mismatch")

	// ErrOpenFiles prevents ownership release while child handles remain.
	ErrOpenFiles = errors.New("filesystem: child files remain open")

	// ErrUnsupportedPlatform identifies unavailable persistence primitives.
	ErrUnsupportedPlatform = errors.New("filesystem: unsupported platform")
)

// Directory owns an existing directory descriptor and its database lock.
//
// Directory is single-owner and must not copied. Parent-path resolution
// is trusted. Concurrent external directory modification is unsupported.
type Directory struct {
	noCopy noCopy

	dirFD  int
	lockFD int

	children    uint64
	initialized bool
	closed      bool

	// Per-handle cleanup boundary for fault-injection tests.
	// Production acquisition supplies the platform's descriptor close.
	closeFD func(int) error
	syncFD  func(int) error
}

// Close releases directory resources and closes the lock descriptor last.
//
// If child handles remain, Close returns ErrOpenFiles and retains ownership.
// error. Repeated completed Close calls, nil receivers, and zero values
// are harmless. Close performs no synchronization or artifact removal.
func (d *Directory) Close() error {
	if d == nil || !d.initialized || d.closed {
		return nil
	}
	if d.children != 0 {
		return ErrOpenFiles
	}

	dirFD, lockFD := d.dirFD, d.lockFD

	// Invalidate before attempting raw closure. A failed close must not
	// cause a later call to close a potentially reused descriptor.
	d.dirFD = -1
	d.lockFD = -1
	d.closed = true
	d.initialized = false

	var result error
	if err := d.closeFD(dirFD); err != nil {
		result = errors.Join(
			result, fmt.Errorf("close directory descriptor: %w", err),
		)
	}
	if err := d.closeFD(lockFD); err != nil {
		result = errors.Join(
			result, fmt.Errorf("close lock descriptor: %w", err),
		)
	}
	return result
}

// noCopy enables static copy detection. It provided no synchronization.
type noCopy struct{}

func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}
