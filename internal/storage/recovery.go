package storage

import (
	"context"
	"errors"
	"fmt"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

// ErrInvalidRecoveryState identifies use outside the permitted lifecycle.
var ErrInvalidRecoveryState = errors.New("storage: invalid recovery state")

type recoveryPhase uint8

const (
	recoveryMetadataReady recoveryPhase = iota + 1
	recoveryScanning
	recoveryValidated
	recoveryFinishing
	recoveryTransferred
	recoveryFailed
	recoveryClosed
)

// Recovery owns directory ownership during standalone recovery.
//
// Recovery is single-owner and must not be copied. Ite methods must not be
// called concurrently or reentered from the replay callback.
//
// A successful Scan establishes read-only validation. It does not establish
// durability or authorize the caller to expose reconstructed state.
type Recovery struct {
	noCopy storageNoCopy

	directory *filesystem.Directory
	options   Options
	phase     recoveryPhase

	inventory *directoryInventory
	metadata  *validatedMetadata
	plan      *recoveryValidation
}

// recoveryValidation is private evidence for the later finishing phase.
// It is constructed only after every read-only validation step succeeds.
type recoveryValidation struct {
	inventory   *directoryInventory
	metadata    *validatedMetadata
	scan        *wal.ScanResult
	temporaries []redundantTemporary
}

// BeginStandaloneRecovery acquires ownership and validates database metadata.
//
// The directory must already exist. Failure closes all acquired resources.
//
// Success transfers ownership into Recovery. The caller must eventually close
// Recovery unless a later successful finishing operation transfers ownership.
func BeginStandaloneRecovery(
	ctx context.Context,
	path string,
	opts Options,
) (_ *Recovery, resultErr error) {
	if ctx == nil {
		return nil, ErrInvalidOptions
	}
	if err := validateOptions(opts); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	directory, err := filesystem.AcquireDirectory(path)
	if err != nil {
		return nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			if err := directory.Close(); err != nil {
				resultErr = errors.Join(
					resultErr,
					fmt.Errorf("close unsuccessful recovery: %w", err),
				)
			}
		}
	}()

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	inventory, err := inspectDirectory(ctx, directory, opts)
	if err != nil {
		return nil, err
	}
	if err := inventory.checkRecoveryPresence(); err != nil {
		return nil, err
	}
	metadata, err := loadMetadata(ctx, directory, inventory, opts.Budget)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	recovery := &Recovery{
		directory: directory,
		options:   opts,
		phase:     recoveryMetadataReady,
		inventory: inventory,
		metadata:  metadata,
	}
	transferred = true
	return recovery, nil
}

// Metadata returns validated metadata by value.
//
// Access is permitted before scanning and after successful validation.
// Failed, scanning, close, nil, and zero-value recovery objects reject access.
func (r *Recovery) Metadata() (Metadata, error) {
	if r == nil || r.metadata == nil ||
		(r.phase != recoveryMetadataReady && r.phase != recoveryValidated) {
		return Metadata{}, ErrInvalidRecoveryState
	}
	return r.metadata.value, nil
}

// Scan validates the WAL and invokes visit for each complete command.
//
// Command bytes are read-only, capacity-restricted, and borrowed until visit
// returns. The callback must reconstruct private state, must not change the
// database directory, and must not call Recovery methods.
//
// Any unsuccessful scan requires the caller to discard reconstructed state.
// After a valid scanning phase begins, failure is terminal until Close.
// Argument errors and cancellation detected before the phase begins leave
// the metadata-ready object available for another invocation.
//
// Success also validates temporary artifacts and reinspects the directory.
// This method performs no repairs, synchronization, or writer initialization.
func (r *Recovery) Scan(
	ctx context.Context,
	visit func(command []byte) error,
) (resultErr error) {
	if r == nil || r.phase != recoveryMetadataReady ||
		r.directory == nil || r.inventory == nil || r.metadata == nil {
		return ErrInvalidRecoveryState
	}
	if ctx == nil || visit == nil {
		return ErrInvalidOptions
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	r.phase = recoveryScanning
	complete := false
	defer func() {
		if !complete {
			r.phase = recoveryFailed
			r.plan = nil
		}
	}()

	if err := r.reinspect(ctx); err != nil {
		return err
	}

	names := make([]string, len(r.inventory.segments))
	for index, segment := range r.inventory.segments {
		names[index] = segment.file.name
	}
	scan, err := wal.ScanStandalone(
		ctx,
		r.directory,
		names,
		wal.ScanOptions{
			DatabaseID:  r.metadata.value.Identity.DatabaseID,
			MaxSegments: r.options.MaxSegments,
			MaxWALBytes: r.options.MaxWALBytes,
			Budget:      r.options.Budget,
		},
		func(record wal.CommandRecordView) error {
			return visit(record.Command)
		},
	)
	if err != nil {
		return err
	}

	temporaries, err := validateTemporaryArtifacts(
		ctx, r.directory, r.inventory, r.metadata, scan,
	)
	if err != nil {
		return err
	}
	if err := r.reinspect(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	r.plan = &recoveryValidation{
		inventory:   r.inventory,
		metadata:    r.metadata,
		scan:        scan,
		temporaries: temporaries,
	}
	r.phase = recoveryValidated
	complete = true
	return nil
}

// Close releases recovery ownership without repairing or synchronizing files.
//
// Failed recovery retains ownership until Close is called. Repeated completed
// closure, nil receivers, and zero values are harmless.
//
// Callback reentry during Scan is prohibited and returns a lifecycle error.
func (r *Recovery) Close() error {
	if r == nil || r.phase == 0 ||
		r.phase == recoveryClosed || r.phase == recoveryTransferred {
		return nil
	}
	if r.phase == recoveryScanning || r.phase == recoveryFinishing {
		return ErrInvalidRecoveryState
	}

	var err error
	if r.directory != nil {
		err = r.directory.Close()
		if errors.Is(err, filesystem.ErrOpenFiles) {
			// Preserve the ownership handle if closure was refused.
			r.phase = recoveryFailed
			r.plan = nil
			return err
		}
	}

	r.directory = nil
	r.inventory = nil
	r.metadata = nil
	r.plan = nil
	r.options = Options{}
	r.phase = recoveryClosed
	return err
}

func (r *Recovery) reinspect(ctx context.Context) error {
	current, err := inspectDirectory(ctx, r.directory, r.options)
	if err != nil {
		return fmt.Errorf(
			"%w: directory reinspection: %w",
			ErrRecoveryTargetChanged, err,
		)
	}
	return compareRecoveryInventories(r.inventory, current)
}

// Compare the namespace and all recorded regular-file identities and sizes.
// LOCK was validated by acquisition and is never replaced by database code.
//
// These checks do not detect arbitrary same-size content changes. Concurrent
// external directory modification remains outside the supported assumptions.
func compareRecoveryInventories(
	expected, current *directoryInventory,
) error {
	if expected == nil || current == nil ||
		!expected.lockPresent || !current.lockPresent ||
		expected.entryCount != current.entryCount {
		return ErrRecoveryTargetChanged
	}

	expectedFiles := recoveryInventoryFiles(expected)
	currentFiles := recoveryInventoryFiles(current)
	if len(expectedFiles) != len(currentFiles) {
		return ErrRecoveryTargetChanged
	}
	for name, observed := range expectedFiles {
		currentFile, exists := currentFiles[name]
		if !exists {
			return fmt.Errorf(
				"%w: missing %q", ErrRecoveryTargetChanged, name,
			)
		}
		if err := compareMetadataObservation(
			observed, currentFile.info,
		); err != nil {
			return err
		}
	}
	return nil
}

func recoveryInventoryFiles(
	inventory *directoryInventory,
) map[string]artifactFile {
	files := make(map[string]artifactFile)
	if inventory.identity != nil {
		files[inventory.identity.name] = *inventory.identity
	}
	if inventory.semantics != nil {
		files[inventory.semantics.name] = *inventory.semantics
	}
	for _, segment := range inventory.segments {
		files[segment.file.name] = segment.file
	}
	for _, temporary := range inventory.temporaries {
		files[temporary.file.name] = temporary.file
	}
	return files
}

// An alias keeps the inventory map's values identical to filesystem metadata.
type artifactFileInfo = filesystem.FileInfo

type storageNoCopy struct{}

func (*storageNoCopy) Lock()   {}
func (*storageNoCopy) Unlock() {}
