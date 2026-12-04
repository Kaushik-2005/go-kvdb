package raftstate

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
)

var (
	// ErrUninitialized identifies an absent hard-state namespace.
	ErrUninitialized = errors.New("raftstate: uninitialized")

	// ErrIncompleteInitialization identifies temporary artifacts without a
	// published hard-state generation. It does not establish their cause.
	ErrIncompleteInitialization = errors.New(
		"raftstate: incomplete initialization",
	)

	// ErrInvalidRecoveryState identifies an unavailable recovery operation.
	ErrInvalidRecoveryState = errors.New(
		"raftstate: invalid recovery state",
	)

	// ErrRecoveryTargetChanged identifies changed validation observations.
	ErrRecoveryTargetChanged = errors.New(
		"raftstate: recovery target changed",
	)
)

type recoveryPhase uint8

const (
	recoveryValidated recoveryPhase = iota + 1
	recoveryFinishing
	recoveryTransferred
	recoveryFailed
	recoveryClosed
)

type temporaryKind uint8

const (
	temporaryRedundant temporaryKind = iota + 1
	temporaryUnpublished
)

type publishedObservation struct {
	name   string
	info   filesystem.FileInfo
	record Record
}

type temporaryObservation struct {
	name       string
	info       filesystem.FileInfo
	generation uint64
	kind       temporaryKind
}

// recoveryPlan contains private validation observations, not caller-supplied
// repair authority. Names include unrelated entries for namespace comparison.
type recoveryPlan struct {
	names          []string
	published      [2]publishedObservation
	publishedCount int
	temporary      *temporaryObservation
}

// Recovery owns scratch and validation observations while borrowing exclusive
// directory ownership. It is single-owner and must not be copied.
//
// A successful BeginRecovery establishes component validation only. The caller
// must finish database-wide validation before authorizing recovery mutations.
type Recovery struct {
	noCopy storeNoCopy

	directory *filesystem.Directory
	options   Options
	phase     recoveryPhase
	plan      *recoveryPlan

	scratch     []byte
	reservation *resource.Reservation
}

// BeginRecovery validates the complete hard-state namespace without writing,
// removing, truncating, publishing, or synchronizing files.
//
// Published records must match the expected database and node identities.
// Unpublished temporary bytes are never promoted or decoded.
//
// Scratch is reserved before reading record contents and remains owned until
// recovery closure or a later successful transfer into Store. Constructor
// failures close component-owned handles and release reservations. The caller
// retains directory ownership on every outcome.
func BeginRecovery(
	ctx context.Context,
	dir *filesystem.Directory,
	opts Options,
) (_ *Recovery, resultErr error) {
	if ctx == nil || dir == nil {
		return nil, ErrInvalidOptions
	}
	if err := validateStoreOptions(opts); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	reservation, err := opts.Budget.Acquire(RecordSize)
	if err != nil {
		return nil, fmt.Errorf("reserve recovery scratch: %w", err)
	}
	r := &Recovery{
		directory:   dir,
		options:     opts,
		scratch:     make([]byte, RecordSize),
		reservation: reservation,
	}
	transferred := false
	defer func() {
		if !transferred {
			resultErr = errors.Join(resultErr, r.Close())
		}
	}()

	plan, err := inspectRecovery(ctx, dir, opts, r.scratch)
	if err != nil {
		return nil, err
	}
	if err := verifyRecoveryPlan(
		ctx, dir, opts, r.scratch, plan,
	); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.plan = plan
	r.phase = recoveryValidated
	transferred = true
	return r, nil
}

// Record returns the selected record by value for private reconstruction.
// Its availability does not establish completed recovery or permit serving.
func (r *Recovery) Record() (Record, error) {
	if r == nil || r.phase != recoveryValidated ||
		r.plan == nil ||
		r.plan.publishedCount < 1 ||
		r.plan.publishedCount > len(r.plan.published) {
		return Record{}, ErrInvalidRecoveryState
	}
	return r.plan.published[r.plan.publishedCount-1].record, nil
}

// Close releases component-owned resources exactly once. It never changes
// artifacts or closes the borrowed directory.
func (r *Recovery) Close() error {
	if r == nil || r.phase == recoveryClosed ||
		r.phase == recoveryTransferred {
		return nil
	}
	r.phase = recoveryClosed
	r.scratch = nil
	r.reservation.Release()
	r.reservation = nil
	r.plan = nil
	r.directory = nil
	r.options = Options{}
	return nil
}

func inspectRecovery(
	ctx context.Context,
	dir *filesystem.Directory,
	opts Options,
	scratch []byte,
) (*recoveryPlan, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	names, err := dir.ReadEntries(opts.MaxDirectoryEntries)
	if err != nil {
		if errors.Is(err, filesystem.ErrEntryLimitExceeded) {
			return nil, errors.Join(
				ErrDirectoryEntryLimitExceeded, err,
			)
		}
		return nil, err
	}
	sort.Strings(names)

	plan := &recoveryPlan{names: names}
	for index, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if index > 0 && names[index-1] == name {
			return nil, ErrUnexpectedArtifact
		}

		kind, generation, err := classifyArtifact(name)
		if err != nil {
			return nil, errors.Join(ErrUnexpectedArtifact, err)
		}
		switch kind {
		case artifactUnrelated:
			continue
		case artifactPublished:
			if plan.publishedCount == len(plan.published) {
				return nil, ErrUnexpectedArtifact
			}
		case artifactTemporary:
			if plan.temporary != nil {
				return nil, ErrUnexpectedArtifact
			}
		default:
			return nil, ErrStoreInvariant
		}

		info, err := dir.StatRegular(name)
		if err != nil {
			return nil, fmt.Errorf("inspect %q: %w", name, err)
		}
		if !info.Identity.Same(info.Identity) {
			return nil, ErrIdentityMismatch
		}

		if kind == artifactPublished {
			if info.Size != RecordSize {
				return nil, ErrInvalidHistory
			}
			for i := 0; i < plan.publishedCount; i++ {
				if info.Identity.Same(
					plan.published[i].info.Identity,
				) {
					return nil, ErrIdentityMismatch
				}
			}
			plan.published[plan.publishedCount] = publishedObservation{
				name: name,
				info: info,
			}
			plan.publishedCount++
		} else {
			plan.temporary = &temporaryObservation{
				name:       name,
				info:       info,
				generation: generation,
			}
		}
	}

	if plan.publishedCount == 0 {
		if plan.temporary != nil {
			return nil, ErrIncompleteInitialization
		}
		return nil, ErrUninitialized
	}

	// Canonical published filenames sort in numeric generation order.
	for i := 0; i < plan.publishedCount; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		observed := &plan.published[i]
		record, info, err := readPublishedRecord(
			dir, observed.name, scratch,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"validate %q: %w", observed.name, err,
			)
		}
		if !sameFileInfo(observed.info, info) {
			return nil, ErrRecoveryTargetChanged
		}
		if record.DatabaseID != opts.DatabaseID ||
			record.NodeID != opts.NodeID {
			return nil, ErrIdentityMismatch
		}
		observed.record = record
	}

	if plan.publishedCount == 2 {
		previous := plan.published[0].record
		next := plan.published[1].record
		if previous.Generation == ^uint64(0) ||
			next.Generation != previous.Generation+1 {
			return nil, ErrInvalidHistory
		}
		if err := validateSuccessor(previous, next); err != nil {
			return nil, err
		}
	}

	if err := classifyRecoveryTemporary(plan); err != nil {
		return nil, err
	}
	return plan, nil
}

func classifyRecoveryTemporary(plan *recoveryPlan) error {
	temporary := plan.temporary
	if temporary == nil {
		return nil
	}
	if temporary.info.Size < 0 || temporary.info.Size > RecordSize {
		return ErrUnexpectedArtifact
	}

	selected := plan.published[plan.publishedCount-1]
	if temporary.generation == selected.record.Generation {
		if !temporary.info.Identity.Same(selected.info.Identity) {
			return ErrIdentityMismatch
		}
		temporary.kind = temporaryRedundant
		return nil
	}

	if plan.publishedCount != 1 ||
		selected.record.Generation == ^uint64(0) ||
		temporary.generation != selected.record.Generation+1 {
		return ErrUnexpectedArtifact
	}
	if temporary.info.Identity.Same(selected.info.Identity) {
		return ErrIdentityMismatch
	}

	temporary.kind = temporaryUnpublished
	return nil
}

// verifyRecoveryPlan rechecks namespace, identities, sizes, and published
// contents. It is read-only and is reused before finishing mutations begin.
func verifyRecoveryPlan(
	ctx context.Context,
	dir *filesystem.Directory,
	opts Options,
	scratch []byte,
	plan *recoveryPlan,
) error {
	if plan == nil || plan.publishedCount < 1 ||
		plan.publishedCount > len(plan.published) {
		return ErrStoreInvariant
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	names, err := dir.ReadEntries(opts.MaxDirectoryEntries)
	if err != nil {
		return errors.Join(ErrRecoveryTargetChanged, err)
	}
	sort.Strings(names)
	if len(names) != len(plan.names) {
		return ErrRecoveryTargetChanged
	}
	for i := range names {
		if names[i] != plan.names[i] {
			return ErrRecoveryTargetChanged
		}
	}

	for i := 0; i < plan.publishedCount; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		expected := plan.published[i]
		record, info, err := readPublishedRecord(
			dir, expected.name, scratch,
		)
		if err != nil {
			return errors.Join(ErrRecoveryTargetChanged, err)
		}
		if record != expected.record ||
			!sameFileInfo(info, expected.info) {
			return ErrRecoveryTargetChanged
		}
	}

	if plan.temporary != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		info, err := dir.StatRegular(plan.temporary.name)
		if err != nil {
			return errors.Join(ErrRecoveryTargetChanged, err)
		}
		if !sameFileInfo(info, plan.temporary.info) {
			return ErrRecoveryTargetChanged
		}
	}
	return ctx.Err()
}

// recoveryMutations exposes only the operations needed during finishing.
// Tests inject failures here without changing filesystem primitives.
type recoveryMutations struct {
	open          func(string) (*filesystem.File, error)
	syncFile      func(*filesystem.File) error
	close         func(*filesystem.File) error
	remove        func(string, filesystem.FileIdentity) error
	syncDirectory func() error
}

func nativeRecoveryMutations(
	dir *filesystem.Directory,
) recoveryMutations {
	return recoveryMutations{
		open: func(name string) (*filesystem.File, error) {
			return dir.OpenRegular(name, filesystem.AccessReadWrite)
		},
		syncFile: func(file *filesystem.File) error {
			return file.Sync()
		},
		close: func(file *filesystem.File) error {
			return file.Close()
		},
		remove:        dir.RemoveRegular,
		syncDirectory: dir.Sync,
	}
}

func validRecoveryMutations(m recoveryMutations) bool {
	return m.open != nil &&
		m.syncFile != nil &&
		m.close != nil &&
		m.remove != nil &&
		m.syncDirectory != nil
}

// Finish establishes durability, executes the private repair plan, and
// transfers component ownership into Store.
//
// The caller must first finish validation of other database components.
// Invalid arguments or cancellation detected before the finishing phase
// leave validated recovery available. Once a valid attempt begins, failure
// is terminal and only Close remains available.
//
// Cancellation is checked during preflight and immediately before the first
// synchronization. Once synchronization starts, required durability and
// cleanup operations complete without further cancellation checks.
//
// Finish never releases directory ownership or promotes temporary records.
// On failure, scratch remains owned by Recovery until Close.
func (r *Recovery) Finish(ctx context.Context) (*Store, error) {
	if r == nil || r.phase != recoveryValidated {
		return nil, ErrInvalidRecoveryState
	}
	return r.finishWithMutations(
		ctx, nativeRecoveryMutations(r.directory),
	)
}

func (r *Recovery) finishWithMutations(
	ctx context.Context,
	mutations recoveryMutations,
) (_ *Store, resultErr error) {
	if r == nil || r.phase != recoveryValidated {
		return nil, ErrInvalidRecoveryState
	}
	if ctx == nil || !validRecoveryMutations(mutations) {
		return nil, ErrInvalidOptions
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.phase = recoveryFinishing

	var files [2]*filesystem.File
	defer func() {
		resultErr = errors.Join(
			resultErr,
			closeRecoveryFiles(&files, mutations.close),
		)
		if resultErr != nil {
			r.phase = recoveryFailed
		}
	}()

	if r.directory == nil || r.plan == nil ||
		r.plan.publishedCount < 1 ||
		r.plan.publishedCount > len(files) ||
		len(r.scratch) != RecordSize ||
		r.reservation == nil ||
		r.reservation.Size() != RecordSize {
		return nil, ErrStoreInvariant
	}
	if temporary := r.plan.temporary; temporary != nil {
		if temporary.kind != temporaryRedundant &&
			temporary.kind != temporaryUnpublished {
			return nil, ErrStoreInvariant
		}
	}

	if err := verifyRecoveryPlan(
		ctx, r.directory, r.options, r.scratch, r.plan,
	); err != nil {
		return nil, err
	}

	selected := r.plan.published[r.plan.publishedCount-1]

	// Prepare the destination object before mutation. Its references remain
	// borrowed from Recovery until the final ownership-transfer block.
	prepared := &Store{
		directory:   r.directory,
		options:     r.options,
		phase:       storeReady,
		record:      selected.record,
		name:        selected.name,
		identity:    selected.info.Identity,
		scratch:     r.scratch,
		reservation: r.reservation,
		mutations:   nativeStoreMutations(r.directory),
	}

	// Open and verify every synchronization target before the first sync.
	for i := 0; i < r.plan.publishedCount; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		expected := r.plan.published[i]
		file, err := mutations.open(expected.name)
		files[i] = file
		if err != nil {
			return nil, fmt.Errorf(
				"open recovery target %q: %w", expected.name, err,
			)
		}
		if file == nil {
			return nil, ErrStoreInvariant
		}
		if err := checkRecoveryFile(
			r.directory, file, expected,
		); err != nil {
			return nil, err
		}
	}

	// Last cancellation boundary before synchronization begins.
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	for i := 0; i < r.plan.publishedCount; i++ {
		if err := mutations.syncFile(files[i]); err != nil {
			return nil, fmt.Errorf(
				"sync published generation %q: %w",
				r.plan.published[i].name, err,
			)
		}
	}
	if err := mutations.syncDirectory(); err != nil {
		return nil, fmt.Errorf(
			"sync recovery namespace before cleanup: %w", err,
		)
	}

	// Temporary removal comes first so interrupted cleanup leaves an
	// arrangement accepted by the approved recovery classification.
	if temporary := r.plan.temporary; temporary != nil {
		current, err := r.directory.StatRegular(temporary.name)
		if err != nil {
			return nil, errors.Join(ErrRecoveryTargetChanged, err)
		}
		if !sameFileInfo(current, temporary.info) {
			return nil, ErrRecoveryTargetChanged
		}
		if err := mutations.remove(
			temporary.name, temporary.info.Identity,
		); err != nil {
			return nil, fmt.Errorf(
				"remove recovery temporary %q: %w",
				temporary.name, err,
			)
		}
	}

	if r.plan.publishedCount == 2 {
		predecessor := r.plan.published[0]
		if err := checkRecoveryFile(
			r.directory, files[0], predecessor,
		); err != nil {
			return nil, err
		}
		if err := mutations.remove(
			predecessor.name, predecessor.info.Identity,
		); err != nil {
			return nil, fmt.Errorf(
				"remove recovery predecessor %q: %w",
				predecessor.name, err,
			)
		}
	}

	// Mandatory even when no removals were necessary.
	if err := mutations.syncDirectory(); err != nil {
		return nil, fmt.Errorf(
			"sync recovery namespace after cleanup: %w", err,
		)
	}

	if err := closeRecoveryFiles(&files, mutations.close); err != nil {
		return nil, err
	}

	// Require one matching published record and no temporary artifacts.
	// This also checks the final record contents and its read-handle closure.
	if _, err := prepared.verifyCurrent(); err != nil {
		return nil, errors.Join(ErrRecoveryTargetChanged, err)
	}

	// Ownership moves exactly once. Do not close prepared on earlier failure:
	// before this point its scratch references belong to Recovery.
	r.scratch = nil
	r.reservation = nil
	r.plan = nil
	r.directory = nil
	r.options = Options{}
	r.phase = recoveryTransferred

	return prepared, nil
}

func checkRecoveryFile(
	dir *filesystem.Directory,
	file *filesystem.File,
	expected publishedObservation,
) error {
	opened, err := file.Info()
	if err != nil {
		return errors.Join(ErrRecoveryTargetChanged, err)
	}
	named, err := dir.StatRegular(expected.name)
	if err != nil {
		return errors.Join(ErrRecoveryTargetChanged, err)
	}
	if !sameFileInfo(opened, expected.info) ||
		!sameFileInfo(named, expected.info) {
		return ErrRecoveryTargetChanged
	}
	return nil
}

// closeRecoveryFiles attempts every owned close exactly once, including when
// an earlier close fails. Slots are invalidated before invoking Close.
func closeRecoveryFiles(
	files *[2]*filesystem.File,
	closeFile func(*filesystem.File) error,
) error {
	var result error
	for i := range files {
		file := files[i]
		if file == nil {
			continue
		}
		files[i] = nil
		if err := closeFile(file); err != nil {
			result = errors.Join(result, err)
		}
	}
	return result
}
