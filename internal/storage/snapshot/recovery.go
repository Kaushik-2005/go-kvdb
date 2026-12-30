package snapshot

import (
	"context"
	"errors"
	"sort"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
)

var (
	// ErrInvalidRecoveryOptions identifies invalid recovery expectations or limits.
	ErrInvalidRecoveryOptions = errors.New("snapshot: invalid recovery options")

	// ErrInvalidRecoveryState identifies an unavailable recovery operation.
	ErrInvalidRecoveryState = errors.New("snapshot: invalid recovery state")

	// ErrInvalidRecoveryIndex identifies an out-of-range published snapshot index.
	ErrInvalidRecoveryIndex = errors.New("snapshot: invalid recovery index")

	// ErrNoSnapshot identifies an absent published snapshot.
	ErrNoSnapshot = errors.New("snapshot: no published snapshot")

	// ErrRecoveryTargetChanged identifies changed validation observations.
	ErrRecoveryTargetChanged = errors.New("snapshot: recovery target changed")
)

// RecoveryOptions contains independently recovered identity and term
// expectations. Zero HardStateTerm is valid only without published snapshots.
type RecoveryOptions struct {
	Expected              FileIdentity
	HardStateTerm         uint64
	MaxDirectoryEntries   uint64
	MaxPublishedSnapshots uint64
	Budget                *resource.Budget
}

type snapshotRecoveryPhase uint8

const (
	snapshotRecoveryValidated snapshotRecoveryPhase = iota + 1
	snapshotRecoveryFailed
	snapshotRecoveryClosed
	snapshotRecoveryFinishing
	snapshotRecoveryFinished
)

type snapshotTemporaryKind uint8

const (
	snapshotTemporaryRedundant snapshotTemporaryKind = iota + 1
	snapshotTemporaryUnpublished
)

type snapshotPublishedObservation struct {
	name     string
	index    uint64
	observed filesystem.FileInfo
	info     FileInfo
}

type snapshotTemporaryObservation struct {
	name     string
	index    uint64
	observed filesystem.FileInfo
	kind     snapshotTemporaryKind
}

type snapshotRecoveryPlan struct {
	published []snapshotPublishedObservation
	temporary *snapshotTemporaryObservation
}

// Recovery owns bounded validation observations and borrows its directory
// and budget. It is single-owner and must not be copied.
//
// No file handles or scratch reservations remain owned between calls.
// Observation metadata is bounded by the configured namespace limits;
// it is separate from resource-accounted file/body scratch.
//
// Validation and private reconstruction do not authorize activation,
// synchronization, artifact removal or journal deletion.
type Recovery struct {
	noCopy snapshotRecoveryNoCopy

	directory    *filesystem.Directory
	options      RecoveryOptions
	phase        snapshotRecoveryPhase
	plan         *snapshotRecoveryPlan
	selectedRead bool
}

type snapshotRecoveryNoCopy struct{}

func (*snapshotRecoveryNoCopy) Lock()   {}
func (*snapshotRecoveryNoCopy) Unlock() {}

// BeginRecovery validates every published snapshot before selecting one.
// It performs no writes, synchronization, removals or publication.
//
// Unpublished temporary contents are never decoded or promoted.
// Unrelated directory entries remain the coordinator's responsibility.
// All directory mutations must be serialized by the coordinator.
func BeginRecovery(
	ctx context.Context,
	dir *filesystem.Directory,
	opts RecoveryOptions,
) (*Recovery, error) {
	if nilBodyArgument(ctx) || dir == nil {
		return nil, ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateSnapshotRecoveryOptions(opts); err != nil {
		return nil, err
	}

	probe, err := opts.Budget.Acquire(1)
	if err != nil {
		return nil, err
	}
	probe.Release()

	plan, err := inspectSnapshotRecoveryNamespace(ctx, dir, opts)
	if err != nil {
		return nil, err
	}

	var previousTerm uint64
	for index := range plan.published {
		observation := &plan.published[index]
		info, err := readSnapshotRecoveryFile(
			ctx, dir, opts, *observation, discardSnapshotBody{},
		)
		if err != nil {
			return nil, err
		}
		if index != 0 && info.Header.LastIncludedTerm < previousTerm {
			return nil, ErrInvalidEncoding
		}

		observation.info = info
		previousTerm = info.Header.LastIncludedTerm
	}

	if err := verifySnapshotRecoveryNamespace(ctx, dir, opts, plan); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return &Recovery{
		directory: dir,
		options:   opts,
		phase:     snapshotRecoveryValidated,
		plan:      plan,
	}, nil
}

func validateSnapshotRecoveryOptions(opts RecoveryOptions) error {
	maxInt := uint64(^uint(0) >> 1)
	if opts.Budget == nil ||
		opts.MaxDirectoryEntries == 0 ||
		opts.MaxDirectoryEntries > maxInt ||
		opts.MaxPublishedSnapshots == 0 ||
		opts.MaxPublishedSnapshots > maxInt {
		return ErrInvalidRecoveryOptions
	}

	probe := Header{
		DatabaseID:        opts.Expected.DatabaseID,
		ProfileID:         opts.Expected.ProfileID,
		Members:           opts.Expected.Members,
		LastIncludedIndex: 1,
		LastIncludedTerm:  1,
		BodyLength:        StateMetadataSize,
	}
	if err := validateHeader(probe); err != nil {
		return errors.Join(ErrInvalidRecoveryOptions, err)
	}
	return nil
}

// PublishedCount returns the number of fully validated published snapshots.
// It is available only while the recovery instance remains validated.
func (r *Recovery) PublishedCount() (int, error) {
	if !r.validated() {
		return 0, ErrInvalidRecoveryState
	}
	return len(r.plan.published), nil
}

// Published returns independently owned metadata in increasing last-included
// index order. index is zero-based. It performs no I/O or allocation and grants
// no authority to activate state or delete artifacts.
//
// Lifecycle validation precedes index validation. Failure returns zero FileInfo.
func (r *Recovery) Published(index int) (FileInfo, error) {
	if !r.validated() {
		return FileInfo{}, ErrInvalidRecoveryState
	}
	if index < 0 || index >= len(r.plan.published) {
		return FileInfo{}, ErrInvalidRecoveryIndex
	}
	return r.plan.published[index].info, nil
}

// Selected returns independently owned metadata, not activation authority.
// No published snapshot is represented by zero FileInfo and false.
func (r *Recovery) Selected() (FileInfo, bool, error) {
	if !r.validated() {
		return FileInfo{}, false, ErrInvalidRecoveryState
	}
	if len(r.plan.published) == 0 {
		return FileInfo{}, false, nil
	}
	return r.plan.published[len(r.plan.published)-1].info, true, nil
}

// ReadSelected revalidates and reads the selected file into a private sink.
// It may succeed once per Recovery.
//
// An operational failure permanently fails this recovery instance. The caller
// must discard the entire sink reconstruction on any error, including errors
// detected after callbacks. This method never closes or finishes the sink.
func (r *Recovery) ReadSelected(
	ctx context.Context,
	sink BodySink,
) (result FileInfo, err error) {
	if !r.validated() || r.selectedRead {
		return FileInfo{}, ErrInvalidRecoveryState
	}
	if nilBodyArgument(ctx) || nilBodyArgument(sink) {
		return FileInfo{}, ErrInvalidArgument
	}
	if len(r.plan.published) == 0 {
		return FileInfo{}, ErrNoSnapshot
	}

	defer func() {
		if err != nil {
			r.phase = snapshotRecoveryFailed
			result = FileInfo{}
		}
	}()

	if err := verifySnapshotRecoveryNamespace(
		ctx, r.directory, r.options, r.plan,
	); err != nil {
		return FileInfo{}, err
	}

	selected := r.plan.published[len(r.plan.published)-1]
	info, err := readSnapshotRecoveryFile(
		ctx, r.directory, r.options, selected, sink,
	)
	if err != nil {
		return FileInfo{}, err
	}
	if info != selected.info {
		return FileInfo{}, ErrRecoveryTargetChanged
	}

	if err := verifySnapshotRecoveryNamespace(
		ctx, r.directory, r.options, r.plan,
	); err != nil {
		return FileInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}

	r.selectedRead = true
	return info, nil
}

// Close discards observations without changing files or closing borrowed
// dependencies. Nil, zero-value and repeated closure are harmless.
func (r *Recovery) Close() {
	if r == nil {
		return
	}
	r.phase = snapshotRecoveryClosed
	r.plan = nil
	r.directory = nil
	r.options = RecoveryOptions{}
	r.selectedRead = false
}

func (r *Recovery) validated() bool {
	return r != nil &&
		r.phase == snapshotRecoveryValidated &&
		r.directory != nil &&
		r.plan != nil
}

func inspectSnapshotRecoveryNamespace(
	ctx context.Context,
	dir *filesystem.Directory,
	opts RecoveryOptions,
) (*snapshotRecoveryPlan, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	names, err := dir.ReadEntries(opts.MaxDirectoryEntries)
	if err != nil {
		return nil, err
	}
	sort.Strings(names)

	plan := &snapshotRecoveryPlan{}
	identities := make(map[filesystem.FileIdentity]struct{})

	for position, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if position > 0 && names[position-1] == name {
			return nil, ErrUnexpectedArtifact
		}

		kind, index, err := classifySnapshotArtifact(name)
		if err != nil {
			return nil, errors.Join(ErrUnexpectedArtifact, err)
		}
		if kind == snapshotArtifactUnrelated {
			continue
		}

		info, err := dir.StatRegular(name)
		if err != nil {
			return nil, err
		}
		if !info.Identity.Same(info.Identity) {
			return nil, ErrIdentityMismatch
		}
		if info.Size < 0 || uint64(info.Size) > MaxSnapshotSize {
			return nil, ErrInvalidEncoding
		}

		if kind == snapshotArtifactTemporary {
			if plan.temporary != nil {
				return nil, ErrUnexpectedArtifact
			}
			plan.temporary = &snapshotTemporaryObservation{
				name:     name,
				index:    index,
				observed: info,
			}
			continue
		}

		if uint64(len(plan.published)) >= opts.MaxPublishedSnapshots {
			return nil, ErrSnapshotLimitExceeded
		}
		if _, exists := identities[info.Identity]; exists {
			return nil, ErrUnexpectedArtifact
		}
		identities[info.Identity] = struct{}{}

		plan.published = append(
			plan.published,
			snapshotPublishedObservation{
				name:     name,
				index:    index,
				observed: info,
			},
		)
	}

	temporary := plan.temporary
	if temporary == nil {
		return plan, nil
	}

	for _, published := range plan.published {
		if temporary.observed.Identity.Same(published.observed.Identity) {
			if temporary.index != published.index {
				return nil, ErrUnexpectedArtifact
			}
			temporary.kind = snapshotTemporaryRedundant
			return plan, nil
		}
	}

	if len(plan.published) != 0 {
		last := plan.published[len(plan.published)-1]
		if temporary.index <= last.index {
			return nil, ErrUnexpectedArtifact
		}
	}

	temporary.kind = snapshotTemporaryUnpublished
	return plan, nil
}

func readSnapshotRecoveryFile(
	ctx context.Context,
	dir *filesystem.Directory,
	opts RecoveryOptions,
	observation snapshotPublishedObservation,
	sink BodySink,
) (FileInfo, error) {
	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}
	file, err := dir.OpenRegular(
		observation.name, filesystem.AccessReadOnly,
	)
	if err != nil {
		return FileInfo{}, err
	}

	info, readErr := ReadFile(ctx, file, opts.Budget, opts.Expected, sink)
	closeErr := file.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return FileInfo{}, err
	}

	if !observation.observed.Identity.Same(info.Identity) ||
		observation.observed.Size != info.Size {
		return FileInfo{}, ErrRecoveryTargetChanged
	}
	if info.Header.LastIncludedIndex != observation.index ||
		info.Header.LastIncludedTerm > opts.HardStateTerm {
		return FileInfo{}, ErrInvalidEncoding
	}
	return info, nil
}

// verifySnapshotRecoveryNamespace compares snapshot observations only.
// Other components may have their own coordinated recovery plans.
func verifySnapshotRecoveryNamespace(
	ctx context.Context,
	dir *filesystem.Directory,
	opts RecoveryOptions,
	plan *snapshotRecoveryPlan,
) error {
	current, err := inspectSnapshotRecoveryNamespace(ctx, dir, opts)
	if err != nil {
		return errors.Join(ErrRecoveryTargetChanged, err)
	}
	if len(current.published) != len(plan.published) {
		return ErrRecoveryTargetChanged
	}

	for index, previous := range plan.published {
		now := current.published[index]
		if now.name != previous.name ||
			now.index != previous.index ||
			now.observed.Size != previous.observed.Size ||
			!now.observed.Identity.Same(previous.observed.Identity) {
			return ErrRecoveryTargetChanged
		}
	}

	if (current.temporary == nil) != (plan.temporary == nil) {
		return ErrRecoveryTargetChanged
	}
	if plan.temporary != nil {
		now, previous := current.temporary, plan.temporary
		if now.name != previous.name ||
			now.index != previous.index ||
			now.kind != previous.kind ||
			now.observed.Size != previous.observed.Size ||
			!now.observed.Identity.Same(previous.observed.Identity) {
			return ErrRecoveryTargetChanged
		}
	}
	return ctx.Err()
}
