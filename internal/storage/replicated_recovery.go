package storage

import (
	"context"
	"errors"
	"fmt"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/raftstate"
	"go-kvdb/internal/storage/snapshot"
	"go-kvdb/internal/storage/wal"
)

type replicatedRecoveryPhase uint8

const (
	replicatedRecoveryReady replicatedRecoveryPhase = iota + 1
	replicatedRecoveryScanning
	replicatedRecoveryValidated
	replicatedRecoveryFinishing
	replicatedRecoveryTransferred
	replicatedRecoveryFailed
	replicatedRecoveryClosed
	replicatedRecoveryRestoringSnapshot
)

// ReplicatedRecovery owns directory ownership, component recovery plans and
// a separately reserved logical term table. Snapshot recovery is opt-in.
//
// It is single-owner, non-reentrant, and must not be copied. Its validated
// state remains private: scanning neither established commitment nor permits
// KV application or node activation.
type ReplicatedRecovery struct {
	checkpointRecovery *checkpointRecovery
	noCopy             storageNoCopy

	directory *filesystem.Directory
	options   ReplicatedOptions
	phase     replicatedRecoveryPhase

	inventory        *replicatedInventory
	hardRecovery     *raftstate.Recovery
	hardState        raftstate.Record
	snapshotRecovery *snapshot.Recovery
	snapshotRead     bool

	terms     []uint64
	termLease *resource.Reservation

	scan    *wal.RaftScanResult
	cleanup *replicatedJournalCleanup
}

// BeginReplicatedRecovery acquires exclusive directory ownership and validates
// the namespace, hard-state history and enabled snapshots without repairs.
//
// Directory acquisition may create LOCK. No database files are created,
// removed, truncated, published or synchronized.
//
// Expected identifies come from trusted configuration. This function neither
// initializes missing journals nor migrates standalone or election-only data.
func BeginReplicatedRecovery(
	ctx context.Context,
	path string,
	opts ReplicatedOptions,
) (_ *ReplicatedRecovery, resultErr error) {
	if ctx == nil || path == "" {
		return nil, ErrInvalidOptions
	}
	opts = copyReplicatedOptions(opts)
	if err := validateReplicatedOptions(opts); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts.Snapshots != nil && opts.Snapshots.EnableCompaction {
		child, err := beginCheckpointRecovery(ctx, path, opts)
		if err != nil {
			return nil, err
		}
		return &ReplicatedRecovery{checkpointRecovery: child}, nil
	}

	dir, err := filesystem.AcquireDirectory(path)
	if err != nil {
		return nil, err
	}

	r := &ReplicatedRecovery{
		directory: dir,
		options:   opts,
		phase:     replicatedRecoveryReady,
	}
	transferred := false
	defer func() {
		if !transferred {
			resultErr = errors.Join(resultErr, r.Close())
		}
	}()

	r.inventory, err = inspectReplicatedNamespaceWithSnapshots(ctx, dir, opts.Writer, opts.Snapshots)
	if err != nil {
		return nil, err
	}

	r.hardRecovery, err = raftstate.BeginRecovery(
		ctx,
		dir,
		raftstate.Options{
			DatabaseID:          opts.DatabaseID,
			NodeID:              opts.NodeID,
			MaxDirectoryEntries: opts.Writer.MaxDirectoryEntries,
			Budget:              opts.Writer.Budget,
		},
	)
	if err != nil {
		return nil, err
	}

	r.hardState, err = r.hardRecovery.Record()
	if err != nil {
		return nil, err
	}
	if opts.Snapshots != nil {
		r.snapshotRecovery, err = snapshot.BeginRecovery(ctx, dir, r.snapshotRecoveryOptions())
		if err != nil {
			return nil, err
		}
	}
	if err := r.reinspectReplicated(ctx); err != nil {
		return nil, err
	}

	transferred = true
	return r, nil
}

// HardState returns the selected record by value before scanning or after
// successful validation. It does not establish completed recovery.
func (r *ReplicatedRecovery) HardState() (raftstate.Record, error) {
	if r != nil && r.checkpointRecovery != nil {
		c := r.checkpointRecovery
		if c.phase != replicatedRecoveryReady && c.phase != replicatedRecoveryValidated {
			return raftstate.Record{}, ErrInvalidRecoveryState
		}
		return c.hard, nil
	}
	if r == nil || r.hardRecovery == nil ||
		(r.phase != replicatedRecoveryReady &&
			r.phase != replicatedRecoveryValidated) {
		return raftstate.Record{}, ErrInvalidRecoveryState
	}
	return r.hardState, nil
}

// Scan validates all published journal history and classifies temporary
// artifacts without repair or synchronization. Legacy snapshot boundaries
// must match the complete recovered log. Checkpoint mode validates the selected
// snapshot and reconstructs only its generation's retained suffix.
//
// visit receives borrowed command bytes valid only until it returns. It must
// copy retained commands, must not mutate the directory, and must not reenter
// recovery methods.
//
// Argument errors and pre-admission cancellation leave recovery ready.
// Every error after scanning starts permanently fails this recovery attempt.
// The caller must discard its entire private reconstruction on any failure.
func (r *ReplicatedRecovery) Scan(
	ctx context.Context,
	visit func(wal.RaftMutationView) error,
) (resultErr error) {
	if r != nil && r.checkpointRecovery != nil {
		return r.checkpointRecovery.scanLog(ctx, visit)
	}
	if r == nil || r.phase != replicatedRecoveryReady ||
		r.directory == nil || r.inventory == nil ||
		r.hardRecovery == nil {
		return ErrInvalidRecoveryState
	}
	if ctx == nil || visit == nil {
		return ErrInvalidOptions
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	r.phase = replicatedRecoveryScanning
	defer func() {
		if resultErr != nil {
			r.phase = replicatedRecoveryFailed
			r.scan = nil
			r.cleanup = nil
			r.releaseReplicatedTerms()
		}
	}()

	// Multiplication and conversion were checked during construction.
	maxEntries := r.options.Writer.MaxLogicalEntries
	lease, err := r.options.Writer.Budget.Acquire(maxEntries * 8)
	if err != nil {
		return fmt.Errorf("reserve replicated recovery terms: %w", err)
	}
	r.termLease = lease
	r.terms = make([]uint64, 0, int(maxEntries))

	names := make([]string, len(r.inventory.segments))
	for index, segment := range r.inventory.segments {
		names[index] = segment.file.name
	}

	w := r.options.Writer
	scan, err := wal.ScanReplicated(
		ctx,
		r.directory,
		names,
		wal.RaftScanOptions{
			DatabaseID:        r.options.DatabaseID,
			NodeID:            r.options.NodeID,
			HardStateTerm:     r.hardState.Term,
			MaxSegments:       w.MaxSegments,
			MaxJournalBytes:   w.MaxJournalBytes,
			MaxLogicalEntries: w.MaxLogicalEntries,
			Budget:            w.Budget,
		},
		func(view wal.RaftMutationView) error {
			if err := ctx.Err(); err != nil {
				return err
			}

			index := view.Mutation.ReplacementIndex
			if index == 0 || index > maxEntries ||
				index-1 > uint64(len(r.terms)) {
				return wal.ErrInvalidJournalHistory
			}

			if err := visit(view); err != nil {
				return err
			}

			// Scanner validation precedes this callback. Update the
			// independently owned table only after visitor success.
			prefixLength := int(index - 1)
			r.terms = append(r.terms[:prefixLength], view.Mutation.EntryTerm)
			return nil
		},
	)
	if err != nil {
		return err
	}

	var lastTerm uint64
	if len(r.terms) != 0 {
		lastTerm = r.terms[len(r.terms)-1]
	}
	if scan.LastLogIndex() != uint64(len(r.terms)) ||
		scan.LastLogTerm() != lastTerm {
		return wal.ErrInvalidJournalHistory
	}
	if err := r.validateSnapshotBoundaries(); err != nil {
		return err
	}

	cleanup, err := classifyReplicatedJournalTemporary(
		ctx, r.directory, r.inventory, scan,
	)
	if err != nil {
		return err
	}
	if err := r.reinspectReplicated(ctx); err != nil {
		return err
	}

	r.scan = scan
	r.cleanup = cleanup
	r.phase = replicatedRecoveryValidated
	return nil
}

// Close releases component resources before directory ownership.
//
// It performs no repair, synchronization or artifact removal. Nil, zero-value
// and repeated closure are harmless. Reentrant closure during scanning,
// snapshot restoration or finishing is rejected.
func (r *ReplicatedRecovery) Close() error {
	if r != nil && r.checkpointRecovery != nil {
		return r.checkpointRecovery.close()
	}
	if r == nil || r.phase == 0 ||
		r.phase == replicatedRecoveryClosed ||
		r.phase == replicatedRecoveryTransferred {
		return nil
	}
	if r.phase == replicatedRecoveryScanning ||
		r.phase == replicatedRecoveryFinishing ||
		r.phase == replicatedRecoveryRestoringSnapshot {
		return ErrInvalidRecoveryState
	}

	r.phase = replicatedRecoveryFailed
	r.scan = nil
	r.cleanup = nil
	r.releaseReplicatedTerms()

	var resultErr error
	if r.snapshotRecovery != nil {
		r.snapshotRecovery.Close()
		r.snapshotRecovery = nil
	}
	r.snapshotRead = false
	if r.hardRecovery != nil {
		resultErr = errors.Join(resultErr, r.hardRecovery.Close())
		r.hardRecovery = nil
	}

	if r.directory != nil {
		err := r.directory.Close()
		resultErr = errors.Join(resultErr, err)
		if errors.Is(err, filesystem.ErrOpenFiles) {
			// Preserve ownership when closure was refused. A later Close
			// can retry after the unexpected external handle is closed.
			return resultErr
		}
		r.directory = nil
	}

	r.inventory = nil
	r.hardState = raftstate.Record{}
	r.options = ReplicatedOptions{}
	r.phase = replicatedRecoveryClosed
	return resultErr
}

func (r *ReplicatedRecovery) releaseReplicatedTerms() {
	r.terms = nil
	r.termLease.Release()
	r.termLease = nil
}

func (r *ReplicatedRecovery) reinspectReplicated(ctx context.Context) error {
	current, err := inspectReplicatedNamespaceWithSnapshots(
		ctx, r.directory, r.options.Writer, r.options.Snapshots,
	)
	if err != nil {
		return errors.Join(ErrRecoveryTargetChanged, err)
	}
	return compareReplicatedInventories(r.inventory, current)
}

// These observations detect namespace, identity and size changes. They do not
// detect every same-size external content modification. Exclusive ownership
// and the prohibition on external mutation remain necessary assumptions.
func compareReplicatedInventories(
	expected, current *replicatedInventory,
) error {
	if expected == nil || current == nil ||
		len(expected.names) != len(current.names) ||
		len(expected.segments) != len(current.segments) ||
		expected.journalBytes != current.journalBytes {
		return ErrRecoveryTargetChanged
	}
	for index, name := range expected.names {
		if current.names[index] != name {
			return ErrRecoveryTargetChanged
		}
	}

	sameFile := func(a, b artifactFile) bool {
		return a.name == b.name && a.info.Size == b.info.Size &&
			a.info.Identity.Same(b.info.Identity)
	}
	sameGroup := func(a, b []artifactFile) bool {
		if len(a) != len(b) {
			return false
		}
		for index := range a {
			if !sameFile(a[index], b[index]) {
				return false
			}
		}
		return true
	}

	if !sameGroup(expected.hardStates, current.hardStates) ||
		!sameGroup(expected.hardTemps, current.hardTemps) ||
		!sameGroup(expected.snapshots, current.snapshots) ||
		!sameGroup(expected.snapshotTemps, current.snapshotTemps) {
		return ErrRecoveryTargetChanged
	}
	for index, segment := range expected.segments {
		other := current.segments[index]
		if segment.number != other.number || !sameFile(segment.file, other.file) {
			return ErrRecoveryTargetChanged
		}
	}
	if (expected.temporary == nil) != (current.temporary == nil) {
		return ErrRecoveryTargetChanged
	}
	if expected.temporary != nil &&
		(expected.temporary.number != current.temporary.number ||
			!sameFile(expected.temporary.file, current.temporary.file)) {
		return ErrRecoveryTargetChanged
	}
	return nil
}
