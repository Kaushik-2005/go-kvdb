package storage

import (
	"context"
	"errors"
	"reflect"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/snapshot"
)

// ErrInvalidSnapshotBoundary identifies snapshot metadata inconsistent with
// the validated journal or selected checkpoint.
var ErrInvalidSnapshotBoundary = errors.New("storage: snapshot boundary does not match full journal")

func (r *ReplicatedRecovery) snapshotRecoveryOptions() snapshot.RecoveryOptions {
	configured := r.options.Snapshots
	return snapshot.RecoveryOptions{
		Expected: snapshot.FileIdentity{
			DatabaseID: r.options.DatabaseID,
			ProfileID:  configured.ProfileID,
			Members:    configured.Members,
		},
		HardStateTerm:         r.hardState.Term,
		MaxDirectoryEntries:   r.options.Writer.MaxDirectoryEntries,
		MaxPublishedSnapshots: configured.MaxPublishedSnapshots,
		Budget:                r.options.Writer.Budget,
	}
}

// RecoveredSnapshot returns copied selected metadata only after the required
// journal and snapshot/checkpoint relationships have passed validation. It
// grants no authority to activate restored state. Disabled or absent snapshots
// return zero FileInfo and false.
func (r *ReplicatedRecovery) RecoveredSnapshot() (snapshot.FileInfo, bool, error) {
	if r != nil && r.checkpointRecovery != nil {
		return r.checkpointRecovery.selectedSnapshot()
	}
	if r == nil || r.phase != replicatedRecoveryValidated {
		return snapshot.FileInfo{}, false, ErrInvalidRecoveryState
	}
	if r.snapshotRecovery == nil {
		return snapshot.FileInfo{}, false, nil
	}
	return r.snapshotRecovery.Selected()
}

// ReadSnapshot restores the selected snapshot through a borrowed private sink.
// It may succeed once. The caller must discard ALL reconstruction on failure
// and must not activate or finish it until combined recovery succeeds.
//
// Invalid arguments and pre-admission cancellation preserve validated state.
// Every error after admission permanently fails recovery. No cleanup, sync,
// publication or KV application occurs here. Reentrant closure is rejected.
func (r *ReplicatedRecovery) ReadSnapshot(ctx context.Context, sink snapshot.BodySink) (result snapshot.FileInfo, resultErr error) {
	if r != nil && r.checkpointRecovery != nil {
		return r.checkpointRecovery.readSnapshot(ctx, sink)
	}
	if r == nil || r.phase != replicatedRecoveryValidated || r.snapshotRead {
		return snapshot.FileInfo{}, ErrInvalidRecoveryState
	}
	if nilReplicatedSnapshotArgument(ctx) || nilReplicatedSnapshotArgument(sink) {
		return snapshot.FileInfo{}, ErrInvalidOptions
	}
	if err := ctx.Err(); err != nil {
		return snapshot.FileInfo{}, err
	}
	_, found, err := r.RecoveredSnapshot()
	if err != nil {
		return snapshot.FileInfo{}, err
	}
	if !found {
		return snapshot.FileInfo{}, snapshot.ErrNoSnapshot
	}

	r.phase = replicatedRecoveryRestoringSnapshot
	defer func() {
		if resultErr != nil {
			r.phase = replicatedRecoveryFailed
			r.scan = nil
			r.cleanup = nil
			r.releaseReplicatedTerms()
			result = snapshot.FileInfo{}
		} else {
			r.phase = replicatedRecoveryValidated
		}
	}()
	if err := r.reinspectReplicated(ctx); err != nil {
		return snapshot.FileInfo{}, err
	}
	info, err := r.snapshotRecovery.ReadSelected(ctx, sink)
	if err != nil {
		return snapshot.FileInfo{}, err
	}
	if err := r.reinspectReplicated(ctx); err != nil {
		return snapshot.FileInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return snapshot.FileInfo{}, err
	}
	r.snapshotRead = true
	return info, nil
}

func nilReplicatedSnapshotArgument(value any) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func (r *ReplicatedRecovery) validateSnapshotBoundaries() error {
	if r.snapshotRecovery == nil {
		return nil
	}
	count, err := r.snapshotRecovery.PublishedCount()
	if err != nil {
		return err
	}
	if count != len(r.inventory.snapshots) {
		return ErrRecoveryTargetChanged
	}
	for index := 0; index < count; index++ {
		info, err := r.snapshotRecovery.Published(index)
		if err != nil {
			return err
		}
		boundary := info.Header.LastIncludedIndex
		if boundary == 0 || boundary > uint64(len(r.terms)) ||
			r.terms[int(boundary-1)] != info.Header.LastIncludedTerm {
			return ErrInvalidSnapshotBoundary
		}
		observed := r.inventory.snapshots[index]
		if info.Size != observed.info.Size || !info.Identity.Same(observed.info.Identity) {
			return ErrRecoveryTargetChanged
		}
	}
	return nil
}

type replicatedSnapshotDiscardSink struct{}

func (replicatedSnapshotDiscardSink) Begin(snapshot.StateMetadata) error      { return nil }
func (replicatedSnapshotDiscardSink) AddEntry(snapshot.KVRecord) error        { return nil }
func (replicatedSnapshotDiscardSink) AddSession(snapshot.SessionRecord) error { return nil }

// Recheck full contents before the first component is allowed to repair files.
func (r *ReplicatedRecovery) revalidateRecoveredSnapshots(ctx context.Context) error {
	if err := r.validateSnapshotBoundaries(); err != nil {
		return err
	}
	if r.snapshotRecovery == nil {
		return nil
	}
	for index, observed := range r.inventory.snapshots {
		if err := ctx.Err(); err != nil {
			return err
		}
		expected, err := r.snapshotRecovery.Published(index)
		if err != nil {
			return err
		}
		file, err := r.directory.OpenRegular(observed.name, filesystem.AccessReadOnly)
		if err != nil {
			return err
		}
		info, readErr := snapshot.ReadFile(ctx, file, r.options.Writer.Budget,
			r.snapshotRecoveryOptions().Expected, replicatedSnapshotDiscardSink{})
		closeErr := file.Close()
		if err := errors.Join(readErr, closeErr); err != nil {
			return err
		}
		if info != expected {
			return ErrRecoveryTargetChanged
		}
	}
	return nil
}

// Compute permitted snapshot cleanup before mutation. Classification and actual
// removal remain owned by snapshot.Recovery; this inventory only constrains the
// exact expected namespace transition.
func (r *ReplicatedRecovery) expectedAfterSnapshots(before *replicatedInventory) (*replicatedInventory, error) {
	if before == nil || len(before.snapshotTemps) > 1 {
		return nil, ErrStorageInvariant
	}
	if len(before.snapshotTemps) == 0 {
		return before, nil
	}
	if r.snapshotRecovery == nil {
		return nil, ErrStorageInvariant
	}
	name := before.snapshotTemps[0].name
	expected := *before
	expected.snapshotTemps = nil
	expected.names = make([]string, 0, len(before.names)-1)
	for _, candidate := range before.names {
		if candidate != name {
			expected.names = append(expected.names, candidate)
		}
	}
	if len(expected.names) != len(before.names)-1 {
		return nil, ErrStorageInvariant
	}
	return &expected, nil
}
