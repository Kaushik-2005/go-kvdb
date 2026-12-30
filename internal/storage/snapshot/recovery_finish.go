package snapshot

import (
	"context"
	"errors"

	"go-kvdb/internal/storage/filesystem"
)

type snapshotRecoveryMutations struct {
	open          func(string) (*filesystem.File, error)
	syncFile      func(*filesystem.File) error
	close         func(*filesystem.File) error
	remove        func(string, filesystem.FileIdentity) error
	syncDirectory func() error
}

func nativeSnapshotRecoveryMutations(dir *filesystem.Directory) snapshotRecoveryMutations {
	return snapshotRecoveryMutations{
		open: func(name string) (*filesystem.File, error) {
			return dir.OpenRegular(name, filesystem.AccessReadWrite)
		},
		syncFile:      func(file *filesystem.File) error { return file.Sync() },
		close:         func(file *filesystem.File) error { return file.Close() },
		remove:        dir.RemoveRegular,
		syncDirectory: dir.Sync,
	}
}

// Finish completes recovery synchronization and authorized temporary cleanup.
//
// The coordinator must complete database-wide validation first. When a
// published snapshot exists, ReadSelected must have succeeded. Retain selected
// metadata before this call: successful completion releases the observations.
//
// Cancellation is honored until synchronization begins. Afterwards required
// durability work proceeds without cancellation or reports failure. An
// operational failure permanently fails this instance; do not retry it.
//
// Success neither finishes KV restoration nor activates state, deletes published
// snapshots, authorizes journal deletion or releases directory ownership.
func (r *Recovery) Finish(ctx context.Context) error {
	if !r.validated() {
		return ErrInvalidRecoveryState
	}
	return r.finishWithMutations(ctx, nativeSnapshotRecoveryMutations(r.directory))
}

func (r *Recovery) finishWithMutations(ctx context.Context, mutations snapshotRecoveryMutations) (resultErr error) {
	if !r.validated() {
		return ErrInvalidRecoveryState
	}
	if nilBodyArgument(ctx) {
		return ErrInvalidArgument
	}
	if len(r.plan.published) != 0 && !r.selectedRead {
		return ErrInvalidRecoveryState
	}

	r.phase = snapshotRecoveryFinishing
	defer func() {
		if resultErr != nil {
			r.phase = snapshotRecoveryFailed
		}
	}()

	if temporary := r.plan.temporary; temporary != nil {
		if temporary.kind != snapshotTemporaryRedundant && temporary.kind != snapshotTemporaryUnpublished {
			return ErrUnexpectedArtifact
		}
	}
	if err := verifySnapshotRecoveryNamespace(ctx, r.directory, r.options, r.plan); err != nil {
		return err
	}

	// Revalidate all complete contents before any synchronization or removal.
	for _, observation := range r.plan.published {
		info, err := readSnapshotRecoveryFile(ctx, r.directory, r.options, observation, discardSnapshotBody{})
		if err != nil {
			return err
		}
		if info != observation.info {
			return ErrRecoveryTargetChanged
		}
	}
	if err := verifySnapshotRecoveryNamespace(ctx, r.directory, r.options, r.plan); err != nil {
		return err
	}

	// Final cancellation boundary before durability operations.
	if err := ctx.Err(); err != nil {
		return err
	}
	durabilityContext := context.WithoutCancel(ctx)
	for _, observation := range r.plan.published {
		if err := syncSnapshotRecoveryFile(r.directory, observation, mutations); err != nil {
			return err
		}
	}
	if err := mutations.syncDirectory(); err != nil {
		return err
	}

	if err := verifySnapshotRecoveryNamespace(durabilityContext, r.directory, r.options, r.plan); err != nil {
		return err
	}
	if temporary := r.plan.temporary; temporary != nil {
		current, err := r.directory.StatRegular(temporary.name)
		if err != nil {
			return errors.Join(ErrRecoveryTargetChanged, err)
		}
		if current.Size != temporary.observed.Size || !current.Identity.Same(temporary.observed.Identity) {
			return ErrRecoveryTargetChanged
		}
		if err := mutations.remove(temporary.name, temporary.observed.Identity); err != nil {
			return err
		}
	}

	// Mandatory even when no temporary name needed removal.
	if err := mutations.syncDirectory(); err != nil {
		return err
	}
	completedPlan := &snapshotRecoveryPlan{published: r.plan.published}
	if err := verifySnapshotRecoveryNamespace(durabilityContext, r.directory, r.options, completedPlan); err != nil {
		return err
	}

	r.phase = snapshotRecoveryFinished
	r.plan = nil
	r.directory = nil
	r.options = RecoveryOptions{}
	r.selectedRead = false
	return nil
}

func syncSnapshotRecoveryFile(dir *filesystem.Directory, observation snapshotPublishedObservation, mutations snapshotRecoveryMutations) (resultErr error) {
	file, err := mutations.open(observation.name)
	defer func() {
		if file != nil {
			owned := file
			file = nil
			resultErr = errors.Join(resultErr, mutations.close(owned))
		}
	}()
	if err != nil {
		return err
	}
	if file == nil {
		return ErrInvalidRecoveryState
	}

	descriptor, err := file.Info()
	if err != nil {
		return err
	}
	if descriptor.Size != observation.observed.Size || !descriptor.Identity.Same(observation.observed.Identity) {
		return ErrRecoveryTargetChanged
	}
	current, err := dir.StatRegular(observation.name)
	if err != nil {
		return errors.Join(ErrRecoveryTargetChanged, err)
	}
	if current.Size != observation.observed.Size || !current.Identity.Same(observation.observed.Identity) {
		return ErrRecoveryTargetChanged
	}
	return mutations.syncFile(file)
}
