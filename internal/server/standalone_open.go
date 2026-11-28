package server

import (
	"context"
	"errors"

	"go-kvdb/internal/storage"
)

// OpenStandalone reconstructs private state and completes storage recovery.
//
// No server is returned before replay, repair, synchronization, and writer
// initialization succeed. Failed construction closes private state before
// releasing any remaining recovery ownership.
func OpenStandalone(
	ctx context.Context,
	path string,
	opts StandaloneOptions,
) (*Standalone, error) {
	return openStandaloneWith(ctx, path, opts, storage.BeginStandaloneRecovery)
}

func openStandaloneWith(
	ctx context.Context,
	path string,
	opts StandaloneOptions,
	begin func(context.Context, string, storage.Options) (*storage.Recovery, error),
) (_ *Standalone, resultErr error) {
	if begin == nil {
		return nil, ErrInvalidStandaloneOptions
	}
	server, err := newStandalonePreparation(ctx, opts)
	if err != nil {
		return nil, err
	}
	var recovery *storage.Recovery
	activated := false
	defer func() {
		if !activated {
			resultErr = errors.Join(resultErr, server.closeOwnedLocked())
		}
		if recovery != nil {
			resultErr = errors.Join(resultErr, recovery.Close())
		}
	}()

	recovery, err = begin(ctx, path, opts.storageOptions(server.budget))
	if err != nil {
		return nil, err
	}
	if recovery == nil {
		return nil, ErrStandaloneInvariant
	}
	metadata, err := recovery.Metadata()
	if err != nil {
		return nil, err
	}
	if err := validateStandaloneMetadata(metadata); err != nil {
		return nil, err
	}
	server.state, err = newStandaloneReplayState(
		metadata.Semantics.ProfileID, server.budget,
	)
	if err != nil {
		return nil, err
	}
	if err := recovery.Scan(ctx, func(command []byte) error {
		return replayStandaloneCommand(server.state, command)
	}); err != nil {
		return nil, err
	}

	opened, err := recovery.Finish(ctx)
	if opened != nil {
		server.persistence = opened
	}
	if err != nil {
		return nil, err
	}
	if opened == nil {
		return nil, ErrStandaloneInvariant
	}
	current, err := opened.Metadata()
	if err != nil {
		return nil, err
	}
	if current != metadata {
		return nil, ErrStandaloneInvariant
	}
	if err := recovery.Close(); err != nil {
		return nil, err
	}
	recovery = nil
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	server.phase = standaloneReady
	activated = true
	return server, nil
}
