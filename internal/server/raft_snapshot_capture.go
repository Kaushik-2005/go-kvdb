package server

import (
	"context"
	"errors"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage"
	"go-kvdb/internal/storage/snapshot"
)

// raftNodeSnapshotCapturer borrows dependencies owned by ReplicationNode.
// Only the Raft owner accesses it after startup.
type raftNodeSnapshotCapturer struct {
	state *kv.State
	store *storage.ReplicatedStorage
	log   *raftLogBuffer

	lastPublished     raft.LogIndex
	lastInfo          snapshot.FileInfo
	compactionEnabled bool
	adapter           *raftStorageAdapter
	onRestore         func(*kv.State)
}

var _ raftSnapshotCapturer = (*raftNodeSnapshotCapturer)(nil)

func (c *raftNodeSnapshotCapturer) Capture(
	ctx context.Context,
	progress raft.Snapshot,
) (snapshot.FileInfo, error) {
	if c == nil || c.state == nil || c.store == nil || c.log == nil || ctx == nil {
		return snapshot.FileInfo{}, errDriverInvariant
	}
	if err := ctx.Err(); err != nil {
		return snapshot.FileInfo{}, err
	}
	if progress.Lifecycle != raft.LifecycleReady ||
		progress.ApplyingIndex != 0 ||
		progress.WorkingHardState != progress.DurableHardState ||
		progress.LastApplied > progress.CommitIndex ||
		progress.CommitIndex > progress.Log.LastIndex ||
		c.log.Metadata() != progress.Log {
		return snapshot.FileInfo{}, errDriverInvariant
	}

	// No valid positive cut yet, or no advancement since the saved snapshot.
	// Reject without pinning KV state or touching the filesystem.
	if progress.LastApplied == 0 ||
		progress.LastApplied <= c.lastPublished {
		return snapshot.FileInfo{}, errDriverBusy
	}
	if c.compactionEnabled {
		if err := c.store.AbortIncomingSnapshot(); err != nil {
			return snapshot.FileInfo{}, errors.Join(errDriverUnavailable, err)
		}
	}

	term, found := c.log.TermAt(progress.LastApplied)
	if !found || term == 0 || term > progress.DurableHardState.Term {
		return snapshot.FileInfo{}, errDriverInvariant
	}
	before, err := c.store.Current()
	if err != nil {
		return snapshot.FileInfo{}, errors.Join(errDriverUnavailable, err)
	}
	if before.Term != uint64(progress.DurableHardState.Term) ||
		before.VotedFor != uint64(progress.DurableHardState.VotedFor) ||
		before.NodeID != uint64(progress.LocalID) {
		return snapshot.FileInfo{}, errDriverInvariant
	}

	view, err := c.state.BeginSnapshot()
	if err != nil {
		if errors.Is(err, resource.ErrExhausted) {
			return snapshot.FileInfo{}, err
		}
		return snapshot.FileInfo{}, errors.Join(errDriverInvariant, err)
	}
	defer view.Close()

	metadata, err := view.Metadata()
	if err != nil || metadata.Revision > uint64(progress.LastApplied) {
		return snapshot.FileInfo{}, errors.Join(errDriverInvariant, err)
	}

	info, publishErr := c.store.PublishSnapshot(
		ctx,
		uint64(progress.LastApplied),
		uint64(term),
		raftPinnedSnapshotSource{view: view},
	)

	// Publication errors may leave storage unusable. Do not resume consensus
	// merely because the snapshot operation itself was optional.
	after, currentErr := c.store.Current()
	if currentErr != nil {
		return snapshot.FileInfo{}, errors.Join(
			errDriverUnavailable, publishErr, currentErr,
		)
	}
	if after != before {
		return snapshot.FileInfo{}, errors.Join(
			errDriverInvariant, publishErr,
		)
	}
	if publishErr != nil {
		return snapshot.FileInfo{}, publishErr
	}

	if info.Header.DatabaseID != before.DatabaseID ||
		info.Header.LastIncludedIndex != uint64(progress.LastApplied) ||
		info.Header.LastIncludedTerm != uint64(term) ||
		info.Metadata != (snapshot.StateMetadata{
			Revision:     metadata.Revision,
			EntryCount:   metadata.EntryCount,
			SessionCount: metadata.SessionCount,
			KVBytes:      metadata.KVBytes,
		}) {
		return snapshot.FileInfo{}, errDriverInvariant
	}
	c.lastPublished = progress.LastApplied
	c.lastInfo = info
	return info, nil
}

// raftPinnedSnapshotSource borrows a live export view for one synchronous
// publication. The capturer closes the view before returning to the owner.
type raftPinnedSnapshotSource struct {
	view *kv.Snapshot
}

func (s raftPinnedSnapshotSource) Metadata() (snapshot.StateMetadata, error) {
	v, err := s.view.Metadata()
	return snapshot.StateMetadata{
		Revision:     v.Revision,
		EntryCount:   v.EntryCount,
		SessionCount: v.SessionCount,
		KVBytes:      v.KVBytes,
	}, err
}

func (s raftPinnedSnapshotSource) Entry(index int) (snapshot.SourceEntry, error) {
	v, err := s.view.Entry(index)
	return snapshot.SourceEntry{
		Key:   v.Key,
		Value: v.Value,
	}, err
}

func (s raftPinnedSnapshotSource) Session(index int) (snapshot.SessionRecord, error) {
	v, err := s.view.Session(index)
	return snapshot.SessionRecord{
		SessionID:     [16]byte(v.SessionID),
		RequestNumber: v.RequestNumber,
		Command:       v.Command,
		Result:        v.Result,
	}, err
}

// CaptureSnapshot publishes state at the owner's current applied boundary.
// Followers may capture their applied state too. Capture does not establish
// read authority, compact logs, or install a snapshot on another node.
func (n *ReplicationNode) CaptureSnapshot(
	ctx context.Context,
) (snapshot.FileInfo, error) {
	if n == nil {
		return snapshot.FileInfo{}, errDriverUnavailable
	}
	return n.driver.CaptureSnapshot(ctx)
}
