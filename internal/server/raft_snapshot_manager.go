package server

import (
	"context"
	"errors"

	"go-kvdb/internal/raft"
	"go-kvdb/internal/storage"
	"go-kvdb/internal/storage/snapshot"
	"go-kvdb/internal/storage/wal"
)

// raftSnapshotManager is owner-only. Workers never receive its file handles.
type raftSnapshotManager interface {
	raftSnapshotCapturer
	Stage(context.Context, raft.Snapshot, raft.SnapshotStage, []byte) (raft.SnapshotCompletion, snapshot.FileInfo, error)
	OpenTransfer() (*storage.SnapshotReader, error)
}

var _ raftSnapshotManager = (*raftNodeSnapshotCapturer)(nil)

func (c *raftNodeSnapshotCapturer) entry(index uint64) (wal.RaftReplacement, error) {
	entry, found := c.log.EntryAt(raft.LogIndex(index))
	if !found {
		return wal.RaftReplacement{}, errDriverInvariant
	}
	prefix, found := c.log.TermAt(entry.Index - 1)
	if !found {
		return wal.RaftReplacement{}, errDriverInvariant
	}
	value := wal.RaftReplacement{ReplacementIndex: index, RetainedPrefixTerm: uint64(prefix), EntryTerm: uint64(entry.Term), Command: entry.Command}
	switch entry.Kind {
	case raft.EntryCommand:
		value.Kind = wal.RaftEntryCommand
	case raft.EntryNoop:
		value.Kind = wal.RaftEntryNoop
	default:
		return wal.RaftReplacement{}, errDriverInvariant
	}
	return value, nil
}

func (c *raftNodeSnapshotCapturer) Stage(ctx context.Context, progress raft.Snapshot, stage raft.SnapshotStage, data []byte) (result raft.SnapshotCompletion, info snapshot.FileInfo, err error) {
	result = raft.SnapshotCompletion{TransferID: stage.Request.TransferID, Boundary: stage.Boundary}
	if c == nil || !c.compactionEnabled || c.adapter == nil || c.onRestore == nil {
		return result, info, errInvalidDriverOptions
	}
	if stage.Compact {
		if err = c.store.AbortIncomingSnapshot(); err != nil {
			return result, info, err
		}
		if stage.Boundary.LastIndex != progress.LastApplied {
			return result, info, errDriverInvariant
		}
		if c.lastInfo.Header.LastIncludedIndex == uint64(stage.Boundary.LastIndex) {
			info = c.lastInfo
		} else if c.lastPublished == stage.Boundary.LastIndex {
			info, err = c.store.ReadPublishedSnapshot(ctx, uint64(stage.Boundary.LastIndex))
		} else {
			info, err = c.Capture(ctx, progress)
		}
		if err != nil {
			return result, snapshot.FileInfo{}, err
		}
		if _, err = c.store.CompactSnapshot(ctx, info, uint64(stage.ExpectedLog.LastIndex), c.entry); err != nil {
			return result, snapshot.FileInfo{}, err
		}
		if err = c.log.compactPrefix(stage.Boundary, progress.LastApplied); err != nil {
			return result, snapshot.FileInfo{}, err
		}
		if err = c.adapter.adoptSnapshotLog(stage.ExpectedLog, stage.Boundary); err != nil {
			return result, snapshot.FileInfo{}, err
		}
		c.lastInfo = info
		c.lastPublished = stage.Boundary.LastIndex
		result.Installed = true
		return result, info, nil
	}
	request := stage.Request
	next, complete, err := c.store.ReceiveSnapshotChunk(ctx, uint64(request.From), storage.SnapshotChunk{LeaderTerm: uint64(request.Term), TransferID: request.TransferID, LastIncludedIndex: uint64(request.Boundary.LastIndex), LastIncludedTerm: uint64(request.Boundary.LastTerm), TotalSize: request.TotalSize, Offset: request.Offset, Final: request.Final, Data: data})
	if errors.Is(err, storage.ErrSnapshotOffset) {
		result.Rejected = true
		return result, info, nil
	}
	if err != nil {
		return result, info, err
	}
	result.NextOffset = next
	if !complete {
		return result, info, nil
	}
	sink := raftSnapshotRestoreSink{budget: c.adapter.log.budget}
	defer sink.Close()
	info, err = c.store.ReadIncomingSnapshot(ctx, &sink)
	if err != nil {
		return result, info, err
	}
	restored, err := sink.restore.Finish()
	if err != nil {
		return result, info, err
	}
	transferred := false
	defer func() {
		if !transferred {
			restored.Close()
		}
	}()
	var entries func(uint64) (wal.RaftReplacement, error)
	if stage.RetainSuffix {
		entries = c.entry
	}
	info, err = c.store.CommitIncomingSnapshot(ctx, uint64(stage.ExpectedLog.LastIndex), entries)
	if err != nil {
		return result, info, err
	}
	if stage.RetainSuffix {
		err = c.log.compactPrefix(stage.Boundary, stage.Boundary.LastIndex)
	} else {
		err = c.log.resetToSnapshot(stage.Boundary)
	}
	if err != nil {
		return result, info, err
	}
	if err = c.adapter.adoptSnapshotLog(stage.ExpectedLog, stage.Boundary); err != nil {
		return result, info, err
	}
	c.state = restored
	c.onRestore(restored)
	transferred = true
	c.lastPublished = stage.Boundary.LastIndex
	c.lastInfo = info
	result.Installed = true
	return result, info, nil
}

func (c *raftNodeSnapshotCapturer) OpenTransfer() (*storage.SnapshotReader, error) {
	if c == nil || !c.compactionEnabled {
		return nil, errInvalidDriverOptions
	}
	return c.store.OpenCheckpointSnapshot()
}
