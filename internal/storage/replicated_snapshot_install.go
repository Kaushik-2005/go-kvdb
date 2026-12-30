package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/snapshot"
	"go-kvdb/internal/storage/wal"
)

// SnapshotChunk borrows bytes only for a synchronous, owner-serialized call.
// It contains no protocol or Raft package types.
type SnapshotChunk struct {
	LeaderTerm, TransferID, LastIncludedIndex, LastIncludedTerm, TotalSize, Offset uint64
	Final                                                                          bool
	Data                                                                           []byte
}

type incomingSnapshot struct {
	sender  uint64
	request SnapshotChunk
	offset  uint64
	file    *filesystem.File
	info    snapshot.FileInfo
}

// ReceiveSnapshotChunk stages at most one incoming file. Partial-chunk
// acceptance does not establish durability, commitment or installation.
// Offset errors are predictable rejection; filesystem failures fail storage.
func (s *ReplicatedStorage) ReceiveSnapshotChunk(ctx context.Context, sender uint64, request SnapshotChunk) (next uint64, complete bool, err error) {
	if err = s.checkReady(); err != nil {
		return 0, false, err
	}
	if ctx == nil || s.options.Snapshots == nil || !s.options.Snapshots.EnableCompaction {
		return 0, false, ErrInvalidOptions
	}
	if err = ctx.Err(); err != nil {
		return 0, false, err
	}
	length := uint64(len(request.Data))
	if sender == 0 || sender == s.options.NodeID || request.TransferID == 0 || request.LeaderTerm == 0 || request.LastIncludedIndex == 0 ||
		request.LastIncludedTerm == 0 || request.LastIncludedTerm > request.LeaderTerm || request.TotalSize < 128 || request.TotalSize > snapshot.MaxSnapshotSize ||
		request.Offset > request.TotalSize || length == 0 || length > 64<<10 || length > request.TotalSize-request.Offset || request.Final != (length == request.TotalSize-request.Offset) {
		return 0, false, ErrInvalidOptions
	}
	known := false
	for _, member := range s.options.Snapshots.Members {
		if member == sender {
			known = true
		}
	}
	if !known {
		return 0, false, ErrInvalidOptions
	}
	hard, err := s.Current()
	if err != nil {
		return 0, false, err
	}
	if hard.Term != request.LeaderTerm {
		return 0, false, ErrSnapshotOffset
	}
	if current := s.incoming; current != nil {
		if current.sender != sender || current.request.TransferID != request.TransferID || current.request.LeaderTerm != request.LeaderTerm {
			if request.Offset != 0 {
				return 0, false, ErrSnapshotOffset
			}
			if err = s.AbortIncomingSnapshot(); err != nil {
				return 0, false, err
			}
		}
	}
	if s.incoming == nil {
		if request.Offset != 0 {
			return 0, false, ErrSnapshotOffset
		}
		names, e := s.directory.ReadEntries(s.options.Writer.MaxDirectoryEntries)
		if e != nil {
			return 0, false, e
		}
		if uint64(len(names)) >= s.options.Writer.MaxDirectoryEntries {
			return 0, false, filesystem.ErrEntryLimitExceeded
		}
		var temps uint64
		for _, name := range names {
			if strings.HasSuffix(name, ".tmp") {
				temps++
			}
		}
		if temps >= s.options.Writer.MaxTemporaryArtifacts {
			return 0, false, ErrTemporaryArtifactLimitExceeded
		}
		file, e := s.directory.CreateExclusive(installName(sender, request.TransferID))
		if e != nil {
			s.failed = true
			return 0, false, e
		}
		metadata := request
		metadata.Data = nil
		s.incoming = &incomingSnapshot{sender: sender, request: metadata, file: file}
	}
	current := s.incoming
	if current.request.LastIncludedIndex != request.LastIncludedIndex || current.request.LastIncludedTerm != request.LastIncludedTerm ||
		current.request.TotalSize != request.TotalSize || current.offset != request.Offset {
		return 0, false, ErrSnapshotOffset
	}
	n, err := current.file.WriteAt(request.Data, int64(request.Offset))
	if err == nil && n != len(request.Data) {
		err = io.ErrShortWrite
	}
	if err != nil {
		s.failed = true
		return 0, false, err
	}
	current.offset += length
	if !request.Final {
		return current.offset, false, nil
	}
	info, err := snapshot.ReadFile(context.WithoutCancel(ctx), current.file, s.options.Writer.Budget, snapshot.FileIdentity{DatabaseID: s.options.DatabaseID, ProfileID: s.options.Snapshots.ProfileID, Members: s.options.Snapshots.Members}, replicatedSnapshotDiscardSink{})
	if err != nil {
		s.failed = true
		return 0, false, err
	}
	if info.Header.LastIncludedIndex != request.LastIncludedIndex || info.Header.LastIncludedTerm != request.LastIncludedTerm || uint64(info.Size) != request.TotalSize {
		s.failed = true
		return 0, false, ErrInvalidSnapshotBoundary
	}
	current.info = info
	return current.offset, true, nil
}

var ErrSnapshotOffset = errors.New("storage: snapshot transfer association or offset mismatch")

// ReadIncomingSnapshot feeds private reconstruction; it neither publishes nor
// activates that state. Caller discards the reconstruction on every error.
func (s *ReplicatedStorage) ReadIncomingSnapshot(ctx context.Context, sink snapshot.BodySink) (snapshot.FileInfo, error) {
	if err := s.checkReady(); err != nil {
		return snapshot.FileInfo{}, err
	}
	if s.incoming == nil || s.incoming.file == nil || s.incoming.offset != s.incoming.request.TotalSize {
		return snapshot.FileInfo{}, ErrCheckpointBusy
	}
	return snapshot.ReadFile(ctx, s.incoming.file, s.options.Writer.Budget, snapshot.FileIdentity{DatabaseID: s.options.DatabaseID, ProfileID: s.options.Snapshots.ProfileID, Members: s.options.Snapshots.Members}, sink)
}

// CommitIncomingSnapshot publishes the validated file and its checkpoint.
// Private KV restoration must already have succeeded before this call.
func (s *ReplicatedStorage) CommitIncomingSnapshot(ctx context.Context, lastIndex uint64, entry func(uint64) (wal.RaftReplacement, error)) (snapshot.FileInfo, error) {
	if err := s.checkReady(); err != nil {
		return snapshot.FileInfo{}, err
	}
	if ctx == nil {
		return snapshot.FileInfo{}, ErrInvalidOptions
	}
	current := s.incoming
	if current == nil || current.file == nil || current.info.Size == 0 {
		return snapshot.FileInfo{}, ErrCheckpointBusy
	}
	ctx = context.WithoutCancel(ctx)
	name := fmt.Sprintf("snapshot-%020d.snap", current.request.LastIncludedIndex)
	file := current.file
	current.file = nil
	err := s.directory.PublishNew(file, name)
	err = errors.Join(err, file.Close())
	if err != nil {
		s.failed = true
		return snapshot.FileInfo{}, err
	}
	info := current.info
	if _, err = s.compactSnapshot(ctx, info, lastIndex, entry, true); err != nil {
		s.failed = true
		return snapshot.FileInfo{}, err
	}
	s.incoming = nil
	return info, nil
}

// AbortIncomingSnapshot discards only an unselected transfer file. It is
// owner-only; its cleanup is noncancelable and never removes a published file.
func (s *ReplicatedStorage) AbortIncomingSnapshot() error {
	if s == nil || s.incoming == nil {
		return nil
	}
	current := s.incoming
	s.incoming = nil
	if current.file == nil {
		return nil
	}
	info, err := current.file.Info()
	err = errors.Join(err, current.file.Close())
	if err == nil {
		err = s.directory.RemoveRegular(installName(current.sender, current.request.TransferID), info.Identity)
	}
	if err == nil {
		err = s.directory.Sync()
	}
	if err != nil {
		s.failed = true
	}
	return err
}

// SnapshotReader is exclusively owned by the Raft owner and must not be copied.
// Network workers receive copied chunks, never this handle or its directory
// bookkeeping. The owner must close every reader before closing storage.
type SnapshotReader struct {
	noCopy storageNoCopy
	owner  *ReplicatedStorage
	file   *filesystem.File
	Info   snapshot.FileInfo
}

// OpenCheckpointSnapshot pins the selected snapshot by an open descriptor.
// Compaction refuses to collect generations until all readers close.
func (s *ReplicatedStorage) OpenCheckpointSnapshot() (reader *SnapshotReader, err error) {
	if err = s.checkReady(); err != nil {
		return nil, err
	}
	if s.checkpointRecord == nil {
		return nil, snapshot.ErrNoSnapshot
	}
	record := s.checkpointRecord
	name := fmt.Sprintf("snapshot-%020d.snap", record.LastIncludedIndex)
	lease, err := s.options.Writer.Budget.Acquire(snapshot.HeaderSize)
	if err != nil {
		return nil, err
	}
	defer lease.Release()
	f, err := s.directory.OpenRegular(name, filesystem.AccessReadOnly)
	if err != nil {
		return nil, err
	}
	// Whole-file CRC and canonical body validation already completed at
	// publication/recovery. Immutable-file ownership permits bounded header
	// and descriptor checks here instead of rescanning the body on every RPC.
	observed, err := f.Info()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	info := s.checkpointSnapshot
	if observed.Size != info.Size || !observed.Identity.Same(info.Identity) {
		return nil, errors.Join(ErrRecoveryTargetChanged, f.Close())
	}
	var raw [snapshot.HeaderSize]byte
	n, err := f.ReadAt(raw[:], 0)
	if err == nil && n != len(raw) {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	header, err := snapshot.DecodeHeader(raw[:])
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if header != info.Header || uint64(info.Size) != record.SnapshotSize || header.LastIncludedTerm != record.LastIncludedTerm || header.LastIncludedIndex != record.LastIncludedIndex || header.BodyChecksum != record.SnapshotChecksum {
		return nil, errors.Join(ErrStorageInvariant, f.Close())
	}
	s.snapshotReaders++
	return &SnapshotReader{owner: s, file: f, Info: info}, nil
}

// ReadAt reads immutable snapshot bytes. It retains no destination reference.
func (r *SnapshotReader) ReadAt(dst []byte, offset int64) (int, error) {
	if r == nil || r.file == nil {
		return 0, ErrStorageClosed
	}
	return r.file.ReadAt(dst, offset)
}

// Close releases a reader exactly once and never releases directory ownership.
func (r *SnapshotReader) Close() error {
	if r == nil || r.file == nil {
		return nil
	}
	file := r.file
	r.file = nil
	r.owner.snapshotReaders--
	return file.Close()
}

// ReadPublishedSnapshot independently validates an existing publication.
func (s *ReplicatedStorage) ReadPublishedSnapshot(ctx context.Context, index uint64) (snapshot.FileInfo, error) {
	if err := s.checkReady(); err != nil {
		return snapshot.FileInfo{}, err
	}
	if ctx == nil || index == 0 || s.options.Snapshots == nil {
		return snapshot.FileInfo{}, ErrInvalidOptions
	}
	f, err := s.directory.OpenRegular(fmt.Sprintf("snapshot-%020d.snap", index), filesystem.AccessReadOnly)
	if err != nil {
		return snapshot.FileInfo{}, err
	}
	info, err := snapshot.ReadFile(ctx, f, s.options.Writer.Budget, snapshot.FileIdentity{DatabaseID: s.options.DatabaseID, ProfileID: s.options.Snapshots.ProfileID, Members: s.options.Snapshots.Members}, replicatedSnapshotDiscardSink{})
	err = errors.Join(err, f.Close())
	if err != nil {
		return snapshot.FileInfo{}, err
	}
	if info.Header.LastIncludedIndex != index {
		return snapshot.FileInfo{}, ErrInvalidSnapshotBoundary
	}
	return info, nil
}
