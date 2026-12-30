package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"go-kvdb/internal/storage/checkpoint"
	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/snapshot"
	"go-kvdb/internal/storage/wal"
)

var (
	ErrCheckpointBusy        = errors.New("storage: checkpoint resources busy")
	ErrCheckpointNotAdvanced = errors.New("storage: snapshot boundary did not advance")
	ErrCheckpointExhausted   = errors.New("storage: checkpoint generation exhausted")
)

// CheckpointError distinguishes selector uncertainty from predictable rejection.
// A selected checkpoint may survive any error after publication was invoked.
type CheckpointError struct {
	MayHaveSelected bool
	StoreUsable     bool
	Err             error
}

func (e *CheckpointError) Error() string {
	if e == nil {
		return "storage: nil checkpoint error"
	}
	return fmt.Sprintf("storage: checkpoint selected=%t usable=%t: %v", e.MayHaveSelected, e.StoreUsable, e.Err)
}
func (e *CheckpointError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// CompactSnapshot rewrites the complete retained logical suffix into a fresh
// journal generation, then publishes its checkpoint before deleting old data.
// The owner establishes that info describes applied state. entry is borrowed,
// deterministic, non-reentrant and stable for the entire operation.
// Journal sequences never reset. No automatic retry or rollback occurs.
func (s *ReplicatedStorage) CompactSnapshot(ctx context.Context, info snapshot.FileInfo, lastIndex uint64, entry func(uint64) (wal.RaftReplacement, error)) (record checkpoint.Record, err error) {
	return s.compactSnapshot(ctx, info, lastIndex, entry, false)
}

func (s *ReplicatedStorage) compactSnapshot(ctx context.Context, info snapshot.FileInfo, lastIndex uint64, entry func(uint64) (wal.RaftReplacement, error), install bool) (record checkpoint.Record, err error) {
	mutated, selected := false, false
	var next *wal.RaftLog
	defer func() {
		if err != nil {
			if mutated {
				s.failed = true
			}
			err = errors.Join(err, next.Close())
			err = &CheckpointError{MayHaveSelected: selected, StoreUsable: !mutated && s != nil && !s.failed, Err: err}
			record = checkpoint.Record{}
		}
	}()
	if err = s.checkReady(); err != nil {
		return record, err
	}
	if ctx == nil || s.options.Snapshots == nil || !s.options.Snapshots.EnableCompaction {
		return record, ErrInvalidOptions
	}
	if s.snapshotReaders != 0 || (!install && s.incoming != nil) {
		return record, ErrCheckpointBusy
	}
	if err = ctx.Err(); err != nil {
		return record, err
	}
	hard, err := s.Current()
	if err != nil {
		return record, err
	}
	position, err := s.journal.Position()
	if err != nil {
		return record, err
	}
	cut := info.Header.LastIncludedIndex
	if cut == 0 || cut > lastIndex || info.Header.LastIncludedTerm == 0 || info.Header.LastIncludedTerm > hard.Term || info.Header.LastIncludedTerm < position.BaseTerm {
		return record, ErrInvalidSnapshotBoundary
	}
	if cut <= position.BaseIndex {
		return record, ErrCheckpointNotAdvanced
	}
	if lastIndex > cut && entry == nil {
		return record, ErrInvalidOptions
	}
	count := lastIndex - cut
	if count > s.options.Writer.MaxLogicalEntries {
		return record, wal.ErrLogicalLogLimitExceeded
	}
	if position.LastSequence == ^uint64(0) || count > ^uint64(0)-position.LastSequence {
		return record, wal.ErrJournalSequenceExhausted
	}
	if position.Generation == ^uint64(0) {
		return record, ErrCheckpointExhausted
	}
	generation := position.Generation + 1
	name := fmt.Sprintf("snapshot-%020d.snap", cut)
	f, err := s.directory.OpenRegular(name, filesystem.AccessReadOnly)
	if err != nil {
		return record, err
	}
	validated, readErr := snapshot.ReadFile(ctx, f, s.options.Writer.Budget, snapshot.FileIdentity{DatabaseID: s.options.DatabaseID, ProfileID: s.options.Snapshots.ProfileID, Members: s.options.Snapshots.Members}, replicatedSnapshotDiscardSink{})
	err = errors.Join(readErr, f.Close())
	if err != nil {
		return record, err
	}
	if validated != info {
		return record, ErrRecoveryTargetChanged
	}
	w := s.options.Writer
	segments, total, active := uint64(1), uint64(wal.RaftFileHeaderSize), uint64(wal.RaftFileHeaderSize)
	prefixTerm := info.Header.LastIncludedTerm
	for offset := uint64(0); offset < count; offset++ {
		i := cut + offset + 1
		replacement, e := entry(i)
		if e != nil {
			return record, e
		}
		if replacement.ReplacementIndex != i || replacement.RetainedPrefixTerm != prefixTerm || replacement.EntryTerm < prefixTerm || replacement.EntryTerm > hard.Term {
			return record, wal.ErrInvalidJournalHistory
		}
		size, e := wal.RaftMutationEncodedSize(wal.RaftMutation{Kind: replacement.Kind, JournalSequence: 1, ReplacementIndex: i, RetainedPrefixTerm: prefixTerm, EntryTerm: replacement.EntryTerm, Command: replacement.Command})
		if e != nil {
			return record, e
		}
		if uint64(size) > w.SegmentTarget-active {
			if wal.RaftFileHeaderSize > w.MaxJournalBytes-total {
				return record, wal.ErrWALSizeLimitExceeded
			}
			segments++
			total += wal.RaftFileHeaderSize
			active = wal.RaftFileHeaderSize
		}
		if uint64(size) > w.MaxJournalBytes-total {
			return record, wal.ErrWALSizeLimitExceeded
		}
		total += uint64(size)
		active += uint64(size)
		prefixTerm = replacement.EntryTerm
	}
	if segments > w.MaxSegments {
		return record, wal.ErrSegmentLimitExceeded
	}
	names, err := s.directory.ReadEntries(w.MaxDirectoryEntries)
	if err != nil {
		return record, err
	}
	if uint64(len(names)) > w.MaxDirectoryEntries || segments+2 > w.MaxDirectoryEntries-uint64(len(names)) {
		return record, filesystem.ErrEntryLimitExceeded
	}
	preparation, err := wal.PrepareReplicatedWriter(w)
	if err != nil {
		return record, err
	}
	defer preparation.Close()
	headerLease, err := w.Budget.Acquire(wal.RaftFileHeaderSize)
	if err != nil {
		return record, err
	}
	defer headerLease.Release()
	if err = ctx.Err(); err != nil {
		return record, err
	}
	ctx = context.WithoutCancel(ctx)
	mutated = true
	first := position.LastSequence + 1
	finalName, err := checkpoint.JournalName(generation, 1)
	if err != nil {
		return record, err
	}
	temporary := "." + finalName + ".tmp"
	file, err := s.directory.CreateExclusive(temporary)
	if err != nil {
		return record, err
	}
	var raw [wal.RaftFileHeaderSize]byte
	_, encodeErr := wal.EncodeRaftFileHeader(raw[:], wal.RaftFileHeader{DatabaseID: s.options.DatabaseID, NodeID: s.options.NodeID, SegmentNumber: 1, FirstJournalSequence: first})
	if encodeErr == nil {
		var n int
		n, encodeErr = file.WriteAt(raw[:], 0)
		if encodeErr == nil && n != len(raw) {
			encodeErr = io.ErrShortWrite
		}
	}
	if encodeErr == nil {
		encodeErr = s.directory.PublishNew(file, finalName)
	}
	err = errors.Join(encodeErr, file.Close())
	if err != nil {
		return record, err
	}
	observed, err := s.directory.StatRegular(finalName)
	if err != nil {
		return record, err
	}
	names, err = s.directory.ReadEntries(w.MaxDirectoryEntries)
	if err != nil {
		return record, err
	}
	next, err = preparation.Open(s.directory, wal.RaftWriterState{
		Generation: generation, BaseIndex: cut, BaseTerm: info.Header.LastIncludedTerm, FirstSequence: first,
		DatabaseID: s.options.DatabaseID, NodeID: s.options.NodeID, HardStateTerm: hard.Term, LastSequence: position.LastSequence,
		DirectoryEntries: uint64(len(names)), Segments: []wal.RaftSegmentInfo{{Name: finalName, SegmentNumber: 1, Identity: observed.Identity, ObservedSize: wal.RaftFileHeaderSize, FirstSequence: first, ValidatedEnd: wal.RaftFileHeaderSize}},
	})
	if err != nil {
		return record, err
	}
	for offset := uint64(0); offset < count; offset++ {
		replacement, e := entry(cut + offset + 1)
		if e != nil {
			return record, e
		}
		if _, e = next.ReplaceAndSync(hard.Term, replacement); e != nil {
			return record, e
		}
	}
	record = checkpoint.Record{DatabaseID: s.options.DatabaseID, NodeID: s.options.NodeID, Generation: generation, LastIncludedIndex: cut, LastIncludedTerm: info.Header.LastIncludedTerm, FirstSequence: first, SnapshotSize: uint64(info.Size), SnapshotChecksum: info.Header.BodyChecksum, ProfileID: info.Header.ProfileID, Members: info.Header.Members}
	selected = true // Conservatively includes creation/write/close of the selector.
	if err = s.publishCheckpoint(record); err != nil {
		return record, err
	}
	if s.checkpointObserver != nil {
		if err = s.checkpointObserver("selected"); err != nil {
			return record, err
		}
	}
	if err = s.journal.Close(); err != nil {
		return record, err
	}
	if err = s.cleanupCheckpoint(record); err != nil {
		return record, err
	}
	s.journal = next
	next = nil
	s.checkpointRecord = &record
	s.checkpointSnapshot = info
	return record, nil
}

func (s *ReplicatedStorage) publishCheckpoint(record checkpoint.Record) (err error) {
	lease, err := s.options.Writer.Budget.Acquire(checkpoint.RecordSize)
	if err != nil {
		return err
	}
	defer lease.Release()
	var raw [checkpoint.RecordSize]byte
	if _, err = checkpoint.EncodeRecord(raw[:], record); err != nil {
		return err
	}
	name, err := checkpoint.Name(record.Generation)
	if err != nil {
		return err
	}
	temporary, err := checkpoint.TemporaryName(record.Generation)
	if err != nil {
		return err
	}
	f, err := s.directory.CreateExclusive(temporary)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	n, err := f.WriteAt(raw[:], 0)
	if err != nil {
		return err
	}
	if n != len(raw) {
		return io.ErrShortWrite
	}
	var check [checkpoint.RecordSize]byte
	n, err = f.ReadAt(check[:], 0)
	if err != nil {
		return err
	}
	if n != len(check) {
		return io.ErrUnexpectedEOF
	}
	decoded, err := checkpoint.DecodeRecord(check[:])
	if err != nil {
		return err
	}
	if decoded != record {
		return ErrStorageInvariant
	}
	return s.directory.PublishNew(f, name)
}

func (s *ReplicatedStorage) cleanupCheckpoint(record checkpoint.Record) error {
	namespace, err := inspectCheckpointNamespace(context.Background(), s.directory, s.options)
	if err != nil {
		return err
	}
	if namespace.selected == nil || *namespace.selected != record {
		return ErrStorageInvariant
	}
	selectedName := fmt.Sprintf("snapshot-%020d.snap", record.LastIncludedIndex)
	garbage := append([]artifactFile(nil), namespace.garbage...)
	for _, file := range namespace.snapshots {
		if file.name != selectedName {
			garbage = append(garbage, file)
		}
	}
	seen := make(map[string]bool, len(garbage))
	for _, file := range garbage {
		if seen[file.name] {
			continue
		}
		seen[file.name] = true
		if strings.HasPrefix(file.name, "hardstate-") || strings.HasPrefix(file.name, ".hardstate-") {
			return ErrStorageInvariant
		}
		if err = s.directory.RemoveRegular(file.name, file.info.Identity); err != nil {
			return err
		}
		if s.checkpointObserver != nil {
			if err = s.checkpointObserver("removed"); err != nil {
				return err
			}
		}
	}
	return s.directory.Sync()
}
