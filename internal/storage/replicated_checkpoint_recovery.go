package storage

import (
	"context"
	"errors"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/raftstate"
	"go-kvdb/internal/storage/snapshot"
	"go-kvdb/internal/storage/wal"
)

type checkpointRecovery struct {
	directory    *filesystem.Directory
	options      ReplicatedOptions
	phase        replicatedRecoveryPhase
	namespace    *checkpointNamespace
	hardRecovery *raftstate.Recovery
	hard         raftstate.Record
	snapshots    []snapshot.FileInfo
	selected     *snapshot.FileInfo
	read         bool
	terms        []uint64
	lease        *resource.Reservation
	scan         *wal.RaftScanResult
	cleanup      *replicatedJournalCleanup
}

func beginCheckpointRecovery(ctx context.Context, path string, opts ReplicatedOptions) (_ *checkpointRecovery, err error) {
	dir, err := filesystem.AcquireDirectory(path)
	if err != nil {
		return nil, err
	}
	r := &checkpointRecovery{directory: dir, options: opts, phase: replicatedRecoveryReady}
	defer func() {
		if err != nil {
			err = errors.Join(err, r.close())
		}
	}()
	r.namespace, err = inspectCheckpointNamespace(ctx, dir, opts)
	if err != nil {
		return nil, err
	}
	r.hardRecovery, err = raftstate.BeginRecovery(ctx, dir, raftstate.Options{DatabaseID: opts.DatabaseID, NodeID: opts.NodeID, MaxDirectoryEntries: opts.Writer.MaxDirectoryEntries, Budget: opts.Writer.Budget})
	if err != nil {
		return nil, err
	}
	r.hard, err = r.hardRecovery.Record()
	if err != nil {
		return nil, err
	}
	if r.namespace.selected != nil && r.namespace.selected.LastIncludedTerm > r.hard.Term {
		return nil, ErrStorageInvariant
	}
	for _, file := range r.namespace.snapshots {
		info, e := r.readFile(ctx, file, replicatedSnapshotDiscardSink{})
		if e != nil {
			return nil, e
		}
		if info.Header.LastIncludedTerm > r.hard.Term {
			return nil, ErrInvalidSnapshotBoundary
		}
		if len(r.snapshots) > 0 && info.Header.LastIncludedTerm < r.snapshots[len(r.snapshots)-1].Header.LastIncludedTerm {
			return nil, ErrInvalidSnapshotBoundary
		}
		r.snapshots = append(r.snapshots, info)
	}
	if record := r.namespace.selected; record != nil {
		for i, info := range r.snapshots {
			if info.Header.LastIncludedIndex == record.LastIncludedIndex {
				if info.Header.LastIncludedTerm != record.LastIncludedTerm || uint64(info.Size) != record.SnapshotSize || info.Header.BodyChecksum != record.SnapshotChecksum {
					return nil, ErrInvalidSnapshotBoundary
				}
				copyInfo := r.snapshots[i]
				r.selected = &copyInfo
			}
		}
		if r.selected == nil {
			return nil, ErrInvalidSnapshotBoundary
		}
	}
	return r, nil
}

func (r *checkpointRecovery) readFile(ctx context.Context, observed artifactFile, sink snapshot.BodySink) (result snapshot.FileInfo, err error) {
	f, err := r.directory.OpenRegular(observed.name, filesystem.AccessReadOnly)
	if err != nil {
		return result, err
	}
	defer func() {
		err = errors.Join(err, f.Close())
		if err != nil {
			result = snapshot.FileInfo{}
		}
	}()
	result, err = snapshot.ReadFile(ctx, f, r.options.Writer.Budget, snapshot.FileIdentity{DatabaseID: r.options.DatabaseID, ProfileID: r.options.Snapshots.ProfileID, Members: r.options.Snapshots.Members}, sink)
	if err == nil {
		index, e := snapshot.ParsePublishedName(observed.name)
		if e != nil || index != result.Header.LastIncludedIndex {
			err = ErrInvalidSnapshotBoundary
		}
	}
	if err == nil && (result.Size != observed.info.Size || !result.Identity.Same(observed.info.Identity)) {
		err = ErrRecoveryTargetChanged
	}
	return result, err
}

func (r *checkpointRecovery) boundary() (uint64, uint64) {
	if r.namespace != nil && r.namespace.selected != nil {
		return r.namespace.selected.LastIncludedIndex, r.namespace.selected.LastIncludedTerm
	}
	return 0, 0
}

func (r *checkpointRecovery) scanLog(ctx context.Context, visit func(wal.RaftMutationView) error) (err error) {
	if r.phase != replicatedRecoveryReady {
		return ErrInvalidRecoveryState
	}
	if ctx == nil || visit == nil {
		return ErrInvalidOptions
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	r.phase = replicatedRecoveryScanning
	defer func() {
		if err != nil {
			r.phase = replicatedRecoveryFailed
			r.release()
		} else {
			r.phase = replicatedRecoveryValidated
		}
	}()
	r.lease, err = r.options.Writer.Budget.Acquire(r.options.Writer.MaxLogicalEntries * 8)
	if err != nil {
		return err
	}
	r.terms = make([]uint64, 0, int(r.options.Writer.MaxLogicalEntries))
	names := make([]string, len(r.namespace.active))
	for i, file := range r.namespace.active {
		names[i] = file.file.name
	}
	w := r.options.Writer
	options := wal.RaftScanOptions{DatabaseID: r.options.DatabaseID, NodeID: r.options.NodeID, HardStateTerm: r.hard.Term, MaxSegments: w.MaxSegments, MaxJournalBytes: w.MaxJournalBytes, MaxLogicalEntries: w.MaxLogicalEntries, Budget: w.Budget}
	base, baseTerm := r.boundary()
	if record := r.namespace.selected; record != nil {
		options.Generation = record.Generation
		options.BaseIndex = base
		options.BaseTerm = baseTerm
		options.FirstSequence = record.FirstSequence
	}
	r.scan, err = wal.ScanReplicated(ctx, r.directory, names, options, func(view wal.RaftMutationView) error {
		index := view.Mutation.ReplacementIndex
		if index <= base || index-base > uint64(cap(r.terms)) || index-base-1 > uint64(len(r.terms)) {
			return wal.ErrInvalidJournalHistory
		}
		if err := visit(view); err != nil {
			return err
		}
		r.terms = append(r.terms[:int(index-base-1)], view.Mutation.EntryTerm)
		return nil
	})
	if err != nil {
		return err
	}
	term := baseTerm
	if len(r.terms) > 0 {
		term = r.terms[len(r.terms)-1]
	}
	if r.scan.LastLogIndex() != base+uint64(len(r.terms)) || r.scan.LastLogTerm() != term {
		return ErrStorageInvariant
	}
	if r.namespace.selected == nil {
		// With no published checkpoint the full legacy journal is authoritative.
		// A valid but unmatched snapshot can only be an unselected installation;
		// it is never promoted or used to discard the authoritative journal.
		for i, info := range r.snapshots {
			index := info.Header.LastIncludedIndex
			if index <= uint64(len(r.terms)) && r.terms[int(index)-1] == info.Header.LastIncludedTerm {
				copyInfo := r.snapshots[i]
				r.selected = &copyInfo
			}
		}
	}
	for i, file := range r.namespace.snapshots {
		if r.selected == nil || r.snapshots[i] != *r.selected {
			r.namespace.garbage = append(r.namespace.garbage, file)
		}
	}
	inventory := &replicatedInventory{segments: r.namespace.active, temporary: r.namespace.temporary}
	r.cleanup, err = classifyReplicatedJournalTemporary(ctx, r.directory, inventory, r.scan)
	if err != nil {
		return err
	}
	return r.revalidate(ctx)
}

func (r *checkpointRecovery) selectedSnapshot() (snapshot.FileInfo, bool, error) {
	if r.phase != replicatedRecoveryValidated {
		return snapshot.FileInfo{}, false, ErrInvalidRecoveryState
	}
	if r.selected == nil {
		return snapshot.FileInfo{}, false, nil
	}
	return *r.selected, true, nil
}

func (r *checkpointRecovery) readSnapshot(ctx context.Context, sink snapshot.BodySink) (info snapshot.FileInfo, err error) {
	if r.phase != replicatedRecoveryValidated || r.read || r.selected == nil {
		return info, ErrInvalidRecoveryState
	}
	if nilReplicatedSnapshotArgument(ctx) || nilReplicatedSnapshotArgument(sink) {
		return info, ErrInvalidOptions
	}
	if err = ctx.Err(); err != nil {
		return info, err
	}
	r.phase = replicatedRecoveryRestoringSnapshot
	defer func() {
		if err != nil {
			r.phase = replicatedRecoveryFailed
			r.release()
		} else {
			r.phase = replicatedRecoveryValidated
			r.read = true
		}
	}()
	if err = r.revalidate(ctx); err != nil {
		return info, err
	}
	for _, file := range r.namespace.snapshots {
		if file.info.Identity.Same(r.selected.Identity) {
			info, err = r.readFile(ctx, file, sink)
			break
		}
	}
	if err == nil && info != *r.selected {
		err = ErrRecoveryTargetChanged
	}
	return info, err
}

func (r *checkpointRecovery) revalidate(ctx context.Context) error {
	current, err := inspectCheckpointNamespace(ctx, r.directory, r.options)
	if err != nil {
		return err
	}
	if len(current.files) != len(r.namespace.files) {
		return ErrRecoveryTargetChanged
	}
	for i, file := range current.files {
		if !sameArtifact(file, r.namespace.files[i]) {
			return ErrRecoveryTargetChanged
		}
	}
	if len(current.checkpoints) != len(r.namespace.checkpoints) {
		return ErrRecoveryTargetChanged
	}
	for i, record := range current.checkpoints {
		if record.record != r.namespace.checkpoints[i].record {
			return ErrRecoveryTargetChanged
		}
	}
	return nil
}

func (r *checkpointRecovery) finish(ctx context.Context) (store *ReplicatedStorage, err error) {
	if r.phase != replicatedRecoveryValidated || (r.selected != nil && !r.read) {
		return nil, ErrInvalidRecoveryState
	}
	if ctx == nil {
		return nil, ErrInvalidOptions
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	preparation, err := wal.PrepareReplicatedWriter(r.options.Writer)
	if err != nil {
		return nil, err
	}
	defer preparation.Close()
	r.phase = replicatedRecoveryFinishing
	var hard *raftstate.Store
	var journal *wal.RaftLog
	defer func() {
		if err != nil {
			r.phase = replicatedRecoveryFailed
			r.release()
			err = errors.Join(err, journal.Close(), hard.Close())
			store = nil
		}
	}()
	if err = r.revalidate(ctx); err != nil {
		return nil, err
	}
	for i, file := range r.namespace.snapshots {
		info, e := r.readFile(ctx, file, replicatedSnapshotDiscardSink{})
		if e != nil {
			return nil, e
		}
		if info != r.snapshots[i] {
			return nil, ErrRecoveryTargetChanged
		}
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	ctx = context.WithoutCancel(ctx)
	hard, err = r.hardRecovery.Finish(ctx)
	if err != nil {
		return nil, err
	}
	// Make all selected data and selectors durable before any repair/removal.
	for _, file := range r.namespace.files {
		keep := false
		for _, segment := range r.namespace.active {
			if segment.file.name == file.name {
				keep = true
			}
		}
		for _, record := range r.namespace.checkpoints {
			if record.file.name == file.name {
				keep = true
			}
		}
		if r.selected != nil && file.info.Identity.Same(r.selected.Identity) {
			keep = true
		}
		if !keep {
			continue
		}
		f, e := r.directory.OpenRegular(file.name, filesystem.AccessReadWrite)
		if e != nil {
			return nil, e
		}
		opened, e := f.Info()
		if e == nil && (opened.Size != file.info.Size || !opened.Identity.Same(file.info.Identity)) {
			e = ErrRecoveryTargetChanged
		}
		if e == nil {
			e = f.Sync()
		}
		e = errors.Join(e, f.Close())
		if e != nil {
			return nil, e
		}
	}
	if err = r.directory.Sync(); err != nil {
		return nil, err
	}
	segments := make([]wal.RaftSegmentInfo, r.scan.SegmentCount())
	for i := range segments {
		segments[i], err = r.scan.Segment(i)
		if err != nil {
			return nil, err
		}
	}
	if tail, ok := r.scan.IncompleteTail(); ok {
		f, e := r.directory.OpenRegular(tail.Name, filesystem.AccessReadWrite)
		if e != nil {
			return nil, e
		}
		current, e := f.Info()
		if e == nil && (current.Size != tail.ObservedSize || !current.Identity.Same(tail.Identity)) {
			e = ErrRecoveryTargetChanged
		}
		if e == nil {
			e = f.Truncate(tail.TruncateOffset)
		}
		if e == nil {
			e = f.Sync()
		}
		e = errors.Join(e, f.Close())
		if e != nil {
			return nil, e
		}
		segments[len(segments)-1].ObservedSize = tail.TruncateOffset
	}
	if r.cleanup != nil {
		r.namespace.garbage = append(r.namespace.garbage, r.cleanup.file)
	}
	seen := make(map[string]bool, len(r.namespace.garbage))
	for _, file := range r.namespace.garbage {
		if seen[file.name] {
			continue
		}
		seen[file.name] = true
		current, e := r.directory.StatRegular(file.name)
		if e != nil {
			return nil, e
		}
		if !sameArtifact(file, artifactFile{name: file.name, info: current}) {
			return nil, ErrRecoveryTargetChanged
		}
		if err = r.directory.RemoveRegular(file.name, file.info.Identity); err != nil {
			return nil, err
		}
	}
	if err = r.directory.Sync(); err != nil {
		return nil, err
	}
	names, err := r.directory.ReadEntries(r.options.Writer.MaxDirectoryEntries)
	if err != nil {
		return nil, err
	}
	state := wal.RaftWriterState{DatabaseID: r.options.DatabaseID, NodeID: r.options.NodeID, HardStateTerm: r.hard.Term, Segments: segments, LastSequence: r.scan.LastSequence(), Terms: r.terms, DirectoryEntries: uint64(len(names))}
	if record := r.namespace.selected; record != nil {
		state.Generation = record.Generation
		state.BaseIndex = record.LastIncludedIndex
		state.BaseTerm = record.LastIncludedTerm
		state.FirstSequence = record.FirstSequence
	}
	journal, err = preparation.Open(r.directory, state)
	if err != nil {
		return nil, err
	}
	store = &ReplicatedStorage{directory: r.directory, hard: hard, journal: journal, options: copyReplicatedOptions(r.options), checkpointRecord: r.namespace.selected}
	if r.namespace.selected != nil {
		store.checkpointSnapshot = *r.selected
	}
	r.directory = nil
	r.phase = replicatedRecoveryTransferred
	r.release()
	return store, nil
}

func (r *checkpointRecovery) release() { r.terms = nil; r.lease.Release(); r.lease = nil }

func (r *checkpointRecovery) close() error {
	if r == nil || r.phase == replicatedRecoveryTransferred || r.phase == replicatedRecoveryClosed {
		return nil
	}
	if r.phase == replicatedRecoveryScanning || r.phase == replicatedRecoveryRestoringSnapshot || r.phase == replicatedRecoveryFinishing {
		return ErrInvalidRecoveryState
	}
	r.phase = replicatedRecoveryFailed
	r.release()
	err := r.hardRecovery.Close()
	if r.directory != nil {
		e := r.directory.Close()
		err = errors.Join(err, e)
		if errors.Is(e, filesystem.ErrOpenFiles) {
			return err
		}
		r.directory = nil
	}
	r.phase = replicatedRecoveryClosed
	return err
}

// RecoveredLogBoundary returns the checkpoint's compacted boundary before scan.
// A snapshot over a legacy full journal does not create a compacted boundary.
func (r *ReplicatedRecovery) RecoveredLogBoundary() (uint64, uint64, error) {
	if r == nil {
		return 0, 0, ErrInvalidRecoveryState
	}
	if c := r.checkpointRecovery; c != nil {
		if c.phase != replicatedRecoveryReady && c.phase != replicatedRecoveryValidated {
			return 0, 0, ErrInvalidRecoveryState
		}
		i, term := c.boundary()
		return i, term, nil
	}
	if r.phase != replicatedRecoveryReady && r.phase != replicatedRecoveryValidated {
		return 0, 0, ErrInvalidRecoveryState
	}
	return 0, 0, nil
}
