package simulation

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/protocol"
	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/checkpoint"
	"go-kvdb/internal/storage/snapshot"
	"go-kvdb/internal/storage/wal"
)

type snapshotSource struct{ view *kv.Snapshot }

func (s snapshotSource) Metadata() (snapshot.StateMetadata, error) {
	v, e := s.view.Metadata()
	return snapshot.StateMetadata{Revision: v.Revision, EntryCount: v.EntryCount, SessionCount: v.SessionCount, KVBytes: v.KVBytes}, e
}
func (s snapshotSource) Entry(i int) (snapshot.SourceEntry, error) {
	v, e := s.view.Entry(i)
	return snapshot.SourceEntry{Key: v.Key, Value: v.Value}, e
}
func (s snapshotSource) Session(i int) (snapshot.SessionRecord, error) {
	v, e := s.view.Session(i)
	return snapshot.SessionRecord{SessionID: [16]byte(v.SessionID), RequestNumber: v.RequestNumber, Command: v.Command, Result: v.Result}, e
}

type boundedBuffer struct {
	raw   []byte
	limit int
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if len(p) > b.limit-len(b.raw) {
		return 0, ErrLimit
	}
	b.raw = append(b.raw, p...)
	return len(p), nil
}

type restoreSink struct {
	budget  *resource.Budget
	restore *kv.SnapshotRestore
}

func (s *restoreSink) Begin(v snapshot.StateMetadata) error {
	var err error
	s.restore, err = kv.BeginSnapshotRestore(kv.SnapshotMetadata{Revision: v.Revision, EntryCount: v.EntryCount, SessionCount: v.SessionCount, KVBytes: v.KVBytes}, s.budget)
	return err
}
func (s *restoreSink) AddEntry(v snapshot.KVRecord) error { return s.restore.AddEntry(v.Key, v.Value) }
func (s *restoreSink) AddSession(v snapshot.SessionRecord) error {
	return s.restore.AddSession(kv.SnapshotSession{SessionID: kv.SessionID(v.SessionID), RequestNumber: v.RequestNumber, Command: v.Command, Result: v.Result})
}

func captureImage(state *kv.State, budget *resource.Budget, cut raft.LogMetadata, limit int) ([]byte, error) {
	view, err := state.BeginSnapshot()
	if err != nil {
		return nil, err
	}
	defer view.Close()
	body := boundedBuffer{limit: limit - snapshot.HeaderSize}
	info, err := snapshot.WriteBody(context.Background(), &body, budget, snapshotSource{view})
	if err != nil {
		return nil, err
	}
	header := snapshot.Header{DatabaseID: [16]byte{1}, ProfileID: 1, Members: [3]uint64{1, 2, 3}, LastIncludedIndex: uint64(cut.LastIndex), LastIncludedTerm: uint64(cut.LastTerm), BodyLength: info.Length, BodyChecksum: info.Checksum}
	raw := make([]byte, snapshot.HeaderSize+len(body.raw))
	if _, err = snapshot.EncodeHeader(raw, header); err != nil {
		return nil, err
	}
	copy(raw[snapshot.HeaderSize:], body.raw)
	return raw, nil
}
func imageHeader(raw []byte) (snapshot.Header, error) {
	if len(raw) < snapshot.HeaderSize {
		return snapshot.Header{}, snapshot.ErrInvalidEncoding
	}
	h, err := snapshot.DecodeHeader(raw[:snapshot.HeaderSize])
	if err != nil {
		return h, err
	}
	if h.DatabaseID != ([16]byte{1}) || h.ProfileID != 1 || h.Members != ([3]uint64{1, 2, 3}) || h.BodyLength != uint64(len(raw)-snapshot.HeaderSize) || crc32.Checksum(raw[snapshot.HeaderSize:], crc32.MakeTable(crc32.Castagnoli)) != h.BodyChecksum {
		return snapshot.Header{}, snapshot.ErrInvalidEncoding
	}
	return h, nil
}
func restoreImage(raw []byte, budget *resource.Budget) (*kv.State, error) {
	header, err := imageHeader(raw)
	if err != nil {
		return nil, err
	}
	sink := restoreSink{budget: budget}
	defer func() {
		if sink.restore != nil {
			sink.restore.Close()
		}
	}()
	if _, err = snapshot.ReadBody(context.Background(), bytes.NewReader(raw[snapshot.HeaderSize:]), budget, header, &sink); err != nil {
		return nil, err
	}
	return sink.restore.Finish()
}

type snapshotStage struct {
	value    raft.SnapshotStage
	route    *message
	phase    int
	image    []byte
	view     logView
	records  [][]byte
	sequence uint64
	selector []byte
	restored *kv.State
}
type transfer struct {
	id       uint64
	term     raft.Term
	boundary raft.LogMetadata
	image    []byte
	offset   uint64
	waiting  bool
}

func (c *Cluster) beginTransfer(i int, requirement raft.SnapshotRequirement) error {
	j, err := index(requirement.To)
	if err != nil {
		return err
	}
	n := &c.nodes[i]
	s, _ := n.core.Inspect()
	if s.Role != raft.RoleLeader || s.DurableHardState.Term != requirement.Term {
		return nil
	}
	t := c.transfers[i][j]
	if t == nil || t.term != requirement.Term || t.boundary != requirement.Boundary {
		if len(n.disk.image) == 0 {
			return fmt.Errorf("snapshot required without selected image")
		}
		if c.nextTransfer == ^uint64(0) {
			return ErrLimit
		}
		c.nextTransfer++
		t = &transfer{id: c.nextTransfer, term: requirement.Term, boundary: requirement.Boundary, image: bytes.Clone(n.disk.image)}
		c.transfers[i][j] = t
	}
	if t.waiting {
		return nil
	}
	if t.offset >= uint64(len(t.image)) {
		return fmt.Errorf("transfer offset beyond image")
	}
	size := min(c.config.ChunkBytes, len(t.image)-int(t.offset))
	data := t.image[int(t.offset) : int(t.offset)+size]
	request := raft.InstallSnapshot{From: raft.NodeID(i + 1), To: raft.NodeID(j + 1), Term: t.term, TransferID: t.id, Boundary: t.boundary, TotalSize: uint64(len(t.image)), Offset: t.offset, Length: uint32(size), Final: int(t.offset)+size == len(t.image)}
	// Exercise the real bounded chunk codec at the simulated network boundary.
	v := protocol.InstallSnapshotRequestPayload{Term: uint64(request.Term), TransferID: request.TransferID, LastIncludedIndex: uint64(request.Boundary.LastIndex), LastIncludedTerm: uint64(request.Boundary.LastTerm), TotalSize: request.TotalSize, Offset: request.Offset, Done: request.Final, Data: data}
	raw := make([]byte, protocol.InstallSnapshotRequestPrefixSize+size)
	if _, err = protocol.EncodeInstallSnapshotRequestPayload(raw, v); err != nil {
		return err
	}
	decoded, err := protocol.DecodeInstallSnapshotRequestPayloadView(raw)
	if err != nil {
		return err
	}
	t.waiting = true
	c.enqueue(message{from: request.From, to: request.To, event: raft.Event{Kind: raft.EventInstallSnapshot, InstallSnapshot: request}, data: decoded.Data})
	return nil
}

func (c *Cluster) transferReply(m message) error {
	r := m.event.SnapshotResponse
	request := m.request
	i, e1 := index(request.From)
	j, e2 := index(request.To)
	if e1 != nil || e2 != nil {
		return ErrInvalidAction
	}
	t := c.transfers[i][j]
	if t == nil || t.id != request.TransferID || t.term != request.Term || t.offset != request.Offset {
		return nil
	}
	s, _ := c.nodes[i].core.Inspect()
	if s.Role != raft.RoleLeader || s.WorkingHardState.Term != t.term || r.Term != t.term {
		c.transfers[i][j] = nil
		return nil
	}
	t.waiting = false
	switch r.Status {
	case 0:
		c.transfers[i][j] = nil
	case 1:
		if request.Final || r.NextOffset != request.Offset+uint64(request.Length) {
			return fmt.Errorf("invalid chunk acknowledgement")
		}
		t.offset = r.NextOffset
	case 2, 3:
		if r.NextOffset != uint64(len(t.image)) {
			return fmt.Errorf("invalid completed transfer offset")
		}
		c.transfers[i][j] = nil
	default:
		return fmt.Errorf("invalid snapshot response status")
	}
	return nil
}

func (c *Cluster) stageCompletion(i int, s *snapshotStage, result raft.SnapshotCompletion, failed error) error {
	n := &c.nodes[i]
	n.stage = nil
	event := raft.Event{Kind: raft.EventSnapshotStageSucceeded, SnapshotCompletion: result}
	if failed != nil {
		event.Kind = raft.EventSnapshotStageFailed
		event.SnapshotError = failed
		effects, err := n.core.Step(event)
		state, _ := n.core.Inspect()
		if err == nil || state.Lifecycle != raft.LifecycleFailed || len(effects) != 0 {
			return c.violation("snapshot-barrier", "failed snapshot released activity")
		}
		return nil
	}
	return c.step(i, event, s.route, -1)
}

func (c *Cluster) prepareStage(i int, s *snapshotStage) (bool, error) {
	n := &c.nodes[i]
	v := s.value
	if v.Compact {
		image, err := captureImage(n.state, n.budget, v.Boundary, c.config.MaxSnapshotBytes)
		if err != nil {
			return false, err
		}
		s.image = image
	} else {
		if s.route == nil || len(s.route.data) != int(v.Request.Length) {
			return false, fmt.Errorf("missing snapshot data route")
		}
		r := v.Request
		d := &n.disk
		if d.incomingRequest.TransferID != r.TransferID || d.incomingRequest.From != r.From || d.incomingRequest.Term != r.Term {
			if r.Offset != 0 {
				return true, nil
			}
			d.incoming = nil
			d.incomingRequest = r
		}
		prior := d.incomingRequest
		if prior.Boundary != r.Boundary || prior.TotalSize != r.TotalSize || r.Offset != uint64(len(d.incoming)) {
			return true, nil
		}
		if r.TotalSize > uint64(c.config.MaxSnapshotBytes) {
			return false, ErrLimit
		}
		d.incoming = append(d.incoming, s.route.data...)
		if !r.Final {
			return false, nil
		}
		s.image = bytes.Clone(d.incoming)
		header, err := imageHeader(s.image)
		if err != nil {
			return false, err
		}
		if header.LastIncludedIndex != uint64(v.Boundary.LastIndex) || header.LastIncludedTerm != uint64(v.Boundary.LastTerm) {
			return false, fmt.Errorf("installed image boundary mismatch")
		}
		s.restored, err = restoreImage(s.image, n.budget)
		if err != nil {
			return false, err
		}
	}
	if !v.Compact && !v.Request.Final {
		return false, nil
	}
	s.view = cloneLog(n.view)
	if err := s.view.compact(v.Boundary, v.RetainSuffix); err != nil {
		return false, err
	}
	if s.view.Metadata() != v.ExpectedLog {
		return false, fmt.Errorf("unexpected snapshot suffix")
	}
	d := &n.disk
	if d.sequence == ^uint64(0) {
		return false, ErrLimit
	}
	first := d.sequence + 1
	s.sequence = d.sequence
	used := len(s.image) + checkpoint.RecordSize
	for _, e := range s.view.entries {
		if s.sequence == ^uint64(0) {
			return false, ErrLimit
		}
		s.sequence++
		prefix, _ := s.view.TermAt(e.Index - 1)
		v := wal.RaftMutation{Kind: wal.RaftEntryKind(e.Kind), JournalSequence: s.sequence, ReplacementIndex: uint64(e.Index), RetainedPrefixTerm: uint64(prefix), EntryTerm: uint64(e.Term), Command: e.Command}
		size, err := wal.RaftMutationEncodedSize(v)
		if err != nil {
			return false, err
		}
		used += size
		if used > c.config.MaxDiskBytes {
			return false, ErrLimit
		}
		raw := make([]byte, size)
		if _, err = wal.EncodeRaftMutation(raw, v); err != nil {
			return false, err
		}
		s.records = append(s.records, raw)
	}
	if used > c.config.MaxDiskBytes {
		return false, ErrLimit
	}
	generation := uint64(1)
	if len(d.selector) != 0 {
		old, err := checkpoint.DecodeRecord(d.selector)
		if err != nil {
			return false, err
		}
		if old.Generation == ^uint64(0) {
			return false, ErrLimit
		}
		generation = old.Generation + 1
	}
	header, err := imageHeader(s.image)
	if err != nil {
		return false, err
	}
	s.selector = make([]byte, checkpoint.RecordSize)
	_, err = checkpoint.EncodeRecord(s.selector, checkpoint.Record{DatabaseID: [16]byte{1}, NodeID: uint64(i + 1), Generation: generation, LastIncludedIndex: header.LastIncludedIndex, LastIncludedTerm: header.LastIncludedTerm, FirstSequence: first, SnapshotSize: uint64(len(s.image)), SnapshotChecksum: header.BodyChecksum, ProfileID: 1, Members: [3]uint64{1, 2, 3}})
	return false, err
}

// Snapshot stages separate preparation, data synchronization, durable selector
// publication, cleanup and core completion. This models legal crash outcomes;
// it does not simulate Linux directory entries or replace filesystem tests.
func (c *Cluster) advanceStage(i int, a Action) (string, error) {
	n := &c.nodes[i]
	s := n.stage
	if n.core == nil || s == nil {
		return "no-snapshot-stage", nil
	}
	result := raft.SnapshotCompletion{TransferID: s.value.Request.TransferID, Boundary: s.value.Boundary}
	if s.phase == 0 {
		rejected, err := c.prepareStage(i, s)
		if errors.Is(err, ErrLimit) || errors.Is(err, resource.ErrExhausted) {
			return "snapshot-capacity", errors.Join(ErrLimit, err)
		}
		if err != nil {
			return "snapshot-stage-failed", c.finishFailedStage(i, s, err)
		}
		if rejected {
			result.Rejected = true
			return "snapshot-offset-rejected", c.stageCompletion(i, s, result, nil)
		}
		if !s.value.Compact && !s.value.Request.Final {
			result.NextOffset = s.value.Request.Offset + uint64(s.value.Request.Length)
			return "snapshot-chunk-staged", c.stageCompletion(i, s, result, nil)
		}
	}
	if s.phase == 2 {
		// The selector is the only publication authority. Before this assignment
		// recovery uses the old image/journal; afterwards it uses this pair.
		n.disk.selector = bytes.Clone(s.selector)
		n.disk.image = bytes.Clone(s.image)
		n.disk.log = cloneLog(s.view)
		n.disk.records = s.records
		n.disk.sequence = s.sequence
	}
	if s.phase == 4 {
		n.view = cloneLog(s.view)
		if s.restored != nil {
			n.state.Close()
			n.state = s.restored
			s.restored = nil
		}
		n.model = c.referenceAt(s.value.Boundary.LastIndex)
		n.disk.incoming = nil
		n.disk.incomingRequest = raft.InstallSnapshot{}
		result.Installed = true
		if !s.value.Compact {
			result.NextOffset = s.value.Request.TotalSize
		}
		c.snapshots++
		if err := c.verifyMachine(i); err != nil {
			return "snapshot-machine-check", err
		}
		return "snapshot-completed", c.stageCompletion(i, s, result, nil)
	}
	s.phase++
	return fmt.Sprintf("snapshot-phase-%d", s.phase-1), nil
}
func (c *Cluster) finishFailedStage(i int, s *snapshotStage, cause error) error {
	if s.restored != nil {
		s.restored.Close()
		s.restored = nil
	}
	return c.stageCompletion(i, s, raft.SnapshotCompletion{TransferID: s.value.Request.TransferID, Boundary: s.value.Boundary}, cause)
}
func (c *Cluster) failStage(i int, a Action) (string, error) {
	s := c.nodes[i].stage
	if a.DurableOnError && s.phase == 2 {
		if _, err := c.advanceStage(i, a); err != nil {
			return "snapshot-sync-error", err
		}
	}
	return "snapshot-failed-closed", c.finishFailedStage(i, s, injectedDiskError)
}

func (c *Cluster) verifyMachine(i int) error {
	n := &c.nodes[i]
	if n.state == nil {
		return nil
	}
	view, err := n.state.BeginSnapshot()
	if err != nil {
		return err
	}
	defer view.Close()
	meta, err := view.Metadata()
	if err != nil {
		return err
	}
	if meta.Revision != n.model.revision || meta.EntryCount != uint64(len(n.model.values)) || meta.SessionCount != uint64(len(n.model.sessions)) {
		return c.violation("snapshot-state", "restored counters differ from independent oracle")
	}
	for j := 0; j < int(meta.EntryCount); j++ {
		e, err := view.Entry(j)
		if err != nil {
			return err
		}
		v, ok := n.model.values[e.Key]
		if !ok || v != string(e.Value) {
			return c.violation("snapshot-state", "restored KV differs from independent oracle")
		}
	}
	for j := 0; j < int(meta.SessionCount); j++ {
		s, err := view.Session(j)
		if err != nil {
			return err
		}
		expected, ok := n.model.sessions[s.SessionID]
		if !ok || s.RequestNumber != expected.number || string(s.Command) != expected.command || string(s.Result) != expected.result {
			return c.violation("snapshot-sessions", "restored session/result differs from oracle")
		}
	}
	return nil
}
