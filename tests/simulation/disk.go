package simulation

import (
	"bytes"
	"errors"
	"fmt"

	"go-kvdb/internal/raft"
	"go-kvdb/internal/storage/checkpoint"
	"go-kvdb/internal/storage/raftstate"
	"go-kvdb/internal/storage/wal"
)

var injectedDiskError = errors.New("simulation: injected disk failure")

type disk struct {
	corrupt         bool
	hard            []byte
	looseHard       []byte
	records         [][]byte
	looseRecord     []byte
	tail            []byte
	log             logView
	sequence        uint64
	selector        []byte
	image           []byte
	incoming        []byte
	incomingRequest raft.InstallSnapshot
}
type persistence struct {
	batch     raft.PersistenceBatch
	route     *message
	operation int
	phase     int
	hard      []byte
	record    []byte
	committed raft.LogIndex
}

func (c *Cluster) initializeDisk(i int) error {
	raw := make([]byte, raftstate.RecordSize)
	_, err := raftstate.EncodeRecord(raw, raftstate.Record{DatabaseID: [16]byte{1}, NodeID: uint64(i + 1), Generation: 1})
	c.nodes[i].disk.hard = raw
	return err
}

func hardState(raw []byte) (raft.HardState, error) {
	v, err := raftstate.DecodeRecord(raw)
	return raft.HardState{Term: raft.Term(v.Term), VotedFor: raft.NodeID(v.VotedFor)}, err
}

func (c *Cluster) beginPersistence(i int, batch raft.PersistenceBatch, route *message, operation int) error {
	n := &c.nodes[i]
	s, err := n.core.Inspect()
	if err != nil {
		return err
	}
	if s.PendingID != batch.ID || s.Lifecycle != raft.LifecyclePersistencePending {
		return fmt.Errorf("unassociated persistence batch")
	}
	old, err := raftstate.DecodeRecord(n.disk.hard)
	if err != nil {
		return err
	}
	if uint64(batch.State.Term) < old.Term || (uint64(batch.State.Term) == old.Term && old.VotedFor != 0 && uint64(batch.State.VotedFor) != old.VotedFor) {
		return c.violation("durable-vote", "illegal hard-state transition")
	}
	next := old
	if next.Term != uint64(batch.State.Term) || next.VotedFor != uint64(batch.State.VotedFor) {
		if next.Generation == ^uint64(0) {
			return ErrLimit
		}
		next.Generation++
		next.Term = uint64(batch.State.Term)
		next.VotedFor = uint64(batch.State.VotedFor)
	}
	p := &persistence{batch: batch, route: route, operation: operation, hard: make([]byte, raftstate.RecordSize), committed: s.CommitIndex}
	if _, err = raftstate.EncodeRecord(p.hard, next); err != nil {
		return err
	}
	if batch.Log != nil {
		if batch.Log.From > raft.LogIndex(c.config.MaxIndex) {
			return ErrLimit
		}
		m := &raft.LogMutation{From: batch.Log.From, Entries: make([]raft.Entry, len(batch.Log.Entries))}
		for j, e := range batch.Log.Entries {
			m.Entries[j] = cloneEntry(e)
		}
		p.batch.Log = m
		expected := cloneLog(n.view)
		if err = expected.replace(m, s.CommitIndex, c.config.MaxIndex); err != nil {
			return err
		}
		if n.disk.sequence == ^uint64(0) {
			return ErrLimit
		}
		e := m.Entries[0]
		prefix, ok := n.view.TermAt(e.Index - 1)
		if !ok {
			return fmt.Errorf("missing persistence prefix")
		}
		v := wal.RaftMutation{Kind: wal.RaftEntryKind(e.Kind), JournalSequence: n.disk.sequence + 1, ReplacementIndex: uint64(e.Index), RetainedPrefixTerm: uint64(prefix), EntryTerm: uint64(e.Term), Command: e.Command}
		size, err := wal.RaftMutationEncodedSize(v)
		if err != nil {
			return err
		}
		if c.diskBytes(i)+size > c.config.MaxDiskBytes {
			return ErrLimit
		}
		p.record = make([]byte, size)
		if _, err = wal.EncodeRaftMutation(p.record, v); err != nil {
			return err
		}
		if operation >= 0 {
			c.history[operation].Index = e.Index
		}
	}
	n.pending = p
	return nil
}

func (c *Cluster) diskBytes(i int) int {
	d := &c.nodes[i].disk
	n := len(d.hard) + len(d.selector) + len(d.image)
	for _, r := range d.records {
		n += len(r)
	}
	return n
}

// persist advances one independently schedulable boundary. The confirmed view
// is unchanged until phase 4 delivers the matching completion to the core.
func (c *Cluster) persist(i int, a Action, fail bool) (string, error) {
	n := &c.nodes[i]
	p := n.pending
	if n.core == nil || p == nil {
		return "no-persistence", nil
	}
	if fail && !a.DurableOnError {
		return c.failPersistence(i, p)
	}
	phase := p.phase
	switch phase {
	case 0:
		n.disk.looseHard = bytes.Clone(p.hard)
	case 1:
		n.disk.hard = bytes.Clone(p.hard)
		n.disk.looseHard = nil
	case 2:
		if a.Torn && len(p.record) != 0 {
			n.disk.tail = bytes.Clone(p.record[:len(p.record)/2])
			return c.failPersistence(i, p)
		}
		n.disk.looseRecord = bytes.Clone(p.record)
	case 3:
		if len(p.record) != 0 {
			if err := c.acceptRecord(i, p.record, p.committed); err != nil {
				return "log-sync", err
			}
		}
		n.disk.looseRecord = nil
	case 4:
		if fail {
			return c.failPersistence(i, p)
		}
		n.view = cloneLog(n.disk.log)
		n.pending = nil
		return "persistence-completed", c.step(i, raft.Event{Kind: raft.EventPersistenceSucceeded, PersistenceID: p.batch.ID}, p.route, p.operation)
	default:
		return "bad-persistence-phase", fmt.Errorf("invalid persistence phase")
	}
	p.phase++
	if fail {
		return c.failPersistence(i, p)
	}
	return fmt.Sprintf("persistence-phase-%d", phase), nil
}

func (c *Cluster) failPersistence(i int, p *persistence) (string, error) {
	n := &c.nodes[i]
	n.pending = nil
	effects, err := n.core.Step(raft.Event{Kind: raft.EventPersistenceFailed, PersistenceID: p.batch.ID, PersistenceError: injectedDiskError})
	s, _ := n.core.Inspect()
	if err == nil || s.Lifecycle != raft.LifecycleFailed || len(effects) != 0 {
		return "disk-failure", c.violation("persistence-barrier", "failure released dependent activity")
	}
	return "disk-failed-closed", nil
}

func (c *Cluster) acceptRecord(i int, raw []byte, committed raft.LogIndex) error {
	n := &c.nodes[i]
	v, err := wal.DecodeRaftMutationView(raw)
	if err != nil {
		return err
	}
	hard, err := hardState(n.disk.hard)
	if err != nil {
		return err
	}
	if v.JournalSequence != n.disk.sequence+1 || v.EntryTerm > uint64(hard.Term) {
		return fmt.Errorf("invalid durable journal history")
	}
	prefix, ok := n.disk.log.TermAt(raft.LogIndex(v.ReplacementIndex) - 1)
	if !ok || uint64(prefix) != v.RetainedPrefixTerm {
		return fmt.Errorf("durable prefix mismatch")
	}
	m := raft.LogMutation{From: raft.LogIndex(v.ReplacementIndex), Entries: []raft.Entry{{Index: raft.LogIndex(v.ReplacementIndex), Term: raft.Term(v.EntryTerm), Kind: raft.EntryKind(v.Kind), Command: v.Command}}}
	if err = n.disk.log.replace(&m, committed, c.config.MaxIndex); err != nil {
		return err
	}
	n.disk.records = append(n.disk.records, bytes.Clone(raw))
	n.disk.sequence = v.JournalSequence
	return nil
}

func (c *Cluster) crash(i int, a Action) (string, error) {
	n := &c.nodes[i]
	if n.core == nil {
		return "already-offline", nil
	}
	if a.KeepHard && len(n.disk.looseHard) != 0 {
		n.disk.hard = bytes.Clone(n.disk.looseHard)
	}
	if a.KeepLog && len(n.disk.looseRecord) != 0 {
		if err := c.acceptRecord(i, n.disk.looseRecord, n.disk.log.base.LastIndex); err != nil {
			return "crash-survival", err
		}
	}
	n.disk.looseHard = nil
	n.disk.looseRecord = nil
	n.disk.incoming = nil
	n.disk.incomingRequest = raft.InstallSnapshot{}
	if n.stage != nil && n.stage.restored != nil {
		n.stage.restored.Close()
	}
	if n.state != nil {
		n.state.Close()
		n.state = nil
	}
	n.core = nil
	n.pending = nil
	n.stage = nil
	n.view = logView{}
	n.previous = raft.Snapshot{}
	for j := range c.nodes {
		c.transfers[i][j] = nil
	}
	c.crashes++
	// Already-enqueued network messages intentionally survive process failure.
	return "crashed", nil
}

func (c *Cluster) recoverDisk(i int) (logView, raft.HardState, []byte, error) {
	d := &c.nodes[i].disk
	h, err := raftstate.DecodeRecord(d.hard)
	if err != nil {
		return logView{}, raft.HardState{}, nil, err
	}
	if h.DatabaseID != ([16]byte{1}) || h.NodeID != uint64(i+1) {
		return logView{}, raft.HardState{}, nil, fmt.Errorf("hard-state identity mismatch")
	}
	hard := raft.HardState{Term: raft.Term(h.Term), VotedFor: raft.NodeID(h.VotedFor)}
	view := logView{}
	first := uint64(1)
	if len(d.selector) != 0 {
		r, err := checkpoint.DecodeRecord(d.selector)
		if err != nil {
			return view, hard, nil, err
		}
		if r.DatabaseID != h.DatabaseID || r.NodeID != h.NodeID || r.Members != ([3]uint64{1, 2, 3}) || r.ProfileID != 1 || r.LastIncludedTerm > h.Term || r.SnapshotSize != uint64(len(d.image)) {
			return view, hard, nil, fmt.Errorf("checkpoint identity or term mismatch")
		}
		header, err := imageHeader(d.image)
		if err != nil {
			return view, hard, nil, err
		}
		if header.LastIncludedIndex != r.LastIncludedIndex || header.LastIncludedTerm != r.LastIncludedTerm || header.BodyChecksum != r.SnapshotChecksum {
			return view, hard, nil, fmt.Errorf("checkpoint image mismatch")
		}
		view.base = raft.LogMetadata{LastIndex: raft.LogIndex(r.LastIncludedIndex), LastTerm: raft.Term(r.LastIncludedTerm)}
		first = r.FirstSequence
	}
	sequence := first - 1
	for _, raw := range d.records {
		v, err := wal.DecodeRaftMutationView(raw)
		if err != nil {
			return view, hard, nil, err
		}
		if sequence == ^uint64(0) || v.JournalSequence != sequence+1 || v.EntryTerm > h.Term {
			return view, hard, nil, fmt.Errorf("recovery history invalid")
		}
		prefix, ok := view.TermAt(raft.LogIndex(v.ReplacementIndex) - 1)
		if !ok || uint64(prefix) != v.RetainedPrefixTerm {
			return view, hard, nil, fmt.Errorf("recovery prefix invalid")
		}
		m := raft.LogMutation{From: raft.LogIndex(v.ReplacementIndex), Entries: []raft.Entry{{Index: raft.LogIndex(v.ReplacementIndex), Term: raft.Term(v.EntryTerm), Kind: raft.EntryKind(v.Kind), Command: v.Command}}}
		if err = view.replace(&m, view.base.LastIndex, c.config.MaxIndex); err != nil {
			return view, hard, nil, err
		}
		sequence = v.JournalSequence
	}
	// Only the explicitly modeled incomplete final record is discardable.
	// Complete corrupt records above are never silently truncated.
	d.tail = nil
	d.sequence = sequence
	d.log = cloneLog(view)
	return view, hard, bytes.Clone(d.image), nil
}
