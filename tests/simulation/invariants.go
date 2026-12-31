package simulation

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"go-kvdb/internal/raft"
	"go-kvdb/internal/storage/raftstate"
)

func (c *Cluster) violation(name, detail string) error {
	return &Failure{Invariant: name, Step: len(c.records), Detail: detail}
}

func (c *Cluster) knownEntry(view *logView, index raft.LogIndex) (raft.Entry, bool) {
	if index <= view.base.LastIndex {
		if index > 0 && int(index) < len(c.certified) {
			return c.certified[int(index)], true
		}
		return raft.Entry{}, false
	}
	return view.EntryAt(index)
}

func (c *Cluster) check() error {
	var states [3]raft.Snapshot
	for i := range c.nodes {
		n := &c.nodes[i]
		if !n.disk.corrupt {
			h, err := raftstate.DecodeRecord(n.disk.hard)
			if err != nil {
				return c.violation("disk-encoding", err.Error())
			}
			if h.Term < n.highestTerm {
				return c.violation("term-regression", fmt.Sprintf("node %d", i+1))
			}
			n.highestTerm = h.Term
			if h.VotedFor != 0 {
				term := raft.Term(h.Term)
				vote := raft.NodeID(h.VotedFor)
				if old, ok := c.votes[i][term]; ok && old != vote {
					return c.violation("durable-vote", fmt.Sprintf("node %d term %d", i+1, term))
				}
				c.votes[i][term] = vote
			}
		}
		if n.core == nil {
			continue
		}
		s, err := n.core.Inspect()
		if err != nil {
			return c.violation("inspection", err.Error())
		}
		states[i] = s
		if s.LastApplied < s.LogBoundary.LastIndex || s.LastApplied > s.CommitIndex || s.CommitIndex > s.Log.LastIndex {
			return c.violation("index-order", fmt.Sprintf("node %d", i+1))
		}
		if s.Log.LastIndex > raft.LogIndex(c.config.MaxIndex) {
			return ErrLimit
		}
		if n.previous.LocalID != 0 && (s.CommitIndex < n.previous.CommitIndex || s.LastApplied < n.previous.LastApplied || s.DurableHardState.Term < n.previous.DurableHardState.Term) {
			return c.violation("volatile-regression", fmt.Sprintf("node %d incarnation %d", i+1, n.incarnation))
		}
		if s.Role == raft.RoleLeader {
			term := s.DurableHardState.Term
			if leader, ok := c.leaders[term]; ok && leader != s.LocalID {
				return c.violation("election-safety", fmt.Sprintf("term %d leaders %d and %d", term, leader, s.LocalID))
			}
			c.leaders[term] = s.LocalID
		}
	}
	// Observe commitments before checking cross-node completeness. Certification
	// retains immutable full history even after all physical prefixes compact.
	for i, s := range states {
		if s.LocalID == 0 {
			continue
		}
		n := &c.nodes[i]
		if s.CommitIndex > n.previous.CommitIndex && s.Role == raft.RoleLeader {
			term, ok := n.view.TermAt(s.CommitIndex)
			if !ok || term != s.DurableHardState.Term {
				return c.violation("prior-term-commit", fmt.Sprintf("node %d index %d", i+1, s.CommitIndex))
			}
			entry, ok := n.view.EntryAt(s.CommitIndex)
			if !ok {
				return c.violation("commit-entry", "leader commit missing")
			}
			quorum := 0
			for j := range c.nodes {
				if e, ok := c.knownEntry(&c.nodes[j].disk.log, s.CommitIndex); ok && sameEntry(e, entry) {
					quorum++
				}
			}
			if quorum < 2 {
				return c.violation("commit-quorum", fmt.Sprintf("node %d index %d durable copies %d", i+1, s.CommitIndex, quorum))
			}
		}
		for index := raft.LogIndex(len(c.certified)); index <= s.CommitIndex; index++ {
			e, ok := c.knownEntry(&n.view, index)
			if !ok {
				return c.violation("commit-entry", fmt.Sprintf("node %d index %d", i+1, index))
			}
			if s.Role != raft.RoleLeader {
				return c.violation("follower-commit-authority", "follower established previously unobserved commitment")
			}
			c.certified = append(c.certified, cloneEntry(e))
		}
	}
	var hashes [3][][32]byte
	for i, s := range states {
		if s.LocalID == 0 {
			continue
		}
		n := &c.nodes[i]
		for index := raft.LogIndex(1); index <= s.CommitIndex; index++ {
			e, ok := c.knownEntry(&n.view, index)
			if !ok || !sameEntry(e, c.certified[int(index)]) {
				return c.violation("committed-prefix", fmt.Sprintf("node %d index %d", i+1, index))
			}
		}
		if s.Role == raft.RoleLeader {
			// Old-term leadership can appear late when votes are delayed. Require
			// all certified entries from this or earlier terms, not entries from
			// higher-term successors. Late commitment in an older term remains
			// covered even if it was observed after this leader's acquisition.
			for index := raft.LogIndex(1); int(index) < len(c.certified); index++ {
				committed := c.certified[int(index)]
				if committed.Term > s.DurableHardState.Term {
					break
				}
				e, ok := c.knownEntry(&n.view, index)
				if !ok || !sameEntry(e, committed) {
					return c.violation("leader-completeness", fmt.Sprintf("node %d index %d", i+1, index))
				}
			}
			if n.previous.Role == raft.RoleLeader && n.previous.DurableHardState.Term == s.DurableHardState.Term {
				if s.Log.LastIndex < n.leaderLog.Metadata().LastIndex {
					return c.violation("leader-append-only", "leader shortened its log")
				}
				for _, old := range n.leaderLog.entries {
					e, ok := c.knownEntry(&n.view, old.Index)
					if !ok || !sameEntry(old, e) {
						return c.violation("leader-append-only", fmt.Sprintf("node %d index %d", i+1, old.Index))
					}
				}
			}
			n.leaderLog = cloneLog(n.view)
		}
		hashes[i] = make([][32]byte, int(s.Log.LastIndex)+1)
		for index := raft.LogIndex(1); index <= s.Log.LastIndex; index++ {
			e, ok := c.knownEntry(&n.view, index)
			if !ok {
				return c.violation("log-hole", fmt.Sprintf("node %d index %d", i+1, index))
			}
			var meta [17]byte
			binary.LittleEndian.PutUint64(meta[:8], uint64(e.Index))
			binary.LittleEndian.PutUint64(meta[8:16], uint64(e.Term))
			meta[16] = byte(e.Kind)
			h := sha256.New()
			h.Write(hashes[i][int(index)-1][:])
			h.Write(meta[:])
			h.Write(e.Command)
			copy(hashes[i][int(index)][:], h.Sum(nil))
		}
		n.previous = s
	}
	for i := 0; i < 3; i++ {
		for j := i + 1; j < 3; j++ {
			if states[i].LocalID == 0 || states[j].LocalID == 0 {
				continue
			}
			last := min(states[i].Log.LastIndex, states[j].Log.LastIndex)
			for index := raft.LogIndex(1); index <= last; index++ {
				a, _ := c.knownEntry(&c.nodes[i].view, index)
				b, _ := c.knownEntry(&c.nodes[j].view, index)
				if a.Term == b.Term && hashes[i][int(index)] != hashes[j][int(index)] {
					return c.violation("log-matching", fmt.Sprintf("nodes %d,%d index %d term %d", i+1, j+1, index, a.Term))
				}
			}
		}
	}
	for _, op := range c.history {
		if op.Return == 0 {
			continue
		}
		if op.Index == 0 || int(op.Index) >= len(c.certified) || string(c.certified[int(op.Index)].Command) != string(op.Command) {
			return c.violation("acknowledged-write-loss", "completed operation absent from certified history")
		}
	}
	return nil
}
