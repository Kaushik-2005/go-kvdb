package simulation

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go-kvdb/internal/kv"
	"go-kvdb/internal/raft"
)

func (c *Cluster) leader() int {
	best := -1
	var term raft.Term
	for i, n := range c.nodes {
		if n.core == nil {
			continue
		}
		s, _ := n.core.Inspect()
		if s.Role == raft.RoleLeader && s.Lifecycle == raft.LifecycleReady && !s.SnapshotPending && (best < 0 || s.DurableHardState.Term > term) {
			best = i
			term = s.DurableHardState.Term
		}
	}
	return best
}

func (c *Cluster) assertProgress(probe int) error {
	if probe < -1 || probe >= len(c.history) {
		return ErrInvalidAction
	}
	healthy := 0
	for i, n := range c.nodes {
		for j := range c.nodes {
			if i != j && c.links[i][j] {
				return ErrNoProgress
			}
		}
		if !n.disk.corrupt && !n.blocked {
			healthy++
		}
	}
	if healthy < 2 {
		return ErrNoProgress
	}
	leader := c.leader()
	if leader < 0 {
		return c.violation("healed-progress", "no ready leader within the fair scheduling bound")
	}
	s, _ := c.nodes[leader].core.Inspect()
	term, ok := c.nodes[leader].view.TermAt(s.CommitIndex)
	if s.CommitIndex == 0 || !ok || term != s.DurableHardState.Term {
		return c.violation("healed-progress", "no current-term commit within the scheduling bound")
	}
	target := s.CommitIndex
	if probe >= 0 {
		if c.history[probe].Return == 0 {
			return c.violation("healed-progress", "logged read probe did not return")
		}
		target = c.history[probe].Index
	}
	for _, n := range c.nodes {
		if n.disk.corrupt || n.blocked {
			continue
		}
		if n.core == nil {
			return c.violation("healed-progress", "recoverable member remained offline")
		}
		state, _ := n.core.Inspect()
		if state.LastApplied < target || state.Lifecycle != raft.LifecycleReady || state.SnapshotPending {
			return c.violation("healed-progress", "healthy member did not catch up")
		}
	}
	return nil
}

// Random executes bounded seeded fault choices, periodically healing to exercise
// client/application paths as well as failure. It records every resolved action.
func (c *Cluster) Random(ctx context.Context, steps int) error {
	if c == nil || c.closed {
		return ErrClosed
	}
	if ctx == nil || steps < 0 || steps > c.config.MaxActions {
		return ErrInvalidConfig
	}
	for step := 0; step < steps; step++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if step != 0 && step%64 == 0 {
			if err := c.Stabilize(ctx, 128); err != nil {
				return err
			}
		}
		a := Action{Node: raft.NodeID(c.rng.IntN(3) + 1)}
		switch roll := c.rng.IntN(100); {
		case roll < 20:
			a.Kind = Tick
		case roll < 44:
			if len(c.messages) == 0 {
				a.Kind = Tick
				break
			}
			a.Message = c.messages[c.rng.IntN(len(c.messages))].id
			switch c.rng.IntN(10) {
			case 0:
				a.Kind = Drop
			case 1:
				a.Kind = Duplicate
			case 2:
				a.Kind = Delay
				a.Ticks = uint64(c.rng.IntN(8))
			default:
				a.Kind = Deliver
			}
		case roll < 56:
			a.Kind = Persist
		case roll < 64:
			a.Kind = Apply
		case roll < 73:
			a.Kind = Propose
			a.Client = c.rng.IntN(len(c.clients) - 1)
			if leader := c.leader(); leader >= 0 {
				a.Node = raft.NodeID(leader + 1)
			}
			cl := c.clients[a.Client]
			if len(cl.command) != 0 {
				a.Command = bytes.Clone(cl.command)
			} else {
				operation := []kv.Operation{kv.OpPut, kv.OpGet, kv.OpDelete, kv.OpCAS}[c.rng.IntN(4)]
				key := []byte(fmt.Sprintf("k%d", c.rng.IntN(4)))
				var value, expected []byte
				if operation == kv.OpPut || operation == kv.OpCAS {
					value = []byte(fmt.Sprintf("v%d", c.rng.IntN(8)))
				}
				if operation == kv.OpCAS {
					expected = []byte(fmt.Sprintf("v%d", c.rng.IntN(8)))
				}
				var err error
				a.Command, err = Command(a.Client, cl.number, operation, key, expected, value)
				if err != nil {
					return err
				}
			}
		case roll < 77:
			a.Kind = Crash
			a.KeepHard = c.rng.IntN(2) == 0
			a.KeepLog = c.rng.IntN(2) == 0
		case roll < 81:
			a.Kind = Restart
		case roll < 83:
			a.Kind = FailDisk
			a.DurableOnError = c.rng.IntN(2) == 0
		case roll < 87:
			a.Kind = Link
			a.Peer = raft.NodeID(int(a.Node)%3 + 1)
			a.Blocked = c.rng.IntN(2) == 0
		case roll < 90:
			a.Kind = Compact
		case roll < 94:
			a.Kind = Stage
		case roll < 97:
			if len(c.history) == 0 {
				a.Kind = Tick
				break
			}
			a.Kind = Timeout
			a.Operation = c.rng.IntN(len(c.history))
		default:
			if len(c.history) == 0 {
				a.Kind = Heal
				break
			}
			a.Kind = Return
			a.Operation = c.rng.IntN(len(c.history))
		}
		if a.Kind == Persist {
			a.Torn = c.rng.IntN(20) == 0
		}
		if err := c.Apply(a); err != nil {
			return err
		}
	}
	return nil
}

// drain services dependencies without advancing logical clocks. Persistence
// completions cannot compete with droppable network messages for admission.
func (c *Cluster) drain(ctx context.Context) error {
	for pass := 0; pass < 1024; pass++ {
		worked := false
		for i := range c.nodes {
			for count := 0; count < 16; count++ {
				if err := ctx.Err(); err != nil {
					return err
				}
				n := &c.nodes[i]
				kind := Kind("")
				if n.pending != nil {
					kind = Persist
				} else if n.stage != nil {
					kind = Stage
				}
				if kind == "" {
					break
				}
				worked = true
				if err := c.Apply(Action{Kind: kind, Node: raft.NodeID(i + 1)}); err != nil {
					return err
				}
			}
			if n := &c.nodes[i]; n.core != nil {
				s, _ := n.core.Inspect()
				if s.Lifecycle == raft.LifecycleReady && !s.SnapshotPending && s.LastApplied < s.CommitIndex {
					worked = true
					if err := c.Apply(Action{Kind: Apply, Node: raft.NodeID(i + 1)}); err != nil {
						return err
					}
				}
			}
		}
		for _, m := range c.PendingMessages() {
			if m.Due <= c.clock {
				worked = true
				if err := c.Apply(Action{Kind: Deliver, Message: m.ID}); err != nil {
					return err
				}
			}
		}
		for id, op := range c.history {
			if op.ready && op.Return == 0 && !op.Uncertain {
				before := c.history[id].Return
				if err := c.Apply(Action{Kind: Return, Operation: id}); err != nil {
					return err
				}
				if c.history[id].Return != before {
					worked = true
				}
			}
		}
		if !worked {
			return nil
		}
	}
	return ErrNoProgress
}

// Stabilize removes partitions, restarts recoverable instances and schedules
// fair disk/network/application service. It requires a healthy majority,
// current-term commitment and, when history space permits, a completed logged
// read probe caught up on every healthy member. It introduces no disk repairs.
func (c *Cluster) Stabilize(ctx context.Context, rounds int) error {
	if c == nil || c.closed {
		return ErrClosed
	}
	if ctx == nil || rounds < 1 || rounds > 10000 {
		return ErrInvalidConfig
	}
	if err := c.Apply(Action{Kind: Heal}); err != nil {
		return err
	}
	healthy := 0
	for i := range c.nodes {
		n := &c.nodes[i]
		if n.disk.corrupt || n.blocked {
			continue
		}
		healthy++
		if n.core != nil {
			s, _ := n.core.Inspect()
			if s.Lifecycle == raft.LifecycleFailed {
				if err := c.Apply(Action{Kind: Crash, Node: raft.NodeID(i + 1), KeepHard: true, KeepLog: true}); err != nil {
					return err
				}
			}
		}
		if n.core == nil {
			if err := c.Apply(Action{Kind: Restart, Node: raft.NodeID(i + 1)}); err != nil {
				return err
			}
		}
	}
	if healthy < 2 {
		return ErrNoProgress
	}
	for id, op := range c.history {
		if op.Return == 0 && !op.Uncertain {
			if err := c.Apply(Action{Kind: Timeout, Operation: id}); err != nil {
				return err
			}
		}
	}
	probe := -1
	for round := 0; round < rounds; round++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.drain(ctx); err != nil {
			return err
		}
		if probe >= 0 && c.history[probe].Return == 0 {
			op := c.history[probe]
			owner, _ := index(op.Node)
			n := &c.nodes[owner]
			lost := n.core == nil || n.incarnation != op.Incarnation
			if !lost {
				s, _ := n.core.Inspect()
				lost = s.Role != raft.RoleLeader || s.DurableHardState.Term != op.Term
			}
			if lost {
				if err := c.Apply(Action{Kind: Timeout, Operation: probe}); err != nil {
					return err
				}
				probe = -1
			}
		}
		leader := c.leader()
		if leader >= 0 {
			s, _ := c.nodes[leader].core.Inspect()
			term, found := c.nodes[leader].view.TermAt(s.CommitIndex)
			if s.CommitIndex > 0 && found && term == s.DurableHardState.Term {
				if probe < 0 && c.canAdmitHistory() && s.Log.LastIndex < raft.LogIndex(c.config.MaxIndex) {
					cl := &c.clients[7]
					raw := cl.command
					if len(raw) == 0 {
						var err error
						raw, err = Command(7, cl.number, kv.OpGet, []byte("probe"), nil, nil)
						if err != nil {
							return err
						}
					}
					prior := len(c.history)
					if err := c.Apply(Action{Kind: Propose, Node: raft.NodeID(leader + 1), Client: 7, Command: raw}); err != nil {
						return err
					}
					if len(c.history) > prior {
						probe = prior
					}
				} else {
					target := s.CommitIndex
					complete := probe < 0
					if probe >= 0 {
						complete = c.history[probe].Return != 0
						target = c.history[probe].Index
					}
					if complete {
						caught := true
						for _, n := range c.nodes {
							if n.disk.corrupt || n.blocked {
								continue
							}
							if n.core == nil {
								caught = false
								break
							}
							state, _ := n.core.Inspect()
							if state.LastApplied < target || state.Lifecycle != raft.LifecycleReady || state.SnapshotPending {
								caught = false
								break
							}
						}
						if caught {
							return nil
						}
					}
				}
			}
		}
		for i, n := range c.nodes {
			if n.core != nil {
				if err := c.Apply(Action{Kind: Tick, Node: raft.NodeID(i + 1)}); err != nil {
					return err
				}
			}
		}
	}
	// Preserve the failed liveness assertion in the replay input itself.
	return c.Apply(Action{Kind: AssertProgress, Operation: probe})
}

// Run includes a healthy warm-up, a fault schedule and a healed progress phase.
// It returns an owned failing prefix on error. CheckHistory is a separate,
// explicitly bounded independent oracle, so its timeout cannot perturb replay.
func Run(ctx context.Context, cfg Config, steps int) (report Report, err error) {
	if ctx == nil {
		return report, ErrInvalidConfig
	}
	c, err := New(cfg)
	if err != nil {
		return report, err
	}
	defer func() { report = c.Report(); err = errors.Join(err, c.Close()) }()
	if err = c.Stabilize(ctx, 128); err != nil {
		return report, err
	}
	if err = c.Random(ctx, steps); err != nil {
		return report, err
	}
	err = c.Stabilize(ctx, 128)
	return report, err
}
