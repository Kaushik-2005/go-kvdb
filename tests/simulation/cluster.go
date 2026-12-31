package simulation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
)

type member struct {
	core        *raft.Node
	view        logView
	disk        disk
	state       *kv.State
	budget      *resource.Budget
	pending     *persistence
	stage       *snapshotStage
	incarnation uint64
	blocked     bool
	previous    raft.Snapshot
	model       referenceState
	highestTerm uint64
	leaderLog   logView
}

type message struct {
	id       uint64
	from, to raft.NodeID
	event    raft.Event
	data     []byte
	request  raft.InstallSnapshot
	due      uint64
}

// MessageInfo is copied scheduling metadata; payload ownership is not exposed.
type MessageInfo struct {
	ID       uint64
	From, To raft.NodeID
	Kind     raft.EventKind
	Due      uint64
}

type client struct {
	number  uint64
	command []byte
	active  int
}

// Cluster is single-owner. Apply, Inspect, Report and Close must be serialized.
// No simulation transition uses wall time, a goroutine, a socket or a file.
type Cluster struct {
	config                                Config
	rng                                   *rand.Rand
	nodes                                 [3]member
	links                                 [3][3]bool
	messages                              []message
	transfers                             [3][3]*transfer
	nextMessage, nextTransfer             uint64
	clock                                 uint64
	records                               []Record
	history                               []Operation
	clients                               [8]client
	leaders                               map[raft.Term]raft.NodeID
	votes                                 [3]map[raft.Term]raft.NodeID
	certified                             []raft.Entry
	traceBytes                            int
	dropped, crashes, restarts, snapshots uint64
	closed                                bool
	failure                               error
}

// New constructs three empty followers with deterministic, staggered timers.
func New(cfg Config) (c *Cluster, err error) {
	if err = cfg.validate(); err != nil {
		return nil, err
	}
	c = &Cluster{config: cfg, rng: rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15)), leaders: make(map[raft.Term]raft.NodeID), certified: make([]raft.Entry, 1)}
	defer func() {
		if err != nil {
			err = errors.Join(err, c.Close())
			c = nil
		}
	}()
	for i := range c.clients {
		c.clients[i] = client{number: 1, active: -1}
	}
	for i := range c.nodes {
		n := &c.nodes[i]
		n.incarnation = 1
		c.votes[i] = make(map[raft.Term]raft.NodeID)
		n.budget, err = resource.NewBudget(cfg.KVBytes, 65536)
		if err != nil {
			return c, err
		}
		if err = c.initializeDisk(i); err != nil {
			return c, err
		}
		if err = c.start(i); err != nil {
			return c, err
		}
	}
	return c, c.check()
}

func index(id raft.NodeID) (int, error) {
	if id < 1 || id > 3 {
		return 0, ErrInvalidAction
	}
	return int(id - 1), nil
}
func cloneAction(a Action) Action { a.Command = bytes.Clone(a.Command); return a }
func cloneEvent(e raft.Event) raft.Event {
	if e.AppendEntries.Entry != nil {
		v := cloneEntry(*e.AppendEntries.Entry)
		e.AppendEntries.Entry = &v
	}
	if e.Proposal != nil {
		e.Proposal = &raft.CommandProposal{Command: bytes.Clone(e.Proposal.Command)}
	}
	return e
}
func cloneMessage(m message) message {
	m.event = cloneEvent(m.event)
	m.data = bytes.Clone(m.data)
	return m
}

func (c *Cluster) start(i int) error {
	n := &c.nodes[i]
	view, hard, raw, err := c.recoverDisk(i)
	if err != nil {
		return err
	}
	state, err := kv.NewState(n.budget)
	if err != nil {
		return err
	}
	if len(raw) != 0 {
		state.Close()
		state, err = restoreImage(raw, n.budget)
		if err != nil {
			return err
		}
	}
	n.view = view
	cfg := raft.Config{LocalID: raft.NodeID(i + 1), Members: [3]raft.NodeID{1, 2, 3}, Incarnation: n.incarnation, InitialElectionTimeoutTicks: c.config.ElectionMin + uint64(2*i)%(c.config.ElectionMax-c.config.ElectionMin+1), HeartbeatIntervalTicks: 2, AppendNoopOnElection: true}
	core, err := raft.NewNodeWithCheckpoint(cfg, hard, &n.view, view.base)
	if err != nil {
		state.Close()
		return err
	}
	n.core = core
	n.state = state
	n.pending = nil
	n.stage = nil
	n.blocked = false
	n.previous = raft.Snapshot{}
	n.model = c.referenceAt(view.base.LastIndex)
	if err = c.verifyMachine(i); err != nil {
		state.Close()
		n.state = nil
		n.core = nil
		n.view = logView{}
		return err
	}
	return nil
}

// Apply resolves and records one action. Invalid IDs/configurations are errors;
// obsolete message/operation references and unavailable targets are explicit
// no-ops. This permits causal trace reduction without manufacturing failures.
func (c *Cluster) Apply(a Action) error {
	if c == nil || c.closed {
		return ErrClosed
	}
	if c.failure != nil {
		return c.failure
	}
	if len(a.Command) > c.config.MaxCommandBytes {
		return ErrInvalidAction
	}
	if len(c.records) >= c.config.MaxActions || c.traceBytes+len(a.Command) > 32<<20 {
		return ErrLimit
	}
	if a.ElectionTimeout == 0 {
		a.ElectionTimeout = c.config.ElectionMin + c.rng.Uint64N(c.config.ElectionMax-c.config.ElectionMin+1)
	}
	if a.ElectionTimeout < c.config.ElectionMin || a.ElectionTimeout > c.config.ElectionMax {
		return ErrInvalidAction
	}
	a = cloneAction(a)
	i := -1
	switch a.Kind {
	case Tick, Persist, FailDisk, Crash, Restart, Corrupt, Apply, Propose, Compact, Stage:
		var err error
		i, err = index(a.Node)
		if err != nil {
			return err
		}
	case Deliver, Drop, Duplicate, Delay, Link, Heal, Return, Timeout, AssertProgress:
	default:
		return ErrInvalidAction
	}
	if a.Kind == Link {
		if _, err := index(a.Node); err != nil {
			return err
		}
		if _, err := index(a.Peer); err != nil || a.Node == a.Peer {
			return ErrInvalidAction
		}
	}
	if (a.Kind == Return || a.Kind == Timeout) && a.Operation < 0 {
		return ErrInvalidAction
	}
	if a.Kind == Propose && (a.Client < 0 || a.Client >= len(c.clients)) {
		return ErrInvalidAction
	}
	c.records = append(c.records, Record{Action: a})
	c.traceBytes += len(a.Command)
	outcome, err := c.execute(a, i)
	if err == nil {
		err = c.check()
	}
	r := &c.records[len(c.records)-1]
	r.Clock = c.clock
	r.Outcome = outcome
	for k, n := range c.nodes {
		if n.core != nil {
			r.Active[k] = true
			r.State[k], _ = n.core.Inspect()
		}
	}
	if err != nil {
		if errors.Is(err, resource.ErrExhausted) {
			err = errors.Join(ErrLimit, err)
		}
		var failure *Failure
		if !errors.As(err, &failure) && !errors.Is(err, ErrLimit) && !errors.Is(err, ErrInvalidAction) {
			err = c.violation("executor", err.Error())
		}
		c.failure = err
	}
	return err
}

func (c *Cluster) execute(a Action, i int) (string, error) {
	switch a.Kind {
	case Tick:
		if c.clock == ^uint64(0) {
			return "clock-exhausted", ErrLimit
		}
		c.clock++
		return "tick", c.step(i, raft.Event{Kind: raft.EventTick, NextElectionTimeoutTicks: a.ElectionTimeout}, nil, -1)
	case Persist:
		return c.persist(i, a, false)
	case FailDisk:
		if c.nodes[i].stage != nil {
			return c.failStage(i, a)
		}
		return c.persist(i, a, true)
	case Crash:
		return c.crash(i, a)
	case Restart:
		n := &c.nodes[i]
		if n.core != nil || n.blocked {
			return "restart-unavailable", nil
		}
		if n.incarnation == ^uint64(0) {
			return "incarnation-exhausted", ErrLimit
		}
		n.incarnation++
		if err := c.start(i); err != nil {
			if !n.disk.corrupt {
				return "unexpected-recovery-error", err
			}
			n.blocked = true
			return "recovery-rejected", nil
		}
		if n.disk.corrupt {
			return "corruption-accepted", c.violation("recovery-corruption", "corrupt published state activated")
		}
		c.restarts++
		return "restarted", nil
	case Corrupt:
		n := &c.nodes[i]
		if n.core != nil {
			return "corruption-requires-offline", nil
		}
		switch a.Artifact {
		case "", "hard":
			n.disk.hard[32] ^= 1
		case "journal":
			if len(n.disk.records) == 0 {
				return "no-journal-record", nil
			}
			raw := n.disk.records[len(n.disk.records)-1]
			raw[len(raw)-1] ^= 1
		case "snapshot":
			if len(n.disk.image) == 0 {
				return "no-snapshot", nil
			}
			n.disk.image[len(n.disk.image)-1] ^= 1
		case "checkpoint":
			if len(n.disk.selector) == 0 {
				return "no-checkpoint", nil
			}
			n.disk.selector[40] ^= 1
		default:
			return "invalid-artifact", ErrInvalidAction
		}
		n.disk.corrupt = true
		return "corrupted-disk", nil
	case Apply:
		return "apply", c.applyOne(i, a.ElectionTimeout)
	case Propose:
		return c.propose(i, a)
	case Return:
		return c.returnResult(a.Operation)
	case Timeout:
		if a.Operation >= len(c.history) {
			return "obsolete-operation", nil
		}
		op := &c.history[a.Operation]
		if op.Return != 0 || op.Uncertain {
			return "resolved-operation", nil
		}
		op.Uncertain = true
		if c.clients[op.Client].active == a.Operation {
			c.clients[op.Client].active = -1
		}
		return "timeout-outcome-unknown", nil
	case Compact:
		return "compact", c.step(i, raft.Event{Kind: raft.EventCompactLog}, nil, -1)
	case Stage:
		return c.advanceStage(i, a)
	case Link:
		from, _ := index(a.Node)
		to, _ := index(a.Peer)
		c.links[from][to] = a.Blocked
		return "link-updated", nil
	case Heal:
		c.links = [3][3]bool{}
		return "links-healed", nil
	case AssertProgress:
		return "healed-progress-check", c.assertProgress(a.Operation)
	case Deliver, Drop, Duplicate, Delay:
		return c.network(a)
	}
	return "invalid", ErrInvalidAction
}

func (c *Cluster) step(i int, event raft.Event, route *message, op int) error {
	n := &c.nodes[i]
	if n.core == nil {
		return nil
	}
	before, err := n.core.Inspect()
	if err != nil {
		return err
	}
	if before.Lifecycle == raft.LifecycleFailed {
		return nil
	}
	effects, err := n.core.Step(event)
	if err != nil {
		if errors.Is(err, raft.ErrPersistencePending) || errors.Is(err, raft.ErrApplicationPending) || errors.Is(err, raft.ErrNotLeader) || (event.Kind == raft.EventCompactLog && errors.Is(err, raft.ErrInvalidEvent)) {
			return nil
		}
		return err
	}
	return c.effects(i, effects, route, op)
}

func (c *Cluster) effects(i int, effects []raft.Effect, route *message, op int) error {
	n := &c.nodes[i]
	if len(effects) > raft.MaxEffectsPerStep {
		return fmt.Errorf("effect bound exceeded")
	}
	for _, e := range effects {
		switch e.Kind {
		case raft.EffectPersist:
			if len(effects) != 1 || n.pending != nil || n.stage != nil {
				return fmt.Errorf("overlapping persistence")
			}
			if err := c.beginPersistence(i, e.Persistence, route, op); err != nil {
				return err
			}
		case raft.EffectStageSnapshot:
			if len(effects) != 1 || n.pending != nil || n.stage != nil {
				return fmt.Errorf("overlapping snapshot stage")
			}
			n.stage = &snapshotStage{value: e.SnapshotStage, route: route}
		case raft.EffectApply:
			return fmt.Errorf("application effect outside application lane")
		case raft.EffectSnapshotRequired:
			if err := c.beginTransfer(i, e.SnapshotRequired); err != nil {
				return err
			}
		case raft.EffectSendRequestVote:
			c.enqueue(message{from: e.RequestVote.From, to: e.RequestVote.To, event: raft.Event{Kind: raft.EventRequestVote, RequestVote: e.RequestVote}})
		case raft.EffectSendRequestVoteResponse:
			c.enqueue(message{from: e.RequestVoteResponse.From, to: e.RequestVoteResponse.To, event: raft.Event{Kind: raft.EventRequestVoteResponse, RequestVoteResponse: e.RequestVoteResponse}})
		case raft.EffectSendAppendEntries:
			c.enqueue(message{from: e.AppendEntries.From, to: e.AppendEntries.To, event: raft.Event{Kind: raft.EventAppendEntries, AppendEntries: e.AppendEntries}})
		case raft.EffectSendAppendEntriesResponse:
			c.enqueue(message{from: e.AppendEntriesResponse.From, to: e.AppendEntriesResponse.To, event: raft.Event{Kind: raft.EventAppendEntriesResponse, AppendEntriesResponse: e.AppendEntriesResponse}})
		case raft.EffectSendSnapshotResponse:
			if route == nil {
				return fmt.Errorf("snapshot response without request route")
			}
			c.enqueue(message{from: e.SnapshotResponse.From, to: e.SnapshotResponse.To, event: raft.Event{Kind: raft.EventInstallSnapshotResponse, SnapshotResponse: e.SnapshotResponse}, request: route.event.InstallSnapshot})
		default:
			return fmt.Errorf("unsupported effect %d", e.Kind)
		}
	}
	return nil
}

// Inspect returns copied diagnostics and whether a node instance exists.
func (c *Cluster) Inspect(id raft.NodeID) (raft.Snapshot, bool, error) {
	if c == nil || c.closed {
		return raft.Snapshot{}, false, ErrClosed
	}
	i, err := index(id)
	if err != nil {
		return raft.Snapshot{}, false, err
	}
	if c.nodes[i].core == nil {
		return raft.Snapshot{}, false, nil
	}
	s, err := c.nodes[i].core.Inspect()
	return s, true, err
}

// PendingMessages returns independent scalar scheduling choices in enqueue order.
func (c *Cluster) PendingMessages() []MessageInfo {
	if c == nil || c.closed {
		return nil
	}
	out := make([]MessageInfo, len(c.messages))
	for i, m := range c.messages {
		out[i] = MessageInfo{ID: m.id, From: m.from, To: m.to, Kind: m.event.Kind, Due: m.due}
	}
	return out
}

// Report copies all retained data. Internal readiness buffers are omitted.
func (c *Cluster) Report() Report {
	if c == nil {
		return Report{}
	}
	r := Report{Trace: Trace{Version: 1, Config: c.config, Actions: make([]Action, len(c.records))}, Records: make([]Record, len(c.records)), History: make([]Operation, len(c.history)), Committed: raft.LogIndex(len(c.certified) - 1), Dropped: c.dropped, Crashes: c.crashes, Restarts: c.restarts, Snapshots: c.snapshots}
	for i, v := range c.records {
		r.Records[i] = v
		r.Records[i].Action = cloneAction(v.Action)
		r.Trace.Actions[i] = cloneAction(v.Action)
	}
	for i, v := range c.history {
		r.History[i] = v
		r.History[i].Command = bytes.Clone(v.Command)
		r.History[i].Result = bytes.Clone(v.Result)
		r.History[i].readyResult = nil
	}
	raw, _ := json.Marshal(r)
	sum := sha256.Sum256(raw)
	r.Digest = hex.EncodeToString(sum[:])
	return r
}

// Close releases real KV reservations; modeled disk and network use bounded
// owned Go values. Close does not change a report already returned to a caller.
func (c *Cluster) Close() error {
	if c == nil || c.closed {
		return nil
	}
	c.closed = true
	var err error
	for i := range c.nodes {
		n := &c.nodes[i]
		if n.stage != nil && n.stage.restored != nil {
			n.stage.restored.Close()
		}
		if n.state != nil {
			n.state.Close()
		}
		if n.budget != nil && (n.budget.UsedBytes() != 0 || n.budget.Outstanding() != 0) {
			err = errors.Join(err, fmt.Errorf("node %d leaked KV reservations", i+1))
		}
		c.nodes[i] = member{}
	}
	c.messages = nil
	c.transfers = [3][3]*transfer{}
	return err
}

// Replay executes only recorded actions. It returns the failing prefix on error.
func Replay(ctx context.Context, trace Trace) (report Report, err error) {
	if ctx == nil || trace.Version != 1 || trace.Config.validate() != nil || len(trace.Actions) > trace.Config.MaxActions {
		return report, ErrInvalidConfig
	}
	c, err := New(trace.Config)
	if err != nil {
		return report, err
	}
	defer func() { report = c.Report(); err = errors.Join(err, c.Close()) }()
	for _, a := range trace.Actions {
		if err = ctx.Err(); err != nil {
			return report, err
		}
		if err = c.Apply(a); err != nil {
			return report, err
		}
	}
	return report, nil
}
