package simulation

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"time"

	"github.com/anishathalye/porcupine"
	"go-kvdb/internal/kv"
	"go-kvdb/internal/raft"
)

// The sequential oracle uses its own map/session transitions. It shares the
// canonical byte codecs, never production Evaluate/Apply or server decisions.
type referenceSession struct {
	number          uint64
	command, result string
}
type referenceState struct {
	values   map[string]string
	sessions map[kv.SessionID]referenceSession
	revision uint64
}
type outcome struct {
	result    string
	rejection string
	unknown   bool
}

func emptyReference() referenceState {
	return referenceState{values: make(map[string]string), sessions: make(map[kv.SessionID]referenceSession)}
}
func cloneReference(s referenceState) referenceState {
	r := emptyReference()
	r.revision = s.revision
	for k, v := range s.values {
		r.values[k] = v
	}
	for k, v := range s.sessions {
		r.sessions[k] = v
	}
	return r
}
func referenceStep(s referenceState, raw []byte) (referenceState, outcome) {
	cmd, rejection := kv.DecodeCommandView(raw)
	if rejection.Code != "" {
		return s, outcome{rejection: string(rejection.Code)}
	}
	old, exists := s.sessions[cmd.SessionID]
	if exists {
		if cmd.RequestNumber < old.number {
			return s, outcome{rejection: string(kv.CodeStaleRequest)}
		}
		if cmd.RequestNumber == old.number {
			if string(raw) != old.command {
				return s, outcome{rejection: string(kv.CodeRequestIDConflict)}
			}
			return s, outcome{result: old.result}
		}
		if old.number == ^uint64(0) || cmd.RequestNumber != old.number+1 {
			return s, outcome{rejection: string(kv.CodeOutOfSequence)}
		}
	} else {
		if cmd.RequestNumber != 1 {
			return s, outcome{rejection: string(kv.CodeOutOfSequence)}
		}
		if len(s.sessions) >= kv.MaxSessions {
			return s, outcome{rejection: string(kv.CodeSessionCapacityExceeded)}
		}
	}
	next := cloneReference(s)
	value, found := s.values[string(cmd.Key)]
	result := kv.Result{Operation: cmd.Operation}
	switch cmd.Operation {
	case kv.OpPut:
		next.values[string(cmd.Key)] = string(cmd.Value)
	case kv.OpGet:
		result.Found = found
		if found {
			result.Value = []byte(value)
		}
	case kv.OpDelete:
		result.Deleted = found
		delete(next.values, string(cmd.Key))
	case kv.OpCAS:
		result.Found = found
		result.Swapped = found && value == string(cmd.Expected)
		if result.Swapped {
			next.values[string(cmd.Key)] = string(cmd.Value)
		}
	}
	var used uint64
	for k, v := range next.values {
		used += uint64(len(k) + len(v))
	}
	if len(next.values) > kv.MaxEntries || used > kv.MaxKVBytes {
		return s, outcome{rejection: string(kv.CodeResourceLimitExceeded)}
	}
	size, err := kv.ResultEncodedSize(result)
	if err != nil {
		return s, outcome{rejection: "SIMULATION_ORACLE_INVALID_RESULT"}
	}
	encoded := make([]byte, size)
	if _, err = kv.EncodeResult(encoded, result); err != nil {
		return s, outcome{rejection: "SIMULATION_ORACLE_INVALID_RESULT"}
	}
	next.revision++
	next.sessions[cmd.SessionID] = referenceSession{number: cmd.RequestNumber, command: string(raw), result: string(encoded)}
	return next, outcome{result: string(encoded)}
}

func (c *Cluster) referenceAt(index raft.LogIndex) referenceState {
	s := emptyReference()
	for i := raft.LogIndex(1); i <= index && int(i) < len(c.certified); i++ {
		e := c.certified[int(i)]
		if e.Kind == raft.EntryCommand {
			s, _ = referenceStep(s, e.Command)
		}
	}
	return s
}

// CheckHistory checks complete and uncertain calls together. An uncertain call
// may have no effect or execute anywhere before the observation boundary.
// Session dependencies prohibit sound per-key partitioning, so none is used.
// Checker timeout is explicitly an error, never evidence of legality.
func CheckHistory(ctx context.Context, report Report, timeout time.Duration) error {
	if ctx == nil || timeout <= 0 || len(report.History) > 64 || len(report.Records) > 100000 {
		return ErrInvalidConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return context.DeadlineExceeded
		}
		if remaining < timeout {
			timeout = remaining
		}
	}
	end := int64(len(report.Records)) + 2
	history := make([]porcupine.Operation, len(report.History))
	uncertain, totalBytes := 0, 0
	for i, op := range report.History {
		if len(op.Command) > kv.MaxCommandSize || len(op.Result) > kv.MaxResultSize || op.Client < 0 || op.Client >= 8 {
			return ErrHistory
		}
		totalBytes += len(op.Command) + len(op.Result)
		if totalBytes > 1<<20 {
			return ErrLimit
		}
		if op.Uncertain && op.Return != 0 {
			return ErrHistory
		}
		if op.Call < 1 || op.Call > end || op.Return < 0 || (op.Return != 0 && (op.Return < op.Call || op.Return > end)) {
			return ErrHistory
		}
		ret := op.Return
		unknown := op.Uncertain || ret == 0
		if unknown {
			ret = end
		}
		if unknown {
			uncertain++
			if uncertain > 12 {
				return ErrLimit
			}
		}
		history[i] = porcupine.Operation{ClientId: op.Client, Input: bytes.Clone(op.Command), Call: op.Call, Return: ret, Output: outcome{result: string(op.Result), rejection: op.Rejection, unknown: unknown}}
	}
	model := porcupine.NondeterministicModel{
		Init:  func() []interface{} { return []interface{}{emptyReference()} },
		Equal: func(a, b interface{}) bool { return reflect.DeepEqual(a, b) },
		Step: func(state, input, output interface{}) []interface{} {
			s := state.(referenceState)
			out := output.(outcome)
			next, expected := referenceStep(s, input.([]byte))
			if out.unknown {
				return []interface{}{s, next}
			}
			if out.result == expected.result && out.rejection == expected.rejection {
				return []interface{}{next}
			}
			return nil
		},
	}
	step := model.Step
	model.StepContext = func(checkCtx context.Context, state, input, output interface{}) []interface{} {
		if checkCtx.Err() != nil || ctx.Err() != nil {
			return nil
		}
		return step(state, input, output)
	}
	result := porcupine.CheckOperationsTimeout(model.ToModel(), history, timeout)
	if err := ctx.Err(); err != nil {
		return err
	}
	switch result {
	case porcupine.Ok:
		return nil
	case porcupine.Unknown:
		return ErrCheckerTimeout
	default:
		return ErrHistory
	}
}

// Command builds a canonical request for one of eight simulator client sessions.
func Command(client int, number uint64, operation kv.Operation, key, expected, value []byte) ([]byte, error) {
	if client < 0 || client >= 8 {
		return nil, ErrInvalidAction
	}
	id := kv.SessionID{}
	id[15] = byte(client + 1)
	v := kv.Command{Operation: operation, SessionID: id, RequestNumber: number, Key: key, Expected: expected, Value: value}
	n, rejection := kv.CommandEncodedSize(v)
	if rejection.Code != "" {
		return nil, fmt.Errorf("command rejected: %s", rejection.Code)
	}
	raw := make([]byte, n)
	_, rejection, err := kv.EncodeCommand(raw, v)
	if err != nil {
		return nil, err
	}
	if rejection.Code != "" {
		return nil, fmt.Errorf("command rejected: %s", rejection.Code)
	}
	return raw, nil
}

func (c *Cluster) propose(i int, a Action) (string, error) {
	n := &c.nodes[i]
	if n.core == nil {
		return "proposal-offline", nil
	}
	s, err := n.core.Inspect()
	if err != nil {
		return "proposal-inspection", err
	}
	if s.Role != raft.RoleLeader || s.Lifecycle != raft.LifecycleReady || s.SnapshotPending {
		return "proposal-unavailable", nil
	}
	if s.Log.LastIndex >= raft.LogIndex(c.config.MaxIndex) || !c.canAdmitHistory() {
		return "proposal-limit", nil
	}
	client := &c.clients[a.Client]
	if client.active >= 0 {
		return "client-busy", nil
	}
	cmd, rejection := kv.DecodeCommandView(a.Command)
	id := kv.SessionID{}
	id[15] = byte(a.Client + 1)
	if rejection.Code != "" || cmd.SessionID != id || cmd.RequestNumber != client.number {
		return "invalid-client-sequence", nil
	}
	if len(client.command) != 0 && !bytes.Equal(client.command, a.Command) {
		return "unresolved-identity-conflict", nil
	}
	op := len(c.history)
	c.history = append(c.history, Operation{Client: a.Client, Node: raft.NodeID(i + 1), Incarnation: n.incarnation, Term: s.DurableHardState.Term, Command: bytes.Clone(a.Command), Call: int64(len(c.records))})
	client.active = op
	client.command = bytes.Clone(a.Command)
	return "proposal-admitted", c.step(i, raft.Event{Kind: raft.EventProposeCommand, Proposal: &raft.CommandProposal{Command: a.Command}}, nil, op)
}

func (c *Cluster) canAdmitHistory() bool {
	if len(c.history) >= c.config.MaxOperations {
		return false
	}
	uncertain := 0
	for _, op := range c.history {
		if op.Uncertain || op.Return == 0 {
			uncertain++
		}
	}
	return uncertain < 12
}

func (c *Cluster) applyOne(i int, timeout uint64) error {
	n := &c.nodes[i]
	if n.core == nil {
		return nil
	}
	s, err := n.core.Inspect()
	if err != nil {
		return err
	}
	if s.Lifecycle != raft.LifecycleReady || s.SnapshotPending || s.LastApplied == s.CommitIndex {
		return nil
	}
	effects, err := n.core.Step(raft.Event{Kind: raft.EventApplyReady})
	if err != nil {
		return err
	}
	if len(effects) != 1 || effects[0].Kind != raft.EffectApply || effects[0].Application == nil {
		return fmt.Errorf("missing application effect")
	}
	e := *effects[0].Application
	if int(e.Index) >= len(c.certified) || !sameEntry(c.certified[int(e.Index)], e) {
		return c.violation("uncommitted-application", fmt.Sprintf("node %d index %d", i+1, e.Index))
	}
	var got outcome
	if e.Kind == raft.EntryCommand {
		decision, err := n.state.Evaluate(e.Command)
		if err != nil {
			return err
		}
		defer decision.Close()
		if rejected, ok := decision.Rejection(); ok {
			got.rejection = string(rejected.Code)
		} else {
			if prepared, ok := decision.Prepared(); ok {
				if err = n.state.Apply(prepared); err != nil {
					return err
				}
			}
			size, err := decision.ResultSize()
			if err != nil {
				return err
			}
			raw := make([]byte, size)
			if _, err = decision.CopyResult(raw); err != nil {
				return err
			}
			got.result = string(raw)
		}
		next, expected := referenceStep(n.model, e.Command)
		if got != expected {
			return c.violation("state-machine-result", fmt.Sprintf("node %d index %d", i+1, e.Index))
		}
		n.model = next
	}
	if err = c.step(i, raft.Event{Kind: raft.EventApplicationSucceeded, ApplicationIndex: e.Index}, nil, -1); err != nil {
		return err
	}
	after, _ := n.core.Inspect()
	for k := range c.history {
		op := &c.history[k]
		if op.Node == raft.NodeID(i+1) && op.Incarnation == n.incarnation && op.Index == e.Index && op.Term == e.Term && op.Return == 0 && !op.Uncertain && after.Role == raft.RoleLeader && after.DurableHardState.Term == op.Term {
			if !bytes.Equal(op.Command, e.Command) {
				return c.violation("receipt-association", "applied bytes differ from submitted command")
			}
			op.ready = true
			op.readyResult = []byte(got.result)
			op.readyRejection = got.rejection
		}
	}
	return nil
}

func (c *Cluster) returnResult(id int) (string, error) {
	if id >= len(c.history) {
		return "obsolete-operation", nil
	}
	op := &c.history[id]
	if op.Return != 0 || op.Uncertain || !op.ready {
		return "response-unavailable", nil
	}
	i, _ := index(op.Node)
	n := &c.nodes[i]
	if n.core == nil || n.incarnation != op.Incarnation {
		return "response-owner-gone", nil
	}
	s, _ := n.core.Inspect()
	if s.Role != raft.RoleLeader || s.DurableHardState.Term != op.Term || s.LastApplied < op.Index {
		return "response-leadership-lost", nil
	}
	op.Result = bytes.Clone(op.readyResult)
	op.Rejection = op.readyRejection
	op.Return = int64(len(c.records))
	op.readyResult = nil
	client := &c.clients[op.Client]
	if client.active == id {
		client.active = -1
		if op.Rejection == "" {
			client.number++
		}
		client.command = nil
	}
	return "client-response", nil
}
