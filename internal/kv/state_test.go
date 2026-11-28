package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"go-kvdb/internal/resource"
)

func TestStateOperations(t *testing.T) {
	state, _ := stateForTest(t)

	tests := []struct {
		operation Operation
		expected  string
		value     string
		result    Result
	}{
		{OpGet, "", "", Result{Operation: OpGet}},
		{OpPut, "", "", Result{Operation: OpPut}},
		{OpGet, "", "", Result{Operation: OpGet, Found: true}},
		{OpCAS, "", "A", Result{Operation: OpCAS, Found: true, Swapped: true}},
		{OpCAS, "wrong", "B", Result{Operation: OpCAS, Found: true}},
		{OpGet, "", "", Result{Operation: OpGet, Found: true, Value: []byte("A")}},
		{OpDelete, "", "", Result{Operation: OpDelete, Deleted: true}},
		{OpDelete, "", "", Result{Operation: OpDelete}},
		{OpCAS, "", "C", Result{Operation: OpCAS}},
		{OpGet, "", "", Result{Operation: OpGet}},
	}

	for index, test := range tests {
		command := stateCommandForTest(
			test.operation, 1, uint64(index+1), []byte("k"),
		)
		command.Expected = []byte(test.expected)
		command.Value = []byte(test.value)

		result, kind := runStateForTest(t, state, command)
		if kind != DecisionPrepared {
			t.Fatalf("operation %d: kind=%d", index, kind)
		}
		assertResultEqual(t, result, test.result)
	}

	if state.revision != uint64(len(tests)) ||
		len(state.entries) != 0 || state.usedBytes != 0 {
		t.Fatal("completed operations produced incorrect state accounting")
	}
}

func TestStateDeduplicationAcrossInterveningWrites(t *testing.T) {
	for _, operation := range []Operation{OpGet, OpDelete, OpCAS} {
		t.Run(string(rune('0'+operation)), func(t *testing.T) {
			state, budget := stateForTest(t)

			put := stateCommandForTest(OpPut, 2, 1, []byte("k"))
			put.Value = []byte("A")
			runStateForTest(t, state, put)

			original := stateCommandForTest(operation, 1, 1, []byte("k"))
			if operation == OpCAS {
				original.Expected = []byte("A")
				original.Value = []byte("B")
			}
			originalResult, _ := runStateForTest(t, state, original)

			put.RequestNumber = 2
			put.Value = []byte("C")
			runStateForTest(t, state, put)

			revision := state.revision
			used, count := budget.UsedBytes(), budget.Outstanding()

			retriedResult, kind := runStateForTest(t, state, original)
			if kind != DecisionDuplicate {
				t.Fatalf("retry kind=%d", kind)
			}
			assertResultEqual(t, retriedResult, originalResult)

			if state.revision != revision ||
				budget.UsedBytes() != used ||
				budget.Outstanding() != count {
				t.Fatal("duplicate changed retained state or leaked ownership")
			}

			get := stateCommandForTest(OpGet, 2, 3, []byte("k"))
			result, _ := runStateForTest(t, state, get)
			assertResultEqual(t, result, Result{
				Operation: OpGet,
				Found:     true,
				Value:     []byte("C"),
			})
		})
	}
}

func TestStateRejectionPrecedence(t *testing.T) {
	state, _ := stateForTest(t)
	first := stateCommandForTest(OpGet, 1, 1, []byte("k"))
	runStateForTest(t, state, first)
	second := first
	second.RequestNumber = 2
	runStateForTest(t, state, second)

	rejectStateForTest(t, state,
		encodeCommandForTest(t, first), CodeStaleRequest)

	conflict := second
	conflict.Key = []byte("different")
	rejectStateForTest(t, state,
		encodeCommandForTest(t, conflict), CodeRequestIDConflict)

	gap := second
	gap.RequestNumber = 4
	rejectStateForTest(t, state,
		encodeCommandForTest(t, gap), CodeOutOfSequence)

	unknown := stateCommandForTest(OpGet, 2, 2, []byte("k"))
	rejectStateForTest(t, state,
		encodeCommandForTest(t, unknown), CodeOutOfSequence)

	malformed := encodeCommandForTest(t, first)
	malformed[2] = 1
	rejectStateForTest(t, state, malformed, CodeInvalidArgument)

	rejectStateForTest(t, state,
		make([]byte, MaxCommandSize+1), CodeCommandTooLarge)
}

func TestStatePreparedLifecycle(t *testing.T) {
	state, budget := stateForTest(t)
	command := stateCommandForTest(OpPut, 1, 1, []byte("k"))
	command.Value = []byte("A")
	raw := encodeCommandForTest(t, command)
	expected := bytes.Clone(raw)

	decision, err := state.Evaluate(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer decision.Close()

	plan, ok := decision.Prepared()
	if !ok {
		t.Fatal("missing prepared operation")
	}
	if len(state.entries) != 0 || len(state.sessions) != 0 ||
		state.revision != 0 {
		t.Fatal("evaluation modified logical state")
	}

	if _, err := state.Evaluate(raw); !errors.Is(err, ErrInvariantViolation) {
		t.Fatalf("outstanding-plan evaluation: %v", err)
	}
	if _, err := decision.CopyResult(nil); !errors.Is(err, ErrResultNotReady) {
		t.Fatalf("unready result: %v", err)
	}

	size, err := plan.CommandSize()
	if err != nil || size != len(expected) {
		t.Fatalf("command size=%d err=%v", size, err)
	}

	short := bytes.Repeat([]byte{0xa5}, size-1)
	before := bytes.Clone(short)
	if n, err := plan.CopyCommand(short); n != 0 || !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("short command copy: n=%d err=%v", n, err)
	}
	if !bytes.Equal(short, before) {
		t.Fatal("failed command copy changed destination")
	}

	clear(raw)
	copied := make([]byte, size)
	if _, err := plan.CopyCommand(copied); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(copied, expected) {
		t.Fatal("prepared command aliases caller input")
	}
	clear(copied)

	if err := state.Apply(plan); err != nil {
		t.Fatal(err)
	}
	if err := state.Apply(plan); !errors.Is(err, ErrInvariantViolation) {
		t.Fatalf("second application: %v", err)
	}
	if _, err := plan.CommandSize(); !errors.Is(err, ErrInvalidPrepared) {
		t.Fatalf("applied command access: %v", err)
	}
	if _, ok := decision.Prepared(); ok {
		t.Fatal("applied plan still exposed as applicable")
	}

	result := copyDecisionForTest(t, decision)
	assertResultEqual(t, result, Result{Operation: OpPut})

	decision.Close()
	get := stateCommandForTest(OpGet, 2, 1, []byte("k"))
	result, _ = runStateForTest(t, state, get)
	assertResultEqual(t, result, Result{
		Operation: OpGet,
		Found:     true,
		Value:     []byte("A"),
	})

	state.Close()
	assertOwnedUsage(t, budget, 0, 0)
}

func TestStateDiscardAndForeignPlans(t *testing.T) {
	first, budget := stateForTest(t)
	second, _ := stateForTest(t)
	command := stateCommandForTest(OpPut, 1, 1, []byte("k"))
	command.Value = []byte("v")

	decision, err := first.Evaluate(encodeCommandForTest(t, command))
	if err != nil {
		t.Fatal(err)
	}
	defer decision.Close()
	plan, _ := decision.Prepared()

	if err := second.Apply(plan); !errors.Is(err, ErrInvariantViolation) {
		t.Fatalf("foreign application: %v", err)
	}

	plan.Discard()
	plan.Discard()
	assertOwnedUsage(t, budget, 0, 0)

	if _, err := decision.ResultSize(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("discarded result: %v", err)
	}
	if err := first.Apply(plan); !errors.Is(err, ErrInvariantViolation) {
		t.Fatalf("discarded application: %v", err)
	}

	decision.Close()
	runStateForTest(t, first, command)
}

func TestStateStalePlan(t *testing.T) {
	state, _ := stateForTest(t)
	command := stateCommandForTest(OpGet, 1, 1, []byte("k"))
	decision, err := state.Evaluate(encodeCommandForTest(t, command))
	if err != nil {
		t.Fatal(err)
	}
	defer decision.Close()
	plan, _ := decision.Prepared()

	// Inject an internal generation mismatch.
	state.revision++
	if err := state.Apply(plan); !errors.Is(err, ErrInvariantViolation) {
		t.Fatalf("stale application: %v", err)
	}
	if len(state.sessions) != 0 || len(state.entries) != 0 {
		t.Fatal("stale plan mutated state")
	}
}

func TestStateReadyDecisionOutlivesState(t *testing.T) {
	state, budget := stateForTest(t)
	put := stateCommandForTest(OpPut, 1, 1, []byte("k"))
	put.Value = []byte("A")
	runStateForTest(t, state, put)

	get := stateCommandForTest(OpGet, 2, 1, []byte("k"))
	decision, err := state.Evaluate(encodeCommandForTest(t, get))
	if err != nil {
		t.Fatal(err)
	}
	defer decision.Close()
	plan, _ := decision.Prepared()
	if err := state.Apply(plan); err != nil {
		t.Fatal(err)
	}

	put.RequestNumber = 2
	put.Value = []byte("B")
	runStateForTest(t, state, put)

	firstCopy := copyDecisionForTest(t, decision)
	firstCopy.Value[0] = 'X'

	state.Close()
	assertOwnedUsage(t, budget, ResultPrefixSize+1, 1)

	anotherCopy := copyDecisionForTest(t, decision)
	assertResultEqual(t, anotherCopy, Result{
		Operation: OpGet,
		Found:     true,
		Value:     []byte("A"),
	})

	decision.Close()
	decision.Close()
	assertOwnedUsage(t, budget, 0, 0)
}

func TestStateCloseDiscardsPendingPlan(t *testing.T) {
	state, budget := stateForTest(t)
	command := stateCommandForTest(OpPut, 1, 1, []byte("k"))
	command.Value = []byte("v")
	decision, err := state.Evaluate(encodeCommandForTest(t, command))
	if err != nil {
		t.Fatal(err)
	}
	defer decision.Close()
	plan, _ := decision.Prepared()

	state.Close()
	state.Close()
	assertOwnedUsage(t, budget, 0, 0)

	if _, err := plan.CommandSize(); !errors.Is(err, ErrInvalidPrepared) {
		t.Fatalf("closed-state plan: %v", err)
	}
	if _, err := decision.ResultSize(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("discarded response: %v", err)
	}
	if _, err := state.Evaluate(nil); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("closed-state evaluation: %v", err)
	}

	unrelated, err := budget.Acquire(1)
	if err != nil {
		t.Fatal("state closure invalidated borrowed budget")
	}
	unrelated.Release()
}

func TestStateInvalidConstruction(t *testing.T) {
	if state, err := NewState(nil); state != nil || !errors.Is(err, ErrInvalidBudget) {
		t.Fatalf("nil budget: state=%p err=%v", state, err)
	}

	for _, state := range []*State{nil, new(State)} {
		if _, err := state.Evaluate(nil); !errors.Is(err, ErrInvalidState) {
			t.Fatalf("invalid evaluation: %v", err)
		}
		if err := state.Apply(nil); !errors.Is(err, ErrInvalidState) {
			t.Fatalf("invalid application: %v", err)
		}
		state.Close()
	}
}

func TestStatePreparationFailureCleanup(t *testing.T) {
	command := stateCommandForTest(OpPut, 1, 1, []byte("k"))
	command.Value = []byte("v")
	raw := encodeCommandForTest(t, command)

	// Key + command + retained result + response + value = 60 bytes.
	for limit := uint64(1); limit < 60; limit++ {
		state, budget := stateWithBudgetForTest(t, limit, 100)
		decision, err := state.Evaluate(raw)
		if decision != nil {
			decision.Close()
		}
		if decision != nil || !errors.Is(err, resource.ErrExhausted) {
			t.Fatalf("byte limit %d: decision=%p err=%v", limit, decision, err)
		}
		if state.pending != nil || state.revision != 0 ||
			len(state.entries) != 0 || len(state.sessions) != 0 {
			t.Fatal("failed preparation changed state")
		}
		assertOwnedUsage(t, budget, 0, 0)
		state.Close()
	}

	for count := uint64(1); count < 5; count++ {
		state, budget := stateWithBudgetForTest(t, 1000, count)
		decision, err := state.Evaluate(raw)
		if decision != nil {
			decision.Close()
		}
		if decision != nil || !errors.Is(err, resource.ErrExhausted) {
			t.Fatalf("count limit %d: decision=%p err=%v", count, decision, err)
		}
		assertOwnedUsage(t, budget, 0, 0)
		state.Close()
	}
}

func TestStateDeterministicReplay(t *testing.T) {
	first, _ := stateForTest(t)
	second, _ := stateForTest(t)

	put := stateCommandForTest(OpPut, 1, 1, []byte("k"))
	put.Value = []byte("A")
	get := stateCommandForTest(OpGet, 2, 1, []byte("k"))
	cas := stateCommandForTest(OpCAS, 1, 2, []byte("k"))
	cas.Expected = []byte("A")
	cas.Value = []byte("B")
	remove := stateCommandForTest(OpDelete, 2, 2, []byte("k"))

	for _, command := range []Command{put, get, cas, remove} {
		a, _ := runStateForTest(t, first, command)
		b, _ := runStateForTest(t, second, command)
		assertResultEqual(t, a, b)
	}
	if first.revision != second.revision ||
		first.usedBytes != second.usedBytes {
		t.Fatal("replay accounting differs")
	}
}

func stateCommandForTest(
	operation Operation,
	client, number uint64,
	key []byte,
) Command {
	var id SessionID
	binary.LittleEndian.PutUint64(id[:8], client)
	return Command{
		Operation:     operation,
		SessionID:     id,
		RequestNumber: number,
		Key:           key,
	}
}

func stateForTest(t *testing.T) (*State, *resource.Budget) {
	t.Helper()
	return stateWithBudgetForTest(t, 272*1024*1024, 262144)
}

func stateWithBudgetForTest(
	t *testing.T,
	bytes, reservations uint64,
) (*State, *resource.Budget) {
	t.Helper()
	budget, err := resource.NewBudget(bytes, reservations)
	if err != nil {
		t.Fatal(err)
	}
	state, err := NewState(budget)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		state.Close()
		assertOwnedUsage(t, budget, 0, 0)
	})
	return state, budget
}

func runStateForTest(
	t *testing.T,
	state *State,
	command Command,
) (Result, DecisionKind) {
	t.Helper()
	decision, err := state.Evaluate(encodeCommandForTest(t, command))
	if err != nil {
		t.Fatal(err)
	}
	defer decision.Close()

	kind := decision.Kind()
	switch kind {
	case DecisionPrepared:
		plan, ok := decision.Prepared()
		if !ok {
			t.Fatal("missing live plan")
		}
		if err := state.Apply(plan); err != nil {
			t.Fatal(err)
		}
	case DecisionDuplicate:
	default:
		rejection, _ := decision.Rejection()
		t.Fatalf("unexpected decision=%d rejection=%s", kind, rejection.Code)
	}

	return copyDecisionForTest(t, decision), kind
}

func copyDecisionForTest(t *testing.T, decision *Decision) Result {
	t.Helper()
	size, err := decision.ResultSize()
	if err != nil {
		t.Fatal(err)
	}
	encoded := make([]byte, size)
	n, err := decision.CopyResult(encoded)
	if err != nil || n != size {
		t.Fatalf("result copy: n=%d size=%d err=%v", n, size, err)
	}
	result, err := DecodeResultView(encoded)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func rejectStateForTest(
	t *testing.T,
	state *State,
	raw []byte,
	code RejectionCode,
) {
	t.Helper()
	revision, used := state.revision, state.usedBytes
	entries, sessions := len(state.entries), len(state.sessions)
	budgetBytes := state.budget.UsedBytes()
	reservations := state.budget.Outstanding()

	decision, err := state.Evaluate(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer decision.Close()

	rejection, ok := decision.Rejection()
	if !ok || decision.Kind() != DecisionRejected || rejection.Code != code {
		t.Fatalf("kind=%d rejection=%s, want %s",
			decision.Kind(), rejection.Code, code)
	}
	if _, err := decision.ResultSize(); !errors.Is(err, ErrNoResult) {
		t.Fatalf("rejection result: %v", err)
	}

	if state.revision != revision || state.usedBytes != used ||
		len(state.entries) != entries || len(state.sessions) != sessions ||
		state.pending != nil ||
		state.budget.UsedBytes() != budgetBytes ||
		state.budget.Outstanding() != reservations {
		t.Fatal("rejection changed logical state or retained accounting")
	}
}
