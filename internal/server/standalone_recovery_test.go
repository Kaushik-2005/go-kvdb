package server

import (
	"bytes"
	"errors"
	"testing"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage"
)

func TestStandaloneReplaySelectsPersistedProfile(t *testing.T) {
	budget := replayBudgetForTest(t, 1024, 16)
	for _, profile := range []uint32{0, 2, ^uint32(0)} {
		state, err := newStandaloneReplayState(profile, budget)
		if state != nil || !errors.Is(err, storage.ErrUnsupportedProfile) {
			t.Fatalf("state=%v error=%v", state, err)
		}
	}
	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("unsupported profile consumed buffer resources")
	}
	if state, err := newStandaloneReplayState(1, nil); state != nil ||
		!errors.Is(err, kv.ErrInvalidBudget) {
		t.Fatalf("state=%v error=%v", state, err)
	}
	state, err := newStandaloneReplayState(1, budget)
	if err != nil {
		t.Fatal(err)
	}
	state.Close()
}

func TestStandaloneReplayPreservesOriginalResults(t *testing.T) {
	budget := replayBudgetForTest(t, 1<<20, 256)
	unrelated, err := budget.Acquire(19)
	if err != nil {
		t.Fatal(err)
	}
	defer unrelated.Release()

	state, err := newStandaloneReplayState(1, budget)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	put := replayCommandForTest(kv.OpPut, 1, 1, "key", "A")
	get := replayCommandForTest(kv.OpGet, 2, 1, "key", "")
	deleteCommand := replayCommandForTest(kv.OpDelete, 3, 1, "key", "")
	recreate := replayCommandForTest(kv.OpPut, 1, 2, "key", "B")
	cas := replayCommandForTest(kv.OpCAS, 4, 1, "key", "C")
	cas.Expected = []byte("wrong")
	missing := replayCommandForTest(kv.OpGet, 5, 1, "absent", "")

	for _, command := range []kv.Command{
		put, get, deleteCommand, recreate, cas, missing,
	} {
		if err := replayStandaloneCommand(
			state, encodeReplayCommandForTest(t, command),
		); err != nil {
			t.Fatal(err)
		}
	}

	assertStandaloneDuplicateResult(t, state, get, kv.Result{
		Operation: kv.OpGet,
		Found:     true,
		Value:     []byte("A"),
	})
	assertStandaloneDuplicateResult(t, state, deleteCommand, kv.Result{
		Operation: kv.OpDelete,
		Deleted:   true,
	})
	assertStandaloneDuplicateResult(t, state, cas, kv.Result{
		Operation: kv.OpCAS,
		Found:     true,
	})
	assertStandaloneDuplicateResult(t, state, missing, kv.Result{
		Operation: kv.OpGet,
	})

	current := replayCommandForTest(kv.OpGet, 6, 1, "key", "")
	if err := replayStandaloneCommand(
		state, encodeReplayCommandForTest(t, current),
	); err != nil {
		t.Fatal(err)
	}
	assertStandaloneDuplicateResult(t, state, current, kv.Result{
		Operation: kv.OpGet,
		Found:     true,
		Value:     []byte("B"),
	})

	state.Close()
	if budget.UsedBytes() != 19 || budget.Outstanding() != 1 {
		t.Fatal("state cleanup released unrelated ownership or leaked buffers")
	}
}

func TestStandaloneReplayRejectsInvalidHistories(t *testing.T) {
	base := replayCommandForTest(kv.OpPut, 1, 1, "key", "base")
	later := replayCommandForTest(kv.OpPut, 1, 2, "key", "later")
	conflict := replayCommandForTest(kv.OpPut, 1, 1, "key", "different")
	gap := replayCommandForTest(kv.OpPut, 1, 3, "key", "gap")
	unknown := replayCommandForTest(kv.OpPut, 2, 2, "key", "unknown")

	tests := []struct {
		name    string
		history []kv.Command
		invalid []byte
		latest  kv.Command
		value   string
	}{
		{
			"duplicate",
			[]kv.Command{base},
			encodeReplayCommandForTest(t, base),
			base, "base",
		},
		{
			"identity conflict",
			[]kv.Command{base},
			encodeReplayCommandForTest(t, conflict),
			base, "base",
		},
		{
			"stale request",
			[]kv.Command{base, later},
			encodeReplayCommandForTest(t, base),
			later, "later",
		},
		{
			"sequence gap",
			[]kv.Command{base},
			encodeReplayCommandForTest(t, gap),
			base, "base",
		},
		{
			"new session starts at two",
			[]kv.Command{base},
			encodeReplayCommandForTest(t, unknown),
			base, "base",
		},
		{
			"malformed command",
			[]kv.Command{base},
			[]byte{1},
			base, "base",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			budget := replayBudgetForTest(t, 1<<20, 256)
			state, err := newStandaloneReplayState(1, budget)
			if err != nil {
				t.Fatal(err)
			}
			defer state.Close()
			for _, command := range test.history {
				if err := replayStandaloneCommand(
					state, encodeReplayCommandForTest(t, command),
				); err != nil {
					t.Fatal(err)
				}
			}
			used, outstanding := budget.UsedBytes(), budget.Outstanding()
			if err := replayStandaloneCommand(state, test.invalid); !errors.Is(
				err, ErrInvalidStandaloneHistory,
			) {
				t.Fatal(err)
			}
			if budget.UsedBytes() != used ||
				budget.Outstanding() != outstanding {
				t.Fatal("invalid replay retained temporary resources")
			}
			assertStandaloneDuplicateResult(t, state, test.latest, kv.Result{
				Operation: kv.OpPut,
			})

			current := replayCommandForTest(kv.OpGet, 9, 1, "key", "")
			if err := replayStandaloneCommand(
				state, encodeReplayCommandForTest(t, current),
			); err != nil {
				t.Fatal(err)
			}
			assertStandaloneDuplicateResult(t, state, current, kv.Result{
				Operation: kv.OpGet,
				Found:     true,
				Value:     []byte(test.value),
			})

			state.Close()
			if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
				t.Fatal("failed history replay leaked owned buffers")
			}
		})
	}
}

func TestStandaloneReplayOwnsBorrowedCommandBytes(t *testing.T) {
	budget := replayBudgetForTest(t, 1<<20, 256)
	state, err := newStandaloneReplayState(1, budget)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	command := replayCommandForTest(kv.OpPut, 1, 1, "key", "value")
	source := encodeReplayCommandForTest(t, command)
	if err := replayStandaloneCommand(state, source); err != nil {
		t.Fatal(err)
	}
	clear(source)

	assertStandaloneDuplicateResult(t, state, command, kv.Result{
		Operation: kv.OpPut,
	})
	get := replayCommandForTest(kv.OpGet, 2, 1, "key", "")
	if err := replayStandaloneCommand(
		state, encodeReplayCommandForTest(t, get),
	); err != nil {
		t.Fatal(err)
	}
	assertStandaloneDuplicateResult(t, state, get, kv.Result{
		Operation: kv.OpGet,
		Found:     true,
		Value:     []byte("value"),
	})
}

func TestStandaloneReplayPreservesLocalResourceErrors(t *testing.T) {
	budget := replayBudgetForTest(t, 1, 1)
	state, err := newStandaloneReplayState(1, budget)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	command := replayCommandForTest(kv.OpPut, 1, 1, "k", "v")
	err = replayStandaloneCommand(state, encodeReplayCommandForTest(t, command))
	if !errors.Is(err, resource.ErrExhausted) ||
		errors.Is(err, ErrInvalidStandaloneHistory) {
		t.Fatal(err)
	}
	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("partial replay preparation leaked resources")
	}

	// No outstanding prepared plan may remain after reservation failure.
	decision, err := state.Evaluate(nil)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Kind() != kv.DecisionRejected {
		t.Fatal("unexpected state after preparation failure")
	}
	decision.Close()

	if err := replayStandaloneCommand(
		nil, encodeReplayCommandForTest(t, command),
	); !errors.Is(err, kv.ErrInvalidState) {
		t.Fatal(err)
	}
}

func replayBudgetForTest(
	t *testing.T,
	bytes, reservations uint64,
) *resource.Budget {
	t.Helper()
	budget, err := resource.NewBudget(bytes, reservations)
	if err != nil {
		t.Fatal(err)
	}
	return budget
}

func replayCommandForTest(
	operation kv.Operation,
	session byte,
	request uint64,
	key, value string,
) kv.Command {
	var id kv.SessionID
	id[15] = session
	return kv.Command{
		Operation:     operation,
		SessionID:     id,
		RequestNumber: request,
		Key:           []byte(key),
		Value:         []byte(value),
	}
}

func encodeReplayCommandForTest(t *testing.T, command kv.Command) []byte {
	t.Helper()
	size, rejection := kv.CommandEncodedSize(command)
	if rejection.Code != "" {
		t.Fatal(rejection.Code)
	}
	encoded := make([]byte, size)
	n, rejection, err := kv.EncodeCommand(encoded, command)
	if err != nil || rejection.Code != "" || n != size {
		t.Fatalf("size=%d rejection=%v error=%v", n, rejection, err)
	}
	return encoded
}

func assertStandaloneDuplicateResult(
	t *testing.T,
	state *kv.State,
	command kv.Command,
	want kv.Result,
) {
	t.Helper()
	decision, err := state.Evaluate(encodeReplayCommandForTest(t, command))
	if err != nil {
		t.Fatal(err)
	}
	defer decision.Close()
	if decision.Kind() != kv.DecisionDuplicate {
		t.Fatalf("decision kind=%d want duplicate", decision.Kind())
	}
	size, err := decision.ResultSize()
	if err != nil {
		t.Fatal(err)
	}
	encoded := make([]byte, size)
	if n, err := decision.CopyResult(encoded); err != nil || n != size {
		t.Fatalf("copied=%d error=%v", n, err)
	}
	got, err := kv.DecodeResultView(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if got.Operation != want.Operation || got.Found != want.Found ||
		got.Swapped != want.Swapped || got.Deleted != want.Deleted ||
		!bytes.Equal(got.Value, want.Value) {
		t.Fatalf("result=%+v want=%+v", got, want)
	}
}
