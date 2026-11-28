package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

func TestStateEntryCapacity(t *testing.T) {
	state, _ := stateForTest(t)
	key := make([]byte, 8)

	for index := 0; index < MaxEntries; index++ {
		binary.LittleEndian.PutUint64(key, uint64(index))
		command := stateCommandForTest(
			OpPut, 1, uint64(index+1), key,
		)
		runStateForTest(t, state, command)
	}

	extra := stateCommandForTest(
		OpPut, 1, MaxEntries+1, []byte("overflow"),
	)
	extra.Value = []byte("v")
	rejectStateForTest(t, state,
		encodeCommandForTest(t, extra), CodeResourceLimitExceeded)

	firstKey := make([]byte, 8)
	replacement := stateCommandForTest(OpPut, 2, 1, firstKey)
	replacement.Value = []byte("v")
	runStateForTest(t, state, replacement)

	if len(state.entries) != MaxEntries {
		t.Fatal("replacement increased entry count")
	}

	remove := stateCommandForTest(OpDelete, 2, 2, firstKey)
	result, _ := runStateForTest(t, state, remove)
	if !result.Deleted {
		t.Fatal("expected deletion to free an entry")
	}

	// The rejected request retained its original number and payload.
	runStateForTest(t, state, extra)
	if len(state.entries) != MaxEntries {
		t.Fatal("retry did not consume the freed entry")
	}
}

func TestStateByteCapacityAndSessionPrecedence(t *testing.T) {
	state, _ := stateForTest(t)

	key := make([]byte, 8)
	remaining := MaxKVBytes
	var number uint64
	var lastKey, lastValue []byte

	for remaining != 0 {
		if remaining < uint64(len(key)) {
			t.Fatal("test setup cannot fill remaining bytes")
		}

		binary.LittleEndian.PutUint64(key, number)
		valueSize := remaining - uint64(len(key))
		if valueSize > MaxValueSize {
			valueSize = MaxValueSize
		}

		number++
		command := stateCommandForTest(OpPut, 1, number, key)
		command.Value = bytes.Repeat([]byte("v"), int(valueSize))
		runStateForTest(t, state, command)

		lastKey = bytes.Clone(key)
		lastValue = bytes.Clone(command.Value)
		remaining -= uint64(len(key)) + valueSize
	}

	if state.usedBytes != MaxKVBytes {
		t.Fatal("test did not reach exact byte capacity")
	}

	extra := stateCommandForTest(OpPut, 1, number+1, []byte("extra"))
	extra.Value = []byte("x")
	rejectStateForTest(t, state,
		encodeCommandForTest(t, extra), CodeResourceLimitExceeded)

	for client := uint64(2); client <= MaxSessions; client++ {
		get := stateCommandForTest(OpGet, client, 1, []byte("missing"))
		runStateForTest(t, state, get)
	}

	newSession := stateCommandForTest(
		OpPut, MaxSessions+1, 1, []byte("extra"),
	)
	newSession.Value = []byte("x")
	rejectStateForTest(t, state,
		encodeCommandForTest(t, newSession), CodeSessionCapacityExceeded)

	newSession.RequestNumber = 2
	rejectStateForTest(t, state,
		encodeCommandForTest(t, newSession), CodeOutOfSequence)

	duplicate := stateCommandForTest(OpGet, 2, 1, []byte("missing"))
	if _, kind := runStateForTest(t, state, duplicate); kind != DecisionDuplicate {
		t.Fatal("full session table rejected an existing duplicate")
	}

	growingCAS := stateCommandForTest(OpCAS, 2, 2, lastKey)
	growingCAS.Expected = lastValue
	growingCAS.Value = bytes.Repeat([]byte("z"), MaxValueSize)
	rejectStateForTest(t, state,
		encodeCommandForTest(t, growingCAS), CodeResourceLimitExceeded)

	growingCAS.Expected = []byte("wrong")
	result, _ := runStateForTest(t, state, growingCAS)
	assertResultEqual(t, result, Result{
		Operation: OpCAS,
		Found:     true,
	})

	smaller := stateCommandForTest(OpPut, 2, 3, make([]byte, 8))
	smaller.Value = []byte("v")
	runStateForTest(t, state, smaller)

	runStateForTest(t, state, extra)
	expectedBytes := MaxKVBytes - uint64(MaxValueSize-1) +
		uint64(len(extra.Key)+len(extra.Value))
	if state.usedBytes != expectedBytes {
		t.Fatalf("bytes=%d, want %d", state.usedBytes, expectedBytes)
	}

	get := stateCommandForTest(OpGet, 3, 2, []byte("extra"))
	result, _ = runStateForTest(t, state, get)
	assertResultEqual(t, result, Result{
		Operation: OpGet,
		Found:     true,
		Value:     []byte("x"),
	})
}

func TestStateRevisionExhaustion(t *testing.T) {
	state, _ := stateForTest(t)
	get := stateCommandForTest(OpGet, 1, 1, []byte("k"))
	runStateForTest(t, state, get)

	// Exercise the otherwise impractically large counter boundary.
	state.revision = maxStateCounter - 1
	get.RequestNumber = 2
	runStateForTest(t, state, get)
	if state.revision != maxStateCounter {
		t.Fatal("revision did not reach its maximum")
	}

	if _, kind := runStateForTest(t, state, get); kind != DecisionDuplicate {
		t.Fatal("maximum revision blocked an exact duplicate")
	}

	gap := stateCommandForTest(OpGet, 2, 2, []byte("k"))
	rejectStateForTest(t, state,
		encodeCommandForTest(t, gap), CodeOutOfSequence)

	get.RequestNumber = 3
	decision, err := state.Evaluate(encodeCommandForTest(t, get))
	if decision != nil || !errors.Is(err, ErrRevisionExhausted) {
		t.Fatalf("decision=%p err=%v", decision, err)
	}
	if state.pending != nil || state.revision != maxStateCounter {
		t.Fatal("revision exhaustion changed state")
	}
}
