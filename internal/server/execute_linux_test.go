//go:build linux

package server

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"go-kvdb/internal/kv"
)

func TestExecuteStandaloneRestartAndExactRetries(t *testing.T) {
	path := t.TempDir()
	opts := DefaultStandaloneOptions()
	server, err := InitializeStandalone(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	putA := replayCommandForTest(kv.OpPut, 1, 1, "k", "A")
	oldGet := replayCommandForTest(kv.OpGet, 2, 1, "k", "")
	oldDelete := replayCommandForTest(kv.OpDelete, 3, 1, "k", "")
	putB := replayCommandForTest(kv.OpPut, 1, 2, "k", "B")
	getB := replayCommandForTest(kv.OpGet, 4, 1, "k", "")
	cas := replayCommandForTest(kv.OpCAS, 1, 3, "k", "C")
	cas.Expected = []byte("B")
	mismatch := replayCommandForTest(kv.OpCAS, 1, 4, "k", "D")
	mismatch.Expected = []byte("wrong")
	missing := replayCommandForTest(kv.OpGet, 5, 1, "absent", "")
	deleteMissing := replayCommandForTest(kv.OpDelete, 6, 1, "absent", "")

	executeCompleted(t, server, putA, kv.Result{Operation: kv.OpPut}).Close()
	retainedResponse := executeCompleted(t, server, oldGet, kv.Result{
		Operation: kv.OpGet, Found: true, Value: []byte("A"),
	})
	defer retainedResponse.Close()
	executeCompleted(t, server, oldDelete, kv.Result{
		Operation: kv.OpDelete, Deleted: true,
	}).Close()
	executeCompleted(t, server, putB, kv.Result{Operation: kv.OpPut}).Close()

	beforeRetries := serverDirectorySnapshot(t, path)
	executeCompleted(t, server, oldGet, kv.Result{
		Operation: kv.OpGet, Found: true, Value: []byte("A"),
	}).Close()
	executeCompleted(t, server, oldDelete, kv.Result{
		Operation: kv.OpDelete, Deleted: true,
	}).Close()
	if !reflect.DeepEqual(beforeRetries, serverDirectorySnapshot(t, path)) {
		t.Fatal("exact retry changed WAL or metadata")
	}
	assertExecuteResult(t, retainedResponse, kv.Result{
		Operation: kv.OpGet, Found: true, Value: []byte("A"),
	})

	executeCompleted(t, server, getB, kv.Result{
		Operation: kv.OpGet, Found: true, Value: []byte("B"),
	}).Close()
	executeCompleted(t, server, cas, kv.Result{
		Operation: kv.OpCAS, Found: true, Swapped: true,
	}).Close()
	executeCompleted(t, server, mismatch, kv.Result{
		Operation: kv.OpCAS, Found: true,
	}).Close()
	executeCompleted(t, server, missing, kv.Result{Operation: kv.OpGet}).Close()
	executeCompleted(t, server, deleteMissing, kv.Result{Operation: kv.OpDelete}).Close()

	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	assertLifecycleBudgetEmpty(t, server)
	if retainedResponse.Kind() != 0 {
		t.Fatal("shutdown did not invalidate the outstanding response")
	}

	reopened, err := OpenStandalone(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	beforeRetries = serverDirectorySnapshot(t, path)
	for _, test := range []struct {
		command kv.Command
		result  kv.Result
	}{
		{oldGet, kv.Result{Operation: kv.OpGet, Found: true, Value: []byte("A")}},
		{oldDelete, kv.Result{Operation: kv.OpDelete, Deleted: true}},
		{getB, kv.Result{Operation: kv.OpGet, Found: true, Value: []byte("B")}},
		{mismatch, kv.Result{Operation: kv.OpCAS, Found: true}},
		{missing, kv.Result{Operation: kv.OpGet}},
		{deleteMissing, kv.Result{Operation: kv.OpDelete}},
	} {
		executeCompleted(t, reopened, test.command, test.result).Close()
	}
	if !reflect.DeepEqual(beforeRetries, serverDirectorySnapshot(t, path)) {
		t.Fatal("recovered exact retries changed persisted history")
	}
	current := replayCommandForTest(kv.OpGet, 1, 5, "k", "")
	executeCompleted(t, reopened, current, kv.Result{
		Operation: kv.OpGet, Found: true, Value: []byte("C"),
	}).Close()
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	assertLifecycleBudgetEmpty(t, reopened)
}

func TestExecuteWALCapacityPreservesRetainedRetries(t *testing.T) {
	path := t.TempDir()
	opts := DefaultStandaloneOptions()
	server, err := InitializeStandalone(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	put := replayCommandForTest(kv.OpPut, 1, 1, "k", "A")
	get := replayCommandForTest(kv.OpGet, 2, 1, "k", "")
	executeCompleted(t, server, put, kv.Result{Operation: kv.OpPut}).Close()
	executeCompleted(t, server, get, kv.Result{
		Operation: kv.OpGet, Found: true, Value: []byte("A"),
	}).Close()
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}

	before := serverDirectorySnapshot(t, path)
	var walBytes uint64
	for name, data := range before {
		if strings.HasSuffix(name, ".wal") {
			walBytes += uint64(len(data))
		}
	}
	opts.MaxWALBytes = walBytes
	reopened, err := OpenStandalone(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	next := replayCommandForTest(kv.OpPut, 1, 2, "k", "B")
	response, err := reopened.Execute(
		context.Background(), encodeReplayCommandForTest(t, next),
	)
	assertExecutionFailure(t, response, err, CodeUnavailable)
	executeCompleted(t, reopened, get, kv.Result{
		Operation: kv.OpGet, Found: true, Value: []byte("A"),
	}).Close()

	freshGet := replayCommandForTest(kv.OpGet, 3, 1, "k", "")
	response, err = reopened.Execute(
		context.Background(), encodeReplayCommandForTest(t, freshGet),
	)
	assertExecutionFailure(t, response, err, CodeUnavailable)
	if !reflect.DeepEqual(before, serverDirectorySnapshot(t, path)) {
		t.Fatal("capacity rejection or retained retry changed storage")
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	assertLifecycleBudgetEmpty(t, reopened)
}

func executeCompleted(
	t *testing.T,
	server *Standalone,
	command kv.Command,
	want kv.Result,
) *Response {
	t.Helper()
	response, err := server.Execute(
		context.Background(), encodeReplayCommandForTest(t, command),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(response.Close)
	assertExecuteResult(t, response, want)
	return response
}
