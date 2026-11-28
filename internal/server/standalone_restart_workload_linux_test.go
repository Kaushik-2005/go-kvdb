//go:build linux

package server

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"go-kvdb/internal/kv"
)

func TestStandaloneThousandsOfOperationsAcrossRestarts(t *testing.T) {
	const keyCount = 2048

	ctx := context.Background()
	path := t.TempDir()
	opts := DefaultStandaloneOptions()
	opts.SegmentTarget = 135280

	server, err := InitializeStandalone(ctx, path, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})

	model := make(map[string]string, keyCount)
	var request uint64

	runMutation := func(command kv.Command, want kv.Result) {
		t.Helper()
		request++
		command.RequestNumber = request
		executeCompleted(t, server, command, want).Close()
	}

	for i := 0; i < keyCount; i++ {
		key := fmt.Sprintf("key-%04d", i)
		value := fmt.Sprintf("original-%04d", i)
		runMutation(
			replayCommandForTest(kv.OpPut, 1, 0, key, value),
			kv.Result{Operation: kv.OpPut},
		)
		model[key] = value
	}

	// These sessions retain historical results while session 1 changes data.
	oldGet := replayCommandForTest(
		kv.OpGet, 2, 1, "key-0000", "",
	)
	executeCompleted(t, server, oldGet, kv.Result{
		Operation: kv.OpGet,
		Found:     true,
		Value:     []byte("original-0000"),
	}).Close()

	oldDelete := replayCommandForTest(
		kv.OpDelete, 3, 1, "key-0001", "",
	)
	executeCompleted(t, server, oldDelete, kv.Result{
		Operation: kv.OpDelete,
		Deleted:   true,
	}).Close()
	delete(model, "key-0001")

	runMutation(
		replayCommandForTest(
			kv.OpPut, 1, 0, "key-0001", "recreated",
		),
		kv.Result{Operation: kv.OpPut},
	)
	model["key-0001"] = "recreated"

	for i := 0; i < keyCount; i += 2 {
		key := fmt.Sprintf("key-%04d", i)
		value := fmt.Sprintf("replacement-%04d", i)
		command := replayCommandForTest(
			kv.OpCAS, 1, 0, key, value,
		)
		command.Expected = []byte(model[key])
		runMutation(command, kv.Result{
			Operation: kv.OpCAS,
			Found:     true,
			Swapped:   true,
		})
		model[key] = value
	}

	for i := 3; i < keyCount; i += 3 {
		key := fmt.Sprintf("key-%04d", i)
		runMutation(
			replayCommandForTest(kv.OpDelete, 1, 0, key, ""),
			kv.Result{Operation: kv.OpDelete, Deleted: true},
		)
		delete(model, key)
	}

	beforeRestart := serverDirectorySnapshot(t, path)
	segments := 0
	for name := range beforeRestart {
		if len(name) == 24 && name[20:] == ".wal" {
			segments++
		}
	}
	if segments < 2 {
		t.Fatal("workload did not exercise segment rotation")
	}

	closeServer := func() {
		t.Helper()
		if err := server.Close(); err != nil {
			t.Fatal(err)
		}
		assertLifecycleBudgetEmpty(t, server)
	}

	closeServer()

	var verificationRequest uint64
	for restart := 0; restart < 2; restart++ {
		server, err = OpenStandalone(ctx, path, opts)
		if err != nil {
			t.Fatalf("restart %d: %v", restart, err)
		}

		beforeRetries := serverDirectorySnapshot(t, path)

		executeCompleted(t, server, oldGet, kv.Result{
			Operation: kv.OpGet,
			Found:     true,
			Value:     []byte("original-0000"),
		}).Close()
		executeCompleted(t, server, oldDelete, kv.Result{
			Operation: kv.OpDelete,
			Deleted:   true,
		}).Close()

		if !reflect.DeepEqual(
			beforeRetries, serverDirectorySnapshot(t, path),
		) {
			t.Fatal("retained retries changed persisted files")
		}

		// Fresh logged reads verify every expected present or absent key.
		// In particular, retrying the historical DELETE must not remove
		// the recreated key.
		for i := 0; i < keyCount; i++ {
			key := fmt.Sprintf("key-%04d", i)
			value, found := model[key]
			verificationRequest++
			command := replayCommandForTest(
				kv.OpGet, 4, verificationRequest, key, "",
			)
			executeCompleted(t, server, command, kv.Result{
				Operation: kv.OpGet,
				Found:     found,
				Value:     []byte(value),
			}).Close()
		}

		closeServer()
	}
}
