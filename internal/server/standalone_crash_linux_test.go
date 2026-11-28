//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"go-kvdb/internal/kv"
)

const (
	serverCrashHelperEnv = "GOKVDB_SERVER_SYNC_CRASH_HELPER"
	serverCrashExitCode  = 79
	serverCrashMarker    = "GOKVDB_SERVER_SYNC_CRASH_REACHED"
)

func TestStandaloneCrashAfterSyncBeforeApply(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir()
	opts := DefaultStandaloneOptions()

	server, err := InitializeStandalone(ctx, path, opts)
	if err != nil {
		t.Fatal(err)
	}

	initial := replayCommandForTest(
		kv.OpPut, 1, 1, "key", "before",
	)
	executeCompleted(t, server, initial, kv.Result{
		Operation: kv.OpPut,
	}).Close()

	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	assertLifecycleBudgetEmpty(t, server)

	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	childCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	child := exec.CommandContext(
		childCtx,
		executable,
		"-test.run=^TestStandaloneSyncCrashHelper$",
		"-test.timeout=20s",
		"--",
		path,
	)
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, serverCrashHelperEnv+"=") {
			child.Env = append(child.Env, entry)
		}
	}
	child.Env = append(child.Env, serverCrashHelperEnv+"=1")

	output, err := child.CombinedOutput()
	if childCtx.Err() != nil {
		t.Fatalf("child timed out: %v\n%s", childCtx.Err(), output)
	}

	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) ||
		exitErr.ExitCode() != serverCrashExitCode {
		t.Fatalf("unexpected child exit: %v\n%s", err, output)
	}
	if !strings.Contains(string(output), serverCrashMarker) {
		t.Fatalf("child did not reach the crash boundary:\n%s", output)
	}

	// Opening also verifies that process termination released ownership.
	reopened, err := OpenStandalone(ctx, path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	beforeRetry := serverDirectorySnapshot(t, path)
	command := serverSyncCrashCommand()

	executeCompleted(t, reopened, command, kv.Result{
		Operation: kv.OpCAS,
		Found:     true,
		Swapped:   true,
	}).Close()

	if !reflect.DeepEqual(
		beforeRetry, serverDirectorySnapshot(t, path),
	) {
		t.Fatal("exact retry changed persisted history")
	}

	// The CAS was never applied in the child. Recovery must have applied it.
	get := replayCommandForTest(kv.OpGet, 2, 1, "key", "")
	executeCompleted(t, reopened, get, kv.Result{
		Operation: kv.OpGet,
		Found:     true,
		Value:     []byte("after"),
	}).Close()

	// Session 1 must also have advanced through recovered request 2.
	next := replayCommandForTest(kv.OpPut, 1, 3, "key", "next")
	executeCompleted(t, reopened, next, kv.Result{
		Operation: kv.OpPut,
	}).Close()

	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	assertLifecycleBudgetEmpty(t, reopened)
}

func TestStandaloneSyncCrashHelper(t *testing.T) {
	if os.Getenv(serverCrashHelperEnv) != "1" {
		t.Skip("subprocess helper")
	}

	separator := -1
	for i, argument := range os.Args {
		if argument == "--" {
			separator = i
			break
		}
	}
	if separator < 0 || len(os.Args[separator+1:]) != 1 {
		t.Fatal("expected one database path after --")
	}
	path := os.Args[separator+1]

	server, err := OpenStandalone(
		context.Background(),
		path,
		DefaultStandaloneOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	access := executionAccessForTest(server)
	access.apply = func(_ *kv.Prepared) error {
		// execute invokes this only after AppendAndSync succeeds.
		// Exit before applying the prepared operation or returning a response.
		if _, err := fmt.Fprintln(os.Stdout, serverCrashMarker); err != nil {
			t.Fatal(err)
		}
		os.Exit(serverCrashExitCode)
		return nil
	}

	response, err := server.execute(
		context.Background(),
		encodeReplayCommandForTest(t, serverSyncCrashCommand()),
		access,
	)
	if response != nil {
		response.Close()
	}
	t.Fatalf("execution returned instead of terminating: %v", err)
}

func serverSyncCrashCommand() kv.Command {
	command := replayCommandForTest(
		kv.OpCAS, 1, 2, "key", "after",
	)
	command.Expected = []byte("before")
	return command
}
