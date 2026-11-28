package server

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/resource"
)

func TestExecutePersistenceBeforeApplyAndResponse(t *testing.T) {
	opts := DefaultStandaloneOptions()
	opts.MaxOwnedBytes = 1 << 20
	server, store := executionServerForTest(t, opts)
	command := replayCommandForTest(kv.OpPut, 1, 1, "k", "v")
	encoded := encodeReplayCommandForTest(t, command)
	access := executionAccessForTest(server)
	var events []string
	var occupied *resource.Reservation
	defer func() { occupied.Release() }()

	access.evaluate = func(src []byte) (*kv.Decision, error) {
		events = append(events, "evaluate")
		return server.state.Evaluate(src)
	}
	store.append = func(src []byte) (uint64, error) {
		events = append(events, "append-and-sync")
		if !bytes.Equal(src, encoded) {
			t.Fatal("persistence received different canonical command bytes")
		}
		if decision, err := server.state.Evaluate(src); decision != nil ||
			!errors.Is(err, kv.ErrInvariantViolation) {
			if decision != nil {
				decision.Close()
			}
			t.Fatal("prepared operation was applied before persistence")
		}
		// Occupy remaining capacity: post-sync work must use prepared buffers.
		var err error
		occupied, err = server.budget.Acquire(
			opts.MaxOwnedBytes - server.budget.UsedBytes(),
		)
		if err != nil {
			t.Fatal(err)
		}
		return 1, nil
	}
	access.apply = func(prepared *kv.Prepared) error {
		events = append(events, "apply")
		return server.state.Apply(prepared)
	}
	access.copyResult = func(decision *kv.Decision, dst []byte) (int, error) {
		events = append(events, "copy-result")
		return decision.CopyResult(dst)
	}

	response, err := server.execute(context.Background(), encoded, access)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Close()
	occupied.Release()
	occupied = nil
	if !reflect.DeepEqual(events, []string{
		"evaluate", "append-and-sync", "apply", "copy-result",
	}) {
		t.Fatalf("execution ordering=%v", events)
	}
	assertExecuteResult(t, response, kv.Result{Operation: kv.OpPut})

	clear(encoded)
	retry, err := server.Execute(
		context.Background(), encodeReplayCommandForTest(t, command),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer retry.Close()
	assertExecuteResult(t, retry, kv.Result{Operation: kv.OpPut})
	if store.calls != 1 {
		t.Fatal("exact retry appended another record")
	}
}

func TestExecuteRejectionsAndResponseCapacityDoNotAppend(t *testing.T) {
	opts := DefaultStandaloneOptions()
	opts.MaxOutstandingResponses = 1
	server, store := executionServerForTest(t, opts)

	rejected, err := server.Execute(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	rejection, ok := rejected.Rejection()
	if !ok || rejection.Code != kv.CodeInvalidArgument {
		t.Fatal("malformed command did not return its deterministic rejection")
	}
	command := encodeReplayCommandForTest(
		t, replayCommandForTest(kv.OpPut, 1, 1, "k", "v"),
	)
	response, err := server.Execute(context.Background(), command)
	assertExecutionFailure(t, response, err, CodeOverloaded)
	if store.calls != 0 {
		t.Fatal("response-capacity rejection appended a command")
	}
	rejected.Close()

	response, err = server.Execute(context.Background(), command)
	if err != nil {
		t.Fatal(err)
	}
	response.Close()

	oversized, err := server.Execute(
		context.Background(), make([]byte, kv.MaxCommandSize+1),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer oversized.Close()
	if rejection, ok := oversized.Rejection(); !ok ||
		rejection.Code != kv.CodeCommandTooLarge {
		t.Fatal("oversized command lost deterministic rejection precedence")
	}
	if store.calls != 1 {
		t.Fatal("deterministic rejection changed WAL call count")
	}
}

func TestExecutePartialReservationFailuresRemainHealthy(t *testing.T) {
	for _, limits := range []struct {
		name         string
		bytes, count uint64
	}{
		{"response bytes", 60, 256},
		{"persistence bytes", 68, 256},
		{"response reservation", 1 << 20, 5},
		{"persistence reservation", 1 << 20, 6},
	} {
		t.Run(limits.name, func(t *testing.T) {
			opts := DefaultStandaloneOptions()
			opts.MaxOwnedBytes = limits.bytes
			opts.MaxReservations = limits.count
			server, store := executionServerForTest(t, opts)
			command := encodeReplayCommandForTest(
				t, replayCommandForTest(kv.OpPut, 1, 1, "k", "v"),
			)
			response, err := server.Execute(context.Background(), command)
			assertExecutionFailure(t, response, err, CodeOverloaded)
			if !errors.Is(err, resource.ErrExhausted) || store.calls != 0 {
				t.Fatalf("persistence calls=%d error=%v", store.calls, err)
			}
			assertLifecycleBudgetEmpty(t, server)
			for _, registered := range server.responses {
				if registered != nil {
					t.Fatal("failed preparation retained a response slot")
				}
			}
			rejected, err := server.Execute(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			rejected.Close()
		})
	}
}

func TestExecuteCancellationBeforeSubmissionAndAfterSync(t *testing.T) {
	t.Run("before admission", func(t *testing.T) {
		server, store := executionServerForTest(t, DefaultStandaloneOptions())
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		response, err := server.Execute(ctx, nil)
		assertExecutionFailure(t, response, err, CodeUnavailable)
		if !errors.Is(err, context.Canceled) || store.calls != 0 {
			t.Fatal(err)
		}
	})

	t.Run("after command copy", func(t *testing.T) {
		server, store := executionServerForTest(t, DefaultStandaloneOptions())
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		access := executionAccessForTest(server)
		access.copyCommand = func(
			prepared *kv.Prepared,
			dst []byte,
		) (int, error) {
			n, err := prepared.CopyCommand(dst)
			cancel()
			return n, err
		}
		command := encodeReplayCommandForTest(
			t, replayCommandForTest(kv.OpPut, 1, 1, "k", "v"),
		)
		response, err := server.execute(ctx, command, access)
		assertExecutionFailure(t, response, err, CodeUnavailable)
		if !errors.Is(err, context.Canceled) || store.calls != 0 {
			t.Fatal(err)
		}
		assertLifecycleBudgetEmpty(t, server)

		retry, err := server.Execute(context.Background(), command)
		if err != nil {
			t.Fatal(err)
		}
		retry.Close()
		if store.calls != 1 {
			t.Fatal("canceled preparation consumed the request")
		}
	})

	t.Run("after storage invocation", func(t *testing.T) {
		server, store := executionServerForTest(t, DefaultStandaloneOptions())
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		store.append = func([]byte) (uint64, error) {
			cancel()
			return 1, nil
		}
		command := encodeReplayCommandForTest(
			t, replayCommandForTest(kv.OpPut, 1, 1, "k", "v"),
		)
		response, err := server.Execute(ctx, command)
		if err != nil {
			t.Fatal(err)
		}
		response.Close()
		retry, err := server.Execute(context.Background(), command)
		if err != nil {
			t.Fatal(err)
		}
		retry.Close()
		if store.calls != 1 {
			t.Fatal("durable command was not applied after cancellation")
		}
	})
}

func TestExecuteBusyAdmissionAndShutdown(t *testing.T) {
	server, store := executionServerForTest(t, DefaultStandaloneOptions())
	old := completedResponseForTest(t, server, "old")
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	store.append = func([]byte) (uint64, error) {
		close(entered)
		<-release
		return 1, nil
	}
	command := encodeReplayCommandForTest(
		t, replayCommandForTest(kv.OpPut, 1, 1, "k", "v"),
	)
	type result struct {
		response *Response
		err      error
	}
	first := make(chan result, 1)
	applied := make(chan struct{})
	access := executionAccessForTest(server)
	access.apply = func(prepared *kv.Prepared) error {
		err := server.state.Apply(prepared)
		if err == nil {
			close(applied)
		}
		return err
	}
	go func() {
		response, err := server.execute(context.Background(), command, access)
		first <- result{response, err}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first execution did not reach storage")
	}

	busy := make(chan result, 1)
	go func() {
		response, err := server.Execute(context.Background(), command)
		busy <- result{response, err}
	}()
	select {
	case got := <-busy:
		assertExecutionFailure(t, got.response, got.err, CodeOverloaded)
	case <-time.After(5 * time.Second):
		t.Fatal("busy execution queued instead of rejecting admission")
	}

	responseClosed := make(chan struct{})
	go func() {
		old.Close()
		close(responseClosed)
	}()
	shutdown := make(chan error, 1)
	go func() { shutdown <- server.Close() }()
	waitForStandaloneStopping(t, server)

	response, err := server.Execute(context.Background(), command)
	assertExecutionFailure(t, response, err, CodeUnavailable)
	unblock()
	select {
	case got := <-first:
		if got.err != nil || got.response == nil {
			t.Fatalf("admitted execution failed: %v", got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("admitted execution did not finish")
	}
	select {
	case err := <-shutdown:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not finish")
	}
	select {
	case <-responseClosed:
	case <-time.After(5 * time.Second):
		t.Fatal("response cleanup remained blocked")
	}
	select {
	case <-applied:
	default:
		t.Fatal("shutdown prevented application of the durable command")
	}
	if store.calls != 1 || store.closes != 1 || old.Kind() != 0 {
		t.Fatal("shutdown repeated persistence or left a response live")
	}
	assertLifecycleBudgetEmpty(t, server)
}

func executionServerForTest(
	t *testing.T,
	opts StandaloneOptions,
) (*Standalone, *executionStoreForTest) {
	t.Helper()
	server := lifecycleServerForTest(t, opts)
	store := &executionStoreForTest{}
	server.persistence = store
	return server, store
}

type executionStoreForTest struct {
	append func([]byte) (uint64, error)
	calls  int
	closes int
}

func (s *executionStoreForTest) AppendAndSync(command []byte) (uint64, error) {
	s.calls++
	if s.append != nil {
		return s.append(command)
	}
	return uint64(s.calls), nil
}

func (s *executionStoreForTest) Close() error {
	s.closes++
	return nil
}

func executionAccessForTest(server *Standalone) *executionAccess {
	return &executionAccess{
		evaluate:    server.state.Evaluate,
		apply:       server.state.Apply,
		copyCommand: (*kv.Prepared).CopyCommand,
		copyResult:  (*kv.Decision).CopyResult,
	}
}

func assertExecutionFailure(
	t *testing.T,
	response *Response,
	err error,
	code OperationalCode,
) {
	t.Helper()
	var failure *ExecutionError
	if response != nil || !errors.As(err, &failure) ||
		failure.Code != code || failure.Err == nil {
		t.Fatalf("response=%v error=%v want=%s", response, err, code)
	}
}

func assertExecuteResult(t *testing.T, response *Response, want kv.Result) {
	t.Helper()
	if response == nil || response.Kind() != ResponseCompleted {
		t.Fatal("expected completed response")
	}
	size, err := response.ResultSize()
	if err != nil {
		t.Fatal(err)
	}
	encoded := make([]byte, size)
	if n, err := response.CopyResult(encoded); err != nil || n != size {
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
