package server

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage"
)

func TestStandaloneConcurrentCloseWaitsAndSharesResult(t *testing.T) {
	server := lifecycleServerForTest(t, DefaultStandaloneOptions())
	response := completedResponseForTest(t, server, "value")
	cause := errors.New("storage close failure")
	store := &lifecycleStoreForTest{
		close: func() error {
			if server.state != nil || server.responses != nil {
				t.Error("storage closed before state and response cleanup")
			}
			return cause
		},
	}
	server.persistence = store

	server.executionMu.Lock()
	locked := true
	defer func() {
		if locked {
			server.executionMu.Unlock()
		}
	}()

	const callers = 8
	results := make(chan error, callers)
	for range callers {
		go func() { results <- server.Close() }()
	}
	waitForStandaloneStopping(t, server)
	select {
	case err := <-results:
		t.Fatalf("shutdown bypassed execution ownership: %v", err)
	default:
	}

	server.executionMu.Unlock()
	locked = false

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	var first error
	for index := 0; index < callers; index++ {
		select {
		case err := <-results:
			if !errors.Is(err, cause) {
				t.Fatal(err)
			}
			if index == 0 {
				first = err
			} else if err != first {
				t.Fatal("concurrent Close callers received different results")
			}
		case <-timer.C:
			t.Fatal("concurrent shutdown did not finish")
		}
	}
	if store.closes != 1 || server.Close() != first {
		t.Fatal("shutdown cleanup or cached result was repeated")
	}
	if response.Kind() != 0 {
		t.Fatal("shutdown left a response live")
	}
	assertLifecycleBudgetEmpty(t, server)
}

func TestStandaloneResponseAccessDuringShutdown(t *testing.T) {
	server := lifecycleServerForTest(t, DefaultStandaloneOptions())
	response := completedResponseForTest(t, server, "value")
	const workers = 16
	var group sync.WaitGroup
	start := make(chan struct{})
	failures := make(chan error, workers)
	for index := 0; index < workers; index++ {
		group.Add(1)
		go func(index int) {
			defer group.Done()
			<-start
			dst := make([]byte, 64)
			for range 100 {
				_ = response.Kind()
				_, _ = response.Rejection()
				if _, err := response.ResultSize(); err != nil &&
					!errors.Is(err, ErrResponseClosed) {
					failures <- err
					return
				}
				if _, err := response.CopyResult(dst); err != nil &&
					!errors.Is(err, ErrResponseClosed) {
					failures <- err
					return
				}
			}
			if index%2 == 0 {
				response.Close()
			}
		}(index)
	}
	close(start)
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	group.Wait()
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	assertLifecycleBudgetEmpty(t, server)
}

func TestStandaloneConstructorFailureCleansPreparation(t *testing.T) {
	cause := errors.New("initialization boundary failure")
	var captured *resource.Budget
	server, err := initializeStandaloneWith(
		context.Background(), "unused", DefaultStandaloneOptions(),
		func(
			_ context.Context,
			_ string,
			opts storage.Options,
		) (*storage.Storage, error) {
			captured = opts.Budget
			return nil, cause
		},
	)
	if server != nil || !errors.Is(err, cause) || captured == nil {
		t.Fatalf("server=%v error=%v", server, err)
	}
	if captured.UsedBytes() != 0 || captured.Outstanding() != 0 {
		t.Fatal("failed construction retained owned buffers")
	}

	called := false
	server, err = initializeStandaloneWith(
		nil, "unused", DefaultStandaloneOptions(),
		func(context.Context, string, storage.Options) (*storage.Storage, error) {
			called = true
			return nil, cause
		},
	)
	if server != nil || !errors.Is(err, ErrInvalidStandaloneOptions) || called {
		t.Fatalf("server=%v called=%v error=%v", server, called, err)
	}
}

func TestStandaloneNilAndZeroClose(t *testing.T) {
	for _, server := range []*Standalone{nil, new(Standalone)} {
		if err := server.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func lifecycleServerForTest(
	t *testing.T,
	opts StandaloneOptions,
) *Standalone {
	t.Helper()
	server, err := newStandalonePreparation(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	server.state, err = newStandaloneReplayState(1, server.budget)
	if err != nil {
		t.Fatal(err)
	}
	server.phase = standaloneReady
	t.Cleanup(func() {
		// Tests injecting cleanup errors assert those errors explicitly.
		_ = server.Close()
		assertLifecycleBudgetEmpty(t, server)
	})
	return server
}

func assertLifecycleBudgetEmpty(t *testing.T, server *Standalone) {
	t.Helper()
	if server.budget.UsedBytes() != 0 || server.budget.Outstanding() != 0 {
		t.Fatal("server cleanup leaked owned-buffer accounting")
	}
}

func waitForStandaloneStopping(t *testing.T, server *Standalone) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		// TryLock lets a broken lock-order implementation fail within the
		// deadline instead of blocking this test on lifecycleMu.
		if server.lifecycleMu.TryLock() {
			phase := server.phase
			server.lifecycleMu.Unlock()
			if phase == standaloneStopping {
				return
			}
		}
		select {
		case <-deadline.C:
			t.Fatal("shutdown did not enter stopping without holding lifecycleMu")
		case <-ticker.C:
		}
	}
}

type lifecycleStoreForTest struct {
	close  func() error
	closes int
}

func (s *lifecycleStoreForTest) AppendAndSync([]byte) (uint64, error) {
	return 0, ErrStandaloneInvariant
}

func (s *lifecycleStoreForTest) Close() error {
	s.closes++
	if s.close != nil {
		return s.close()
	}
	return nil
}
