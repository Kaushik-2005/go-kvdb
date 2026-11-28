//go:build linux

package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage"
)

func TestStandaloneInitializeAndOpen(t *testing.T) {
	path := t.TempDir()
	opts := DefaultStandaloneOptions()
	server, err := InitializeStandalone(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	if server.phase != standaloneReady || server.state == nil ||
		server.persistence == nil || len(server.responses) != 16 {
		t.Fatal("initialization returned incomplete server ownership")
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	assertLifecycleBudgetEmpty(t, server)
	before := serverDirectorySnapshot(t, path)

	reopened, err := OpenStandalone(context.Background(), path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if !reflect.DeepEqual(before, serverDirectorySnapshot(t, path)) {
		t.Fatal("opening a clean database changed file contents")
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	assertLifecycleBudgetEmpty(t, reopened)
	assertServerStorageUnlocked(t, path)
}

func TestStandaloneOpenActivatesRecoveredResults(t *testing.T) {
	put := replayCommandForTest(kv.OpPut, 1, 1, "key", "A")
	get := replayCommandForTest(kv.OpGet, 2, 1, "key", "")
	remove := replayCommandForTest(kv.OpDelete, 3, 1, "key", "")
	recreate := replayCommandForTest(kv.OpPut, 1, 2, "key", "B")
	current := replayCommandForTest(kv.OpGet, 4, 1, "key", "")
	path := seedServerStorage(t, []kv.Command{put, get, remove, recreate, current}, nil)
	before := serverDirectorySnapshot(t, path)

	server, err := OpenStandalone(
		context.Background(), path, DefaultStandaloneOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	func() {
		server.executionMu.Lock()
		defer server.executionMu.Unlock()
		assertStandaloneDuplicateResult(t, server.state, get, kv.Result{
			Operation: kv.OpGet, Found: true, Value: []byte("A"),
		})
		assertStandaloneDuplicateResult(t, server.state, remove, kv.Result{
			Operation: kv.OpDelete, Deleted: true,
		})
		assertStandaloneDuplicateResult(t, server.state, current, kv.Result{
			Operation: kv.OpGet, Found: true, Value: []byte("B"),
		})
	}()
	if !reflect.DeepEqual(before, serverDirectorySnapshot(t, path)) {
		t.Fatal("private replay or duplicate inspection appended storage")
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	assertLifecycleBudgetEmpty(t, server)
}

func TestStandaloneFailedOpenDiscardsPrivateStateWithoutRepair(t *testing.T) {
	for _, mode := range []string{
		"duplicate", "malformed", "temporary artifact", "finish budget",
	} {
		t.Run(mode, func(t *testing.T) {
			command := replayCommandForTest(kv.OpPut, 1, 1, "k", "v")
			history := []kv.Command{command}
			var raw []byte
			if mode == "duplicate" {
				history = append(history, command)
			}
			if mode == "malformed" {
				raw = make([]byte, 41)
			}
			path := seedServerStorage(t, history, raw)
			opts := DefaultStandaloneOptions()
			want := ErrInvalidStandaloneHistory
			if mode == "temporary artifact" {
				identity, err := os.ReadFile(filepath.Join(path, "IDENTITY"))
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(
					filepath.Join(path, ".identity-"+strings.Repeat("0", 32)+".tmp"),
					identity, 0600,
				); err != nil {
					t.Fatal(err)
				}
				appendServerTestTail(t, path)
				want = storage.ErrInvalidTemporaryArtifact
			}
			if mode == "finish budget" {
				// The one-command private state plus scanner fits. The
				// subsequent writer's record and prefix buffers do not.
				opts.MaxOwnedBytes = 135300
				appendServerTestTail(t, path)
				want = resource.ErrExhausted
			}
			before := serverDirectorySnapshot(t, path)
			var captured *resource.Budget
			server, err := openStandaloneWith(
				context.Background(), path, opts,
				func(
					ctx context.Context,
					path string,
					options storage.Options,
				) (*storage.Recovery, error) {
					captured = options.Budget
					return storage.BeginStandaloneRecovery(ctx, path, options)
				},
			)
			if server != nil || !errors.Is(err, want) {
				t.Fatalf("server=%v error=%v", server, err)
			}
			if captured == nil || captured.UsedBytes() != 0 ||
				captured.Outstanding() != 0 {
				t.Fatal("failed opening leaked private-state ownership")
			}
			if !reflect.DeepEqual(before, serverDirectorySnapshot(t, path)) {
				t.Fatal("failed validation or resource preflight repaired artifacts")
			}
			assertServerStorageUnlocked(t, path)
		})
	}
}

func TestStandaloneCancellationAfterInitializationClosesStorage(t *testing.T) {
	path := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var captured *resource.Budget
	server, err := initializeStandaloneWith(
		ctx, path, DefaultStandaloneOptions(),
		func(
			ctx context.Context,
			path string,
			opts storage.Options,
		) (*storage.Storage, error) {
			captured = opts.Budget
			opened, err := storage.InitializeStandalone(ctx, path, opts)
			cancel()
			return opened, err
		},
	)
	if server != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("server=%v error=%v", server, err)
	}
	if captured == nil || captured.UsedBytes() != 0 ||
		captured.Outstanding() != 0 {
		t.Fatal("canceled activation leaked storage resources")
	}
	if len(serverDirectorySnapshot(t, path)) != 4 {
		t.Fatal("canceled activation rolled back completed initialization")
	}
	assertServerStorageUnlocked(t, path)
}

func seedServerStorage(
	t *testing.T,
	commands []kv.Command,
	raw []byte,
) string {
	t.Helper()
	path := t.TempDir()
	budget := replayBudgetForTest(t, 1<<20, 256)
	opened, err := storage.InitializeStandalone(
		context.Background(), path, storage.DefaultOptions(budget),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	for _, command := range commands {
		if _, err := opened.AppendAndSync(
			encodeReplayCommandForTest(t, command),
		); err != nil {
			t.Fatal(err)
		}
	}
	if raw != nil {
		if _, err := opened.AppendAndSync(raw); err != nil {
			t.Fatal(err)
		}
	}
	if err := opened.Close(); err != nil {
		t.Fatal(err)
	}
	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("storage fixture leaked owned buffers")
	}
	return path
}

func serverDirectorySnapshot(t *testing.T, path string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := make(map[string]string, len(entries))
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(path, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		snapshot[entry.Name()] = string(data)
	}
	return snapshot
}

func appendServerTestTail(t *testing.T, path string) {
	t.Helper()
	entries, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".wal") {
			file, err := os.OpenFile(
				filepath.Join(path, entry.Name()), os.O_WRONLY|os.O_APPEND, 0,
			)
			if err != nil {
				t.Fatal(err)
			}
			n, writeErr := file.Write([]byte{0})
			closeErr := file.Close()
			if err := errors.Join(writeErr, closeErr); err != nil || n != 1 {
				t.Fatalf("tail write=%d error=%v", n, err)
			}
			return
		}
	}
	t.Fatal("storage fixture has no segment")
}

func assertServerStorageUnlocked(t *testing.T, path string) {
	t.Helper()
	budget := replayBudgetForTest(t, 1<<20, 256)
	recovery, err := storage.BeginStandaloneRecovery(
		context.Background(), path, storage.DefaultOptions(budget),
	)
	if err != nil {
		t.Fatalf("cannot reacquire storage after server cleanup: %v", err)
	}
	if err := recovery.Close(); err != nil {
		t.Fatal(err)
	}
	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("ownership probe leaked accounting")
	}
}
