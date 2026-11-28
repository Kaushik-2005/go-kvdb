package server

import (
	"context"
	"errors"
	"io"
	"testing"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/storage"
)

func TestExecuteStorageFailureClassification(t *testing.T) {
	cause := errors.New("storage failure")
	tests := []struct {
		name    string
		index   uint64
		err     error
		code    OperationalCode
		healthy bool
	}{
		{
			"healthy capacity rejection", 0,
			&storage.AppendError{StorageUsable: true, Err: cause},
			CodeUnavailable, true,
		},
		{
			"failed before append", 0,
			&storage.AppendError{Err: cause},
			CodeUnavailable, false,
		},
		{
			"uncertain persistence", 0,
			&storage.AppendError{MayHavePersisted: true, Err: cause},
			CodeOutcomeUnknown, false,
		},
		{
			"prohibited dimensions", 0,
			&storage.AppendError{
				MayHavePersisted: true, StorageUsable: true, Err: cause,
			},
			CodeOutcomeUnknown, false,
		},
		{
			"invalid prepared envelope", 0,
			&storage.AppendError{
				StorageUsable: true, Err: storage.ErrStorageInvariant,
			},
			CodeUnavailable, false,
		},
		{
			"missing cause", 0,
			&storage.AppendError{StorageUsable: true},
			CodeOutcomeUnknown, false,
		},
		{"unclassified failure", 0, cause, CodeOutcomeUnknown, false},
		{"nonzero failure index", 7, cause, CodeOutcomeUnknown, false},
		{"zero success index", 0, nil, CodeOutcomeUnknown, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server, store := executionServerForTest(t, DefaultStandaloneOptions())
			first := replayCommandForTest(kv.OpPut, 1, 1, "k", "A")
			original, err := server.Execute(
				context.Background(), encodeReplayCommandForTest(t, first),
			)
			if err != nil {
				t.Fatal(err)
			}
			defer original.Close()

			store.append = func([]byte) (uint64, error) {
				return test.index, test.err
			}
			next := replayCommandForTest(kv.OpPut, 1, 2, "k", "B")
			response, err := server.Execute(
				context.Background(), encodeReplayCommandForTest(t, next),
			)
			assertExecutionFailure(t, response, err, test.code)

			assertExecuteResult(t, original, kv.Result{Operation: kv.OpPut})
			retry, retryErr := server.Execute(
				context.Background(), encodeReplayCommandForTest(t, first),
			)
			if test.healthy {
				if retryErr != nil {
					t.Fatal(retryErr)
				}
				retry.Close()
			} else {
				assertExecutionFailure(t, retry, retryErr, CodeUnavailable)
			}
			if store.calls != 2 {
				t.Fatal("retry used persistence after a rejection or failure")
			}
		})
	}
}

func TestExecutePostDurabilityFailuresFailClosed(t *testing.T) {
	cause := errors.New("post-durability failure")
	for _, mode := range []string{
		"apply before mutation",
		"apply after mutation",
		"result copy error",
		"short result copy",
		"invalid result encoding",
	} {
		t.Run(mode, func(t *testing.T) {
			server, store := executionServerForTest(t, DefaultStandaloneOptions())
			access := executionAccessForTest(server)
			switch mode {
			case "apply before mutation":
				access.apply = func(*kv.Prepared) error { return cause }
			case "apply after mutation":
				access.apply = func(prepared *kv.Prepared) error {
					return errors.Join(server.state.Apply(prepared), cause)
				}
			case "result copy error":
				access.copyResult = func(*kv.Decision, []byte) (int, error) {
					return 0, cause
				}
			case "short result copy":
				access.copyResult = func(_ *kv.Decision, dst []byte) (int, error) {
					return len(dst) - 1, nil
				}
			case "invalid result encoding":
				access.copyResult = func(
					decision *kv.Decision,
					dst []byte,
				) (int, error) {
					n, err := decision.CopyResult(dst)
					if n > 0 {
						dst[0] = 0
					}
					return n, err
				}
			}
			command := encodeReplayCommandForTest(
				t, replayCommandForTest(kv.OpPut, 1, 1, "k", "v"),
			)
			response, err := server.execute(context.Background(), command, access)
			assertExecutionFailure(t, response, err, CodeOutcomeUnknown)
			if store.calls != 1 {
				t.Fatal("operation did not reach the persistence boundary")
			}
			retry, err := server.Execute(context.Background(), command)
			assertExecutionFailure(t, retry, err, CodeUnavailable)
			if store.calls != 1 {
				t.Fatal("failed server performed another append")
			}
			if err := server.Close(); err != nil {
				t.Fatal(err)
			}
			assertLifecycleBudgetEmpty(t, server)
		})
	}
}

func TestExecuteCopyCommandInvariantFailsBeforeAppend(t *testing.T) {
	server, store := executionServerForTest(t, DefaultStandaloneOptions())
	access := executionAccessForTest(server)
	access.copyCommand = func(*kv.Prepared, []byte) (int, error) {
		return 0, io.ErrShortBuffer
	}
	command := encodeReplayCommandForTest(
		t, replayCommandForTest(kv.OpPut, 1, 1, "k", "v"),
	)
	response, err := server.execute(context.Background(), command, access)
	assertExecutionFailure(t, response, err, CodeUnavailable)
	if store.calls != 0 {
		t.Fatal("command-copy invariant failure reached storage")
	}
}

func TestExecuteCancellationDoesNotMaskUncertainPersistence(t *testing.T) {
	server, store := executionServerForTest(t, DefaultStandaloneOptions())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cause := errors.New("synchronization failure")
	store.append = func([]byte) (uint64, error) {
		cancel()
		return 0, &storage.AppendError{MayHavePersisted: true, Err: cause}
	}
	response, err := server.Execute(
		ctx,
		encodeReplayCommandForTest(
			t, replayCommandForTest(kv.OpPut, 1, 1, "k", "v"),
		),
	)
	assertExecutionFailure(t, response, err, CodeOutcomeUnknown)
	if !errors.Is(err, cause) {
		t.Fatal("persistence diagnostics were replaced by cancellation")
	}
}

func TestExecuteInvalidAdmissionAndRevisionExhaustion(t *testing.T) {
	for _, server := range []*Standalone{nil, new(Standalone)} {
		response, err := server.Execute(context.Background(), nil)
		assertExecutionFailure(t, response, err, CodeUnavailable)
	}
	server, store := executionServerForTest(t, DefaultStandaloneOptions())
	response, err := server.Execute(nil, nil)
	assertExecutionFailure(t, response, err, CodeUnavailable)
	if !errors.Is(err, ErrInvalidExecutionContext) {
		t.Fatal(err)
	}

	access := executionAccessForTest(server)
	access.evaluate = func([]byte) (*kv.Decision, error) {
		return nil, kv.ErrRevisionExhausted
	}
	response, err = server.execute(context.Background(), nil, access)
	assertExecutionFailure(t, response, err, CodeUnavailable)
	if !errors.Is(err, kv.ErrRevisionExhausted) || store.calls != 0 {
		t.Fatal(err)
	}

	rejected, err := server.Execute(context.Background(), nil)
	if err != nil {
		t.Fatal("revision exhaustion unnecessarily disabled the server")
	}
	rejected.Close()
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	response, err = server.Execute(context.Background(), nil)
	assertExecutionFailure(t, response, err, CodeUnavailable)
}
