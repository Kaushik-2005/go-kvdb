package server

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/resource"
)

func TestResponseCopyOwnershipAndClosure(t *testing.T) {
	server := lifecycleServerForTest(t, DefaultStandaloneOptions())
	response := completedResponseForTest(t, server, "abc")
	if response.Kind() != ResponseCompleted {
		t.Fatal("wrong response kind")
	}
	size, err := response.ResultSize()
	if err != nil {
		t.Fatal(err)
	}

	short := bytes.Repeat([]byte{0xaa}, size-1)
	before := append([]byte(nil), short...)
	if n, err := response.CopyResult(short); n != 0 ||
		!errors.Is(err, io.ErrShortBuffer) || !bytes.Equal(short, before) {
		t.Fatalf("short copy=%d error=%v", n, err)
	}

	dst := bytes.Repeat([]byte{0xaa}, size+5)
	if n, err := response.CopyResult(dst); n != size || err != nil {
		t.Fatalf("copy=%d error=%v", n, err)
	}
	if !bytes.Equal(dst[size:], bytes.Repeat([]byte{0xaa}, 5)) {
		t.Fatal("result copy changed the unused suffix")
	}
	original := append([]byte(nil), dst[:size]...)
	clear(dst)
	if _, err := response.CopyResult(dst); err != nil ||
		!bytes.Equal(dst[:size], original) {
		t.Fatal("caller mutation changed owned response bytes")
	}

	response.Close()
	response.Close()
	if response.Kind() != 0 {
		t.Fatal("closed response retained a live kind")
	}
	if _, ok := response.Rejection(); ok {
		t.Fatal("closed response exposed a rejection")
	}
	if _, err := response.ResultSize(); !errors.Is(err, ErrResponseClosed) {
		t.Fatal(err)
	}
	if _, err := response.CopyResult(dst); !errors.Is(err, ErrResponseClosed) {
		t.Fatal(err)
	}
}

func TestResponseCapacityAndSlotReuse(t *testing.T) {
	opts := DefaultStandaloneOptions()
	opts.MaxOutstandingResponses = 2
	server := lifecycleServerForTest(t, opts)
	first := completedResponseForTest(t, server, "one")
	rejected := rejectedResponseForTest(t, server)

	server.executionMu.Lock()
	used, count := server.budget.UsedBytes(), server.budget.Outstanding()
	third, err := server.allocateResponseLocked(
		ResponseRejected, kv.Rejection{Code: kv.CodeInvalidArgument}, 0,
	)
	unchanged := server.budget.UsedBytes() == used &&
		server.budget.Outstanding() == count
	server.executionMu.Unlock()
	if third != nil || !errors.Is(err, ErrResponseCapacity) || !unchanged {
		t.Fatalf("response=%v unchanged=%v error=%v", third, unchanged, err)
	}

	if rejection, ok := rejected.Rejection(); !ok ||
		rejection.Code != kv.CodeInvalidArgument {
		t.Fatal("missing rejection")
	}
	if _, err := rejected.ResultSize(); !errors.Is(err, ErrNoResult) {
		t.Fatal(err)
	}
	if _, err := rejected.CopyResult(nil); !errors.Is(err, ErrNoResult) {
		t.Fatal(err)
	}

	first.Close()
	replacement := completedResponseForTest(t, server, "replacement")
	first.Close()
	if replacement.Kind() != ResponseCompleted {
		t.Fatal("closing an old response invalidated a reused slot")
	}
}

func TestResponseAllocationFailureDoesNotConsumeSlot(t *testing.T) {
	opts := DefaultStandaloneOptions()
	opts.MaxOwnedBytes = 1
	opts.MaxReservations = 1
	opts.MaxOutstandingResponses = 1
	server := lifecycleServerForTest(t, opts)

	server.executionMu.Lock()
	response, err := server.allocateResponseLocked(
		ResponseCompleted, kv.Rejection{}, kv.ResultPrefixSize,
	)
	server.executionMu.Unlock()
	if response != nil || !errors.Is(err, resource.ErrExhausted) {
		t.Fatalf("response=%v error=%v", response, err)
	}
	rejected := rejectedResponseForTest(t, server)
	rejected.Close()
	assertLifecycleBudgetEmpty(t, server)
}

func TestResponseNilAndZeroValues(t *testing.T) {
	for _, response := range []*Response{nil, new(Response)} {
		if response.Kind() != 0 {
			t.Fatal("invalid response kind")
		}
		if _, err := response.ResultSize(); !errors.Is(err, ErrResponseClosed) {
			t.Fatal(err)
		}
		if _, err := response.CopyResult(nil); !errors.Is(err, ErrResponseClosed) {
			t.Fatal(err)
		}
		response.Close()
	}
}

func completedResponseForTest(
	t *testing.T,
	server *Standalone,
	value string,
) *Response {
	t.Helper()
	server.executionMu.Lock()
	defer server.executionMu.Unlock()
	result := kv.Result{
		Operation: kv.OpGet,
		Found:     true,
		Value:     []byte(value),
	}
	size, err := kv.ResultEncodedSize(result)
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.allocateResponseLocked(
		ResponseCompleted, kv.Rejection{}, size,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := kv.EncodeResult(response.data, result); err != nil {
		t.Fatal(err)
	}
	if err := server.publishResponseLocked(response); err != nil {
		t.Fatal(err)
	}
	return response
}

func rejectedResponseForTest(t *testing.T, server *Standalone) *Response {
	t.Helper()
	server.executionMu.Lock()
	defer server.executionMu.Unlock()
	response, err := server.allocateResponseLocked(
		ResponseRejected, kv.Rejection{Code: kv.CodeInvalidArgument}, 0,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.publishResponseLocked(response); err != nil {
		t.Fatal(err)
	}
	return response
}
