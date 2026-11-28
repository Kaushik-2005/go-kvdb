//go:build linux

package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"runtime"
	"testing"

	"go-kvdb/internal/kv"
)

func TestStandaloneResourcePeaks(t *testing.T) {
	const keyCount = 1008

	var baseline runtime.MemStats
	runtime.ReadMemStats(&baseline)
	t.Logf("runtime: go=%s platform=%s/%s GOMAXPROCS=%d",
		runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.GOMAXPROCS(0))
	t.Logf("heap baseline: HeapAlloc=%d HeapInuse=%d Sys=%d",
		baseline.HeapAlloc, baseline.HeapInuse, baseline.Sys)
	var maxSampledHeapAlloc uint64
	var maxSampledHeapInuse uint64

	ctx := context.Background()
	path := t.TempDir()
	opts := DefaultStandaloneOptions()
	server, err := InitializeStandalone(ctx, path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	// 1008 entries occupy 67,092,480 logical bytes, below the 64 MiB limit.
	oldValue := bytes.Repeat([]byte{'A'}, 65536)
	newValue := bytes.Repeat([]byte{'B'}, 65536)
	keyFor := func(index int) []byte {
		key := bytes.Repeat([]byte{'k'}, 1024)
		binary.LittleEndian.PutUint64(key[:8], uint64(index))
		return key
	}
	logUsage := func(label string, current *Standalone) {
		t.Helper()
		current.executionMu.Lock()
		used := current.budget.UsedBytes()
		outstanding := current.budget.Outstanding()
		peakBytes, peakReservations := current.budget.PeakUsage()
		current.executionMu.Unlock()

		// These process-wide checkpoint samples are not continuous peaks.
		// No forced GC is used; garbage awaiting collection remains included.
		var memory runtime.MemStats
		runtime.ReadMemStats(&memory)
		if memory.HeapAlloc > maxSampledHeapAlloc {
			maxSampledHeapAlloc = memory.HeapAlloc
		}
		if memory.HeapInuse > maxSampledHeapInuse {
			maxSampledHeapInuse = memory.HeapInuse
		}

		t.Logf("%s: live_bytes=%d live_reservations=%d "+
			"peak_bytes=%d peak_MiB=%.3f peak_reservations=%d",
			label, used, outstanding, peakBytes,
			float64(peakBytes)/(1<<20), peakReservations)
		t.Logf("%s heap: HeapAlloc=%d HeapInuse=%d Sys=%d "+
			"allocated_since_baseline=%d NumGC=%d "+
			"max_sampled_HeapAlloc=%d max_sampled_HeapInuse=%d",
			label, memory.HeapAlloc, memory.HeapInuse, memory.Sys,
			memory.TotalAlloc-baseline.TotalAlloc, memory.NumGC,
			maxSampledHeapAlloc, maxSampledHeapInuse)
		if peakBytes > opts.MaxOwnedBytes ||
			peakReservations > opts.MaxReservations {
			t.Fatal("recorded peak exceeded configured limits")
		}
	}
	logUsage("initialized", server)

	// One session creates the initial KV state.
	for i := 0; i < keyCount; i++ {
		command := replayCommandForTest(kv.OpPut, 1, uint64(i+1), "", "")
		command.SessionID = resourceWorkloadSession(1024)
		command.Key = keyFor(i)
		command.Value = oldValue
		executeCompleted(t, server, command, kv.Result{
			Operation: kv.OpPut,
		}).Close()
	}
	logUsage("initial values installed", server)

	// Distinct sessions retain maximum-sized CAS commands. Preparation
	// must charge both old and replacement values while they coexist.
	for i := 0; i < keyCount; i++ {
		command := replayCommandForTest(kv.OpCAS, 1, 1, "", "")
		command.SessionID = resourceWorkloadSession(uint64(i + 1))
		command.Key = keyFor(i)
		command.Expected = oldValue
		command.Value = newValue
		executeCompleted(t, server, command, kv.Result{
			Operation: kv.OpCAS,
			Found:     true,
			Swapped:   true,
		}).Close()
	}
	logUsage("maximum CAS commands retained", server)

	// Fill all response slots with maximum-sized GET results.
	responses := make([]*Response, 0, opts.MaxOutstandingResponses)
	defer func() {
		for _, response := range responses {
			response.Close()
		}
	}()
	for i := uint64(0); i < opts.MaxOutstandingResponses; i++ {
		command := replayCommandForTest(kv.OpGet, 1, i+1, "", "")
		command.SessionID = resourceWorkloadSession(1023)
		command.Key = keyFor(int(i % keyCount))
		response := executeCompleted(t, server, command, kv.Result{
			Operation: kv.OpGet,
			Found:     true,
			Value:     newValue,
		})
		responses = append(responses, response)
	}
	logUsage("all response slots occupied", server)

	blocked := replayCommandForTest(
		kv.OpGet, 1, opts.MaxOutstandingResponses+1, "", "",
	)
	blocked.SessionID = resourceWorkloadSession(1023)
	blocked.Key = keyFor(0)
	response, err := server.Execute(ctx, encodeReplayCommandForTest(t, blocked))
	assertExecutionFailure(t, response, err, CodeOverloaded)
	for _, response := range responses {
		response.Close()
	}
	responses = nil
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	assertLifecycleBudgetEmpty(t, server)
	logUsage("closed original server", server)

	// This new budget measures private replay, scanner scratch, and writer
	// handoff independently of the original server's lifetime peaks.
	reopened, err := OpenStandalone(ctx, path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	logUsage("recovery completed", reopened)

	// A retry must return the original successful CAS result, even though
	// its comparison would fail if executed against the current value.
	retry := replayCommandForTest(kv.OpCAS, 1, 1, "", "")
	retry.SessionID = resourceWorkloadSession(1)
	retry.Key = keyFor(0)
	retry.Expected = oldValue
	retry.Value = newValue
	executeCompleted(t, reopened, retry, kv.Result{
		Operation: kv.OpCAS,
		Found:     true,
		Swapped:   true,
	}).Close()

	for i := 0; i < keyCount; i++ {
		command := replayCommandForTest(
			kv.OpGet, 1, opts.MaxOutstandingResponses+uint64(i)+1, "", "",
		)
		command.SessionID = resourceWorkloadSession(1023)
		command.Key = keyFor(i)
		executeCompleted(t, reopened, command, kv.Result{
			Operation: kv.OpGet,
			Found:     true,
			Value:     newValue,
		}).Close()
	}
	logUsage("recovered values verified", reopened)
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	assertLifecycleBudgetEmpty(t, reopened)
	logUsage("closed recovered server", reopened)
}

func resourceWorkloadSession(number uint64) kv.SessionID {
	var id kv.SessionID
	binary.LittleEndian.PutUint64(id[:8], number)
	return id
}
