package wal

import (
	"errors"
	"testing"

	"go-kvdb/internal/resource"
)

func TestWriterPreparationResourceOwnership(t *testing.T) {
	budget := writerBudgetForTest(t, MinSegmentTarget, 2)
	preparation, err := PrepareStandaloneWriter(writerOptionsForTest(budget))
	if err != nil {
		t.Fatal(err)
	}
	if budget.UsedBytes() != MinSegmentTarget || budget.Outstanding() != 2 {
		t.Fatal("incorrect preparation accounting")
	}
	if len(preparation.buffers.record) != MaxCommandRecordSize ||
		cap(preparation.buffers.record) != MaxCommandRecordSize ||
		len(preparation.buffers.prefix) != SegmentPrefixSize ||
		cap(preparation.buffers.prefix) != SegmentPrefixSize {
		t.Fatal("incorrect buffer capacities")
	}

	preparation.Close()
	preparation.Close()
	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("preparation cleanup leaked accounting")
	}
	if log, err := preparation.Open(nil, WriterState{}); log != nil || !errors.Is(err, ErrWriterInvariant) {
		t.Fatalf("closed preparation: log=%v error=%v", log, err)
	}

	reservation, err := budget.Acquire(1)
	if err != nil {
		t.Fatal("preparation closed the borrowed budget")
	}
	reservation.Release()
}

func TestWriterPreparationPartialFailureCleanup(t *testing.T) {
	for _, limits := range [][2]uint64{
		{MaxCommandRecordSize - 1, 2},
		{MinSegmentTarget - 1, 2},
		{MinSegmentTarget, 1},
	} {
		budget := writerBudgetForTest(t, limits[0], limits[1])
		preparation, err := PrepareStandaloneWriter(writerOptionsForTest(budget))
		if preparation != nil || !errors.Is(err, resource.ErrExhausted) {
			t.Fatalf("preparation=%v error=%v", preparation, err)
		}
		if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
			t.Fatal("partial preparation leaked reservations")
		}
	}
}

func TestWriterPreparationInvalidHandoffConsumesAttempt(t *testing.T) {
	budget := writerBudgetForTest(t, MinSegmentTarget, 2)
	preparation, err := PrepareStandaloneWriter(writerOptionsForTest(budget))
	if err != nil {
		t.Fatal(err)
	}

	if log, err := preparation.Open(nil, WriterState{}); log != nil || !errors.Is(err, ErrInvalidWriterState) {
		t.Fatalf("invalid handoff: log=%v error=%v", log, err)
	}
	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("failed Open retained prepared buffers")
	}
	if log, err := preparation.Open(nil, WriterState{}); log != nil || !errors.Is(err, ErrWriterInvariant) {
		t.Fatalf("repeated Open: log=%v error=%v", log, err)
	}
	preparation.Close()
}

func TestWriterOptionsValidation(t *testing.T) {
	budget := writerBudgetForTest(t, MinSegmentTarget, 2)

	for _, mutate := range []func(*WriterOptions){
		func(o *WriterOptions) { o.SegmentTarget = MinSegmentTarget - 1 },
		func(o *WriterOptions) { o.SegmentTarget = ^uint64(0) },
		func(o *WriterOptions) { o.MaxSegments = 0 },
		func(o *WriterOptions) { o.MaxSegments = ^uint64(0) },
		func(o *WriterOptions) { o.MaxWALBytes = 0 },
		func(o *WriterOptions) { o.MaxDirectoryEntries = 0 },
		func(o *WriterOptions) { o.MaxDirectoryEntries = ^uint64(0) },
		func(o *WriterOptions) { o.MaxTemporaryArtifacts = 0 },
		func(o *WriterOptions) { o.Budget = nil },
	} {
		opts := writerOptionsForTest(budget)
		mutate(&opts)
		preparation, err := PrepareStandaloneWriter(opts)
		if preparation != nil || !errors.Is(err, ErrInvalidWriterOptions) {
			t.Fatalf("invalid options: preparation=%v error=%v", preparation, err)
		}
		if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
			t.Fatal("invalid options changed accounting")
		}
	}

	var zero resource.Budget
	if preparation, err := PrepareStandaloneWriter(writerOptionsForTest(&zero)); preparation != nil || !errors.Is(err, resource.ErrInvalidLimits) {
		t.Fatalf("uninitialized budget: preparation=%v error=%v", preparation, err)
	}
}

func writerOptionsForTest(budget *resource.Budget) WriterOptions {
	return WriterOptions{
		SegmentTarget:         64 * 1024 * 1024,
		MaxSegments:           64,
		MaxWALBytes:           4 * 1024 * 1024 * 1024,
		MaxDirectoryEntries:   128,
		MaxTemporaryArtifacts: 16,
		Budget:                budget,
	}
}

func writerBudgetForTest(
	t testing.TB,
	bytes uint64,
	reservations uint64,
) *resource.Budget {
	t.Helper()
	budget, err := resource.NewBudget(bytes, reservations)
	if err != nil {
		t.Fatal(err)
	}
	return budget
}
