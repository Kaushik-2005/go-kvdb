package resource

import (
	"errors"
	"testing"
)

func TestBudgetPeakUsage(t *testing.T) {
	budget, err := NewBudget(100, 3)
	if err != nil {
		t.Fatal(err)
	}

	assertPeaks := func(wantBytes, wantReservations uint64) {
		t.Helper()
		gotBytes, gotReservations := budget.PeakUsage()
		if gotBytes != wantBytes || gotReservations != wantReservations {
			t.Fatalf("peaks=(%d,%d), want=(%d,%d)",
				gotBytes, gotReservations, wantBytes, wantReservations)
		}
	}
	acquire := func(size uint64) *Reservation {
		t.Helper()
		reservation, err := budget.Acquire(size)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(reservation.Release)
		return reservation
	}

	assertPeaks(0, 0)
	old := acquire(40)
	replacement := acquire(55)
	assertPeaks(95, 2)

	reservation, err := budget.Acquire(6)
	if reservation != nil || !errors.Is(err, ErrExhausted) {
		t.Fatalf("reservation=%v error=%v", reservation, err)
	}
	assertPeaks(95, 2)
	reservation, err = budget.Acquire(0)
	if reservation != nil || !errors.Is(err, ErrInvalidReservation) {
		t.Fatalf("reservation=%v error=%v", reservation, err)
	}
	assertPeaks(95, 2)

	old.Release()
	if budget.UsedBytes() != 55 || budget.Outstanding() != 1 {
		t.Fatal("incorrect live usage after replacement")
	}
	assertPeaks(95, 2)

	// Reach a higher count below the previous byte peak.
	first := acquire(1)
	second := acquire(1)
	assertPeaks(95, 3)
	reservation, err = budget.Acquire(1)
	if reservation != nil || !errors.Is(err, ErrExhausted) {
		t.Fatalf("reservation=%v error=%v", reservation, err)
	}
	assertPeaks(95, 3)

	first.Release()
	second.Release()
	replacement.Release()
	replacement.Release()
	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("live accounting did not return to zero")
	}
	assertPeaks(95, 3)
	last := acquire(100)
	assertPeaks(100, 3)
	last.Release()
	assertPeaks(100, 3)
}

func TestBudgetPeakUsageZeroValues(t *testing.T) {
	var zero Budget
	for _, budget := range []*Budget{nil, &zero} {
		bytes, reservations := budget.PeakUsage()
		if bytes != 0 || reservations != 0 {
			t.Fatalf("peaks=(%d,%d), want zero", bytes, reservations)
		}
	}
}

func TestBudgetPeakUsageMaximumArithmetic(t *testing.T) {
	maximum := ^uint64(0)
	budget, err := NewBudget(maximum, 2)
	if err != nil {
		t.Fatal(err)
	}
	reservation, err := budget.Acquire(maximum)
	if err != nil {
		t.Fatal(err)
	}
	defer reservation.Release()
	failed, err := budget.Acquire(1)
	if failed != nil || !errors.Is(err, ErrExhausted) {
		t.Fatalf("reservation=%v error=%v", failed, err)
	}
	bytes, reservations := budget.PeakUsage()
	if bytes != maximum || reservations != 1 {
		t.Fatalf("peaks=(%d,%d)", bytes, reservations)
	}
	reservation.Release()
	bytes, reservations = budget.PeakUsage()
	if bytes != maximum || reservations != 1 {
		t.Fatal("release changed lifetime peaks")
	}
}
