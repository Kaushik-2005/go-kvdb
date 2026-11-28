package resource

import (
	"errors"
	"math/rand"
	"testing"
)

func TestNewBudgetRejectsInvalidLimits(t *testing.T) {
	tests := []struct {
		name         string
		bytes        uint64
		reservations uint64
	}{
		{"zero bytes", 0, 1},
		{"zero reservations", 1, 0},
		{"both zero", 0, 0},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			budget, err := NewBudget(test.bytes, test.reservations)
			if budget != nil || !errors.Is(err, ErrInvalidLimits) {
				t.Fatalf("budget=%p err=%v", budget, err)
			}
		})
	}
}

func TestBudgetNilAndZeroValues(t *testing.T) {
	var zero Budget

	tests := []struct {
		name   string
		budget *Budget
	}{
		{"nil", nil},
		{"zero", &zero},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertUsage(t, test.budget, 0, 0)

			for _, size := range []uint64{0, 1} {
				reservation, err := test.budget.Acquire(size)
				if reservation != nil || !errors.Is(err, ErrInvalidLimits) {
					t.Fatalf("size=%d reservation=%p err=%v",
						size, reservation, err)
				}
				assertUsage(t, test.budget, 0, 0)
			}
		})
	}

	var nilReservation *Reservation
	var zeroReservation Reservation

	if nilReservation.Size() != 0 || zeroReservation.Size() != 0 {
		t.Fatal("nil or zero reservation has nonzero size")
	}

	nilReservation.Release()
	zeroReservation.Release()
	zeroReservation.Release()
}

func TestBudgetRejectsZeroReservation(t *testing.T) {
	budget := newBudgetForTest(t, 10, 3)
	reserveForTest(t, budget, 3)

	reservation, err := budget.Acquire(0)
	if reservation != nil || !errors.Is(err, ErrInvalidReservation) {
		t.Fatalf("reservation=%p err=%v", reservation, err)
	}
	assertUsage(t, budget, 3, 1)
}

func TestBudgetByteLimit(t *testing.T) {
	budget := newBudgetForTest(t, 10, 4)
	first := reserveForTest(t, budget, 6)
	assertUsage(t, budget, 6, 1)

	reservation, err := budget.Acquire(5)
	if reservation != nil || !errors.Is(err, ErrExhausted) {
		t.Fatalf("reservation=%p err=%v", reservation, err)
	}
	assertUsage(t, budget, 6, 1)

	second := reserveForTest(t, budget, 4)
	assertUsage(t, budget, 10, 2)

	reservation, err = budget.Acquire(1)
	if reservation != nil || !errors.Is(err, ErrExhausted) {
		t.Fatalf("reservation=%p err=%v", reservation, err)
	}
	assertUsage(t, budget, 10, 2)

	first.Release()
	second.Release()
	assertUsage(t, budget, 0, 0)

	reused := reserveForTest(t, budget, 10)
	assertUsage(t, budget, 10, 1)
	reused.Release()
}

func TestBudgetReservationLimit(t *testing.T) {
	budget := newBudgetForTest(t, 1024, 2)
	first := reserveForTest(t, budget, 1)
	reserveForTest(t, budget, 1)
	assertUsage(t, budget, 2, 2)

	reservation, err := budget.Acquire(1)
	if reservation != nil || !errors.Is(err, ErrExhausted) {
		t.Fatalf("reservation=%p err=%v", reservation, err)
	}
	assertUsage(t, budget, 2, 2)

	first.Release()
	assertUsage(t, budget, 1, 1)

	reserveForTest(t, budget, 100)
	assertUsage(t, budget, 101, 2)
}

func TestReservationReleaseOrderAndStableSize(t *testing.T) {
	budget := newBudgetForTest(t, 100, 4)
	first := reserveForTest(t, budget, 10)
	second := reserveForTest(t, budget, 20)
	third := reserveForTest(t, budget, 30)
	assertUsage(t, budget, 60, 3)

	second.Release()
	assertUsage(t, budget, 40, 2)
	if second.Size() != 20 {
		t.Fatalf("released size=%d, want 20", second.Size())
	}

	second.Release()
	assertUsage(t, budget, 40, 2)

	first.Release()
	assertUsage(t, budget, 30, 1)

	third.Release()
	assertUsage(t, budget, 0, 0)
}

func TestReservationPointerAliases(t *testing.T) {
	budget := newBudgetForTest(t, 100, 3)
	unrelated := reserveForTest(t, budget, 5)
	original := reserveForTest(t, budget, 20)

	// Copying a pointer does not copy the Reservation value.
	newOwner := original
	assertUsage(t, budget, 25, 2)

	newOwner.Release()
	assertUsage(t, budget, 5, 1)

	// Both pointers refer to the same already-released reservation.
	original.Release()
	assertUsage(t, budget, 5, 1)

	if original.Size() != 20 || newOwner.Size() != 20 {
		t.Fatal("ownership transfer or release changed original size")
	}
	if unrelated.Size() != 5 {
		t.Fatal("release changed an unrelated reservation")
	}
}

func TestBudgetReplacementPeak(t *testing.T) {
	t.Run("insufficient peak capacity", func(t *testing.T) {
		budget := newBudgetForTest(t, 90, 2)
		reserveForTest(t, budget, 40)

		replacement, err := budget.Acquire(55)
		if replacement != nil || !errors.Is(err, ErrExhausted) {
			t.Fatalf("replacement=%p err=%v", replacement, err)
		}
		assertUsage(t, budget, 40, 1)
	})

	t.Run("sufficient peak capacity", func(t *testing.T) {
		budget := newBudgetForTest(t, 95, 2)
		original := reserveForTest(t, budget, 40)
		reserveForTest(t, budget, 55)
		assertUsage(t, budget, 95, 2)

		original.Release()
		assertUsage(t, budget, 55, 1)
	})
}

func TestBudgetMaximumArithmetic(t *testing.T) {
	maximum := ^uint64(0)
	budget := newBudgetForTest(t, maximum, 4)

	// These reserve bookkeeping capacity, not actual payload memory.
	first := reserveForTest(t, budget, maximum-1)

	reservation, err := budget.Acquire(2)
	if reservation != nil || !errors.Is(err, ErrExhausted) {
		t.Fatalf("reservation=%p err=%v", reservation, err)
	}
	assertUsage(t, budget, maximum-1, 1)

	second := reserveForTest(t, budget, 1)
	assertUsage(t, budget, maximum, 2)

	reservation, err = budget.Acquire(1)
	if reservation != nil || !errors.Is(err, ErrExhausted) {
		t.Fatalf("reservation=%p err=%v", reservation, err)
	}
	assertUsage(t, budget, maximum, 2)

	first.Release()
	assertUsage(t, budget, 1, 1)

	second.Release()
	assertUsage(t, budget, 0, 0)

	whole := reserveForTest(t, budget, maximum)
	assertUsage(t, budget, maximum, 1)
	whole.Release()
}

func TestBudgetRandomizedHistory(t *testing.T) {
	const (
		seed            int64  = 20261125
		maxBytes        uint64 = 512
		maxReservations uint64 = 8
		steps                  = 4000
	)

	budget := newBudgetForTest(t, maxBytes, maxReservations)
	random := rand.New(rand.NewSource(seed))

	type entry struct {
		reservation *Reservation
		size        uint64
		active      bool
	}
	var entries []entry

	t.Cleanup(func() {
		for _, entry := range entries {
			entry.reservation.Release()
		}
	})

	modelUsage := func() (uint64, uint64) {
		var bytes, count uint64
		for _, entry := range entries {
			if entry.active {
				bytes += entry.size
				count++
			}
		}
		return bytes, count
	}

	for step := 0; step < steps; step++ {
		if len(entries) != 0 && random.Intn(2) == 0 {
			index := random.Intn(len(entries))
			entry := &entries[index]
			entry.reservation.Release()
			entry.active = false

			if entry.reservation.Size() != entry.size {
				t.Fatalf("seed=%d step=%d: size changed after release",
					seed, step)
			}
		} else {
			beforeBytes, beforeCount := modelUsage()
			size := uint64(random.Intn(129))

			var expectedError error
			switch {
			case size == 0:
				expectedError = ErrInvalidReservation
			case size > maxBytes-beforeBytes ||
				beforeCount >= maxReservations:
				expectedError = ErrExhausted
			}

			reservation, err := budget.Acquire(size)
			if expectedError != nil {
				if reservation != nil || !errors.Is(err, expectedError) {
					t.Fatalf(
						"seed=%d step=%d size=%d: reservation=%p err=%v want=%v",
						seed, step, size, reservation, err, expectedError,
					)
				}
			} else {
				if reservation == nil || err != nil {
					t.Fatalf(
						"seed=%d step=%d size=%d: reservation=%p err=%v",
						seed, step, size, reservation, err,
					)
				}
				entries = append(entries, entry{
					reservation: reservation,
					size:        size,
					active:      true,
				})
			}
		}

		expectedBytes, expectedCount := modelUsage()
		if budget.UsedBytes() != expectedBytes ||
			budget.Outstanding() != expectedCount {
			t.Fatalf(
				"seed=%d step=%d: usage=(%d,%d) want=(%d,%d)",
				seed, step,
				budget.UsedBytes(), budget.Outstanding(),
				expectedBytes, expectedCount,
			)
		}
	}
}

func newBudgetForTest(
	t *testing.T,
	maxBytes, maxReservations uint64,
) *Budget {
	t.Helper()

	budget, err := NewBudget(maxBytes, maxReservations)
	if err != nil {
		t.Fatal(err)
	}

	// Registered first, so reservation cleanups run before this assertion.
	t.Cleanup(func() {
		if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
			t.Errorf("leaked usage: bytes=%d reservations=%d",
				budget.UsedBytes(), budget.Outstanding())
		}
	})

	return budget
}

func reserveForTest(t *testing.T, budget *Budget, size uint64) *Reservation {
	t.Helper()

	reservation, err := budget.Acquire(size)
	if err != nil || reservation == nil {
		t.Fatalf("acquire %d: reservation=%p err=%v", size, reservation, err)
	}
	if reservation.Size() != size {
		t.Fatalf("reservation size=%d, want %d", reservation.Size(), size)
	}

	t.Cleanup(reservation.Release)
	return reservation
}

func assertUsage(t *testing.T, budget *Budget, bytes, reservations uint64) {
	t.Helper()

	if budget.UsedBytes() != bytes || budget.Outstanding() != reservations {
		t.Fatalf("usage=(%d,%d), want=(%d,%d)",
			budget.UsedBytes(), budget.Outstanding(), bytes, reservations)
	}
}
