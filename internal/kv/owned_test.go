package kv

import (
	"bytes"
	"errors"
	"testing"

	"go-kvdb/internal/resource"
)

func TestOwnedBytesAllocation(t *testing.T) {
	budget := ownedBudgetForTest(t, 100, 4)

	owned, err := allocateOwnedBytes(budget, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer owned.release()

	if len(owned.data) != 32 || cap(owned.data) != 32 {
		t.Fatalf("length=%d capacity=%d",
			len(owned.data), cap(owned.data))
	}
	if !bytes.Equal(owned.data, make([]byte, 32)) {
		t.Fatal("new allocation is not zero initialized")
	}
	if owned.reservation == nil || owned.reservation.Size() != 32 {
		t.Fatal("allocation lacks its exact reservation")
	}

	assertOwnedUsage(t, budget, 32, 1)
}

func TestOwnedBytesInvalidAndEmptyAllocation(t *testing.T) {
	budget := ownedBudgetForTest(t, 100, 4)

	owned, err := allocateOwnedBytes(budget, -1)
	if !errors.Is(err, resource.ErrInvalidReservation) {
		t.Fatalf("negative size: %v", err)
	}
	if owned.data != nil || owned.reservation != nil {
		t.Fatal("failed allocation returned owned storage")
	}
	assertOwnedUsage(t, budget, 0, 0)

	empty, err := allocateOwnedBytes(nil, 0)
	if err != nil || empty.data != nil || empty.reservation != nil {
		t.Fatalf("empty allocation: err=%v", err)
	}
	empty.release()

	owned, err = allocateOwnedBytes(nil, 1)
	if !errors.Is(err, resource.ErrInvalidLimits) {
		t.Fatalf("nil budget: %v", err)
	}
	if owned.data != nil || owned.reservation != nil {
		t.Fatal("nil-budget failure returned storage")
	}

	var zeroBudget resource.Budget
	owned, err = allocateOwnedBytes(&zeroBudget, 1)
	if !errors.Is(err, resource.ErrInvalidLimits) {
		t.Fatalf("zero budget: %v", err)
	}
	if owned.data != nil || owned.reservation != nil {
		t.Fatal("zero-budget failure returned storage")
	}
}

func TestOwnedBytesCloneAndTransfer(t *testing.T) {
	budget := ownedBudgetForTest(t, 100, 4)
	source := []byte("abc")

	original, err := cloneOwnedBytes(budget, source)
	if err != nil {
		t.Fatal(err)
	}
	defer original.release()

	source[0] = 'X'
	if !bytes.Equal(original.data, []byte("abc")) {
		t.Fatal("owned bytes changed with source")
	}

	moved := original.take()
	defer moved.release()

	if original.data != nil || original.reservation != nil {
		t.Fatal("transfer did not empty original owner")
	}
	if !bytes.Equal(moved.data, []byte("abc")) {
		t.Fatal("transfer changed payload")
	}
	assertOwnedUsage(t, budget, 3, 1)

	original.release()
	assertOwnedUsage(t, budget, 3, 1)

	moved.data[1] = 'Z'
	if !bytes.Equal(source, []byte("Xbc")) {
		t.Fatal("owned mutation changed caller storage")
	}

	moved.release()
	assertOwnedUsage(t, budget, 0, 0)

	if moved.data != nil || moved.reservation != nil {
		t.Fatal("release retained storage references")
	}

	moved.release()
	assertOwnedUsage(t, budget, 0, 0)
}

func TestOwnedKeyCloneAndTransfer(t *testing.T) {
	budget := ownedBudgetForTest(t, 100, 4)
	source := []byte{0xff, 0, 'k'}

	original, err := cloneOwnedKey(budget, source)
	if err != nil {
		t.Fatal(err)
	}
	defer original.release()

	if original.value != string([]byte{0xff, 0, 'k'}) {
		t.Fatal("key bytes changed during string conversion")
	}

	source[0] = 'X'
	if original.value[0] != 0xff {
		t.Fatal("key aliases mutable caller bytes")
	}

	moved := original.take()
	defer moved.release()

	if original.value != "" || original.reservation != nil {
		t.Fatal("transfer did not empty original key owner")
	}
	assertOwnedUsage(t, budget, 3, 1)

	original.release()
	assertOwnedUsage(t, budget, 3, 1)

	moved.release()
	assertOwnedUsage(t, budget, 0, 0)

	if moved.value != "" || moved.reservation != nil {
		t.Fatal("released key retained storage references")
	}

	moved.release()
	assertOwnedUsage(t, budget, 0, 0)
}

func TestOwnedKeyEmptyAndInvalidBudget(t *testing.T) {
	empty, err := cloneOwnedKey(nil, nil)
	if err != nil || empty.value != "" || empty.reservation != nil {
		t.Fatalf("empty key: err=%v", err)
	}
	empty.release()

	key, err := cloneOwnedKey(nil, []byte("k"))
	if !errors.Is(err, resource.ErrInvalidLimits) {
		t.Fatalf("nil budget: %v", err)
	}
	if key.value != "" || key.reservation != nil {
		t.Fatal("failed key allocation returned ownership")
	}
}

func TestOwnedStorageBudgetFailures(t *testing.T) {
	tests := []struct {
		name         string
		maxBytes     uint64
		maxInstances uint64
	}{
		{"byte limit", 2, 4},
		{"reservation limit", 100, 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			budget := ownedBudgetForTest(
				t, test.maxBytes, test.maxInstances,
			)

			existing, err := cloneOwnedBytes(budget, []byte("ab"))
			if err != nil {
				t.Fatal(err)
			}
			defer existing.release()

			next, err := cloneOwnedBytes(budget, []byte("x"))
			if !errors.Is(err, resource.ErrExhausted) {
				t.Fatalf("byte clone error=%v", err)
			}
			if next.data != nil || next.reservation != nil {
				t.Fatal("failed clone retained ownership")
			}
			assertOwnedUsage(t, budget, 2, 1)

			key, err := cloneOwnedKey(budget, []byte("k"))
			if !errors.Is(err, resource.ErrExhausted) {
				t.Fatalf("key clone error=%v", err)
			}
			if key.value != "" || key.reservation != nil {
				t.Fatal("failed key clone retained ownership")
			}
			assertOwnedUsage(t, budget, 2, 1)

			if !bytes.Equal(existing.data, []byte("ab")) {
				t.Fatal("failed allocation changed existing bytes")
			}

			existing.release()
			assertOwnedUsage(t, budget, 0, 0)

			key, err = cloneOwnedKey(budget, []byte("k"))
			if err != nil {
				t.Fatal(err)
			}
			defer key.release()
			assertOwnedUsage(t, budget, 1, 1)
		})
	}
}

func TestOwnedBytesReplacementPeak(t *testing.T) {
	tests := []struct {
		name     string
		maxBytes uint64
		fits     bool
	}{
		{"insufficient peak", 90, false},
		{"exact peak", 95, true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			budget := ownedBudgetForTest(t, test.maxBytes, 2)

			original, err := cloneOwnedBytes(
				budget, bytes.Repeat([]byte("a"), 40),
			)
			if err != nil {
				t.Fatal(err)
			}
			defer original.release()

			replacement, err := cloneOwnedBytes(
				budget, bytes.Repeat([]byte("b"), 55),
			)

			if !test.fits {
				if !errors.Is(err, resource.ErrExhausted) {
					t.Fatalf("replacement error=%v", err)
				}
				if replacement.data != nil ||
					replacement.reservation != nil {
					t.Fatal("failed replacement retained ownership")
				}
				assertOwnedUsage(t, budget, 40, 1)
				if !bytes.Equal(original.data, bytes.Repeat([]byte("a"), 40)) {
					t.Fatal("failed replacement changed original")
				}
				return
			}

			if err != nil {
				t.Fatal(err)
			}
			defer replacement.release()

			assertOwnedUsage(t, budget, 95, 2)

			original.release()
			assertOwnedUsage(t, budget, 55, 1)

			if !bytes.Equal(replacement.data, bytes.Repeat([]byte("b"), 55)) {
				t.Fatal("releasing original changed replacement")
			}
		})
	}
}

func TestOwnedStorageNilCleanup(t *testing.T) {
	var buffer *ownedBytes
	buffer.release()
	movedBytes := buffer.take()
	if movedBytes.data != nil || movedBytes.reservation != nil {
		t.Fatal("nil byte owner transferred storage")
	}

	var key *ownedKey
	key.release()
	movedKey := key.take()
	if movedKey.value != "" || movedKey.reservation != nil {
		t.Fatal("nil key owner transferred storage")
	}
}

func ownedBudgetForTest(
	t *testing.T,
	maxBytes, maxReservations uint64,
) *resource.Budget {
	t.Helper()

	budget, err := resource.NewBudget(maxBytes, maxReservations)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
			t.Errorf("leaked ownership: bytes=%d reservations=%d",
				budget.UsedBytes(), budget.Outstanding())
		}
	})

	return budget
}

func assertOwnedUsage(
	t *testing.T,
	budget *resource.Budget,
	bytes, reservations uint64,
) {
	t.Helper()

	if budget.UsedBytes() != bytes ||
		budget.Outstanding() != reservations {
		t.Fatalf("usage=(%d,%d), want=(%d,%d)",
			budget.UsedBytes(), budget.Outstanding(),
			bytes, reservations)
	}
}
