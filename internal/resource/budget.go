// Package resource provides concurrency-safe owned-buffer accounting.
package resource

import (
	"errors"
	"sync"
)

var (
	// ErrInvalidLimits identifies an invalid or uninitialized budget.
	ErrInvalidLimits = errors.New("resource: invalid budget limits")

	// ErrInvalidReservation identifies an invalid reservation request.
	ErrInvalidReservation = errors.New("resource: invalid reservation")

	// ErrExhausted identifies exhausted byte or reservation capacity.
	ErrExhausted = errors.New("resource: budget exhausted")
)

// Budget accounts for reserved backing capacity and allocation count.
//
// Create a budget with NewBudget before acquisition.
// Its zero value reports zero usage but cannot acquire reservations.
//
// Methods are safe for concurrent use. Budget must not be copied after
// initialization. Concurrent safety does not provide buffer ownership
// synchronization or make a sequence of method calls atomic.
type Budget struct {
	noCopy noCopy
	mu     sync.Mutex

	maxBytes         uint64
	maxReservations  uint64
	usedBytes        uint64
	outstanding      uint64
	peakBytes        uint64
	peakReservations uint64
}

// Reservation accounts for one owned backing allocation.
//
// Reservation must not be copied. Transfer its pointer together with the
// allocation. Concurrent Size and Release calls are safe, but callers must
// still ensure that buffer ownership has ended before releasing accounting.
//
// Its zero value is inactive and may safely be released.
type Reservation struct {
	noCopy noCopy

	// Immutable after construction.
	budget *Budget
	size   uint64

	// Protected by budget.mu when budget is nonnil.
	released bool
}

// NewBudget creates a budget with positive byte and reservation limits.
//
// It allocates bookkeeping only, not payload buffers.
func NewBudget(maxBytes, maxReservations uint64) (*Budget, error) {
	if maxBytes == 0 || maxReservations == 0 {
		return nil, ErrInvalidLimits
	}
	return &Budget{
		maxBytes:        maxBytes,
		maxReservations: maxReservations,
	}, nil
}

// Acquire reserves capacity for one backing allocation.
//
// bytes must be positive. Reserve backing capacity rather than slice length.
// Failed acquisition changes neither live usage nor lifetime peaks.
// The caller allocates the payload after this method returns.
func (b *Budget) Acquire(bytes uint64) (*Reservation, error) {
	if b == nil || b.maxBytes == 0 || b.maxReservations == 0 {
		return nil, ErrInvalidLimits
	}
	if bytes == 0 {
		return nil, ErrInvalidReservation
	}

	reservation := &Reservation{
		budget: b,
		size:   bytes,
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if bytes > b.maxBytes-b.usedBytes ||
		b.outstanding >= b.maxReservations {
		return nil, ErrExhausted
	}

	b.usedBytes += bytes
	b.outstanding++
	if b.usedBytes > b.peakBytes {
		b.peakBytes = b.usedBytes
	}
	if b.outstanding > b.peakReservations {
		b.peakReservations = b.outstanding
	}
	return reservation, nil
}

// UsedBytes returns the sum of active reservation sizes.
//
// A nil or zero-value Budget reports zero.
// This is one synchronized observation, not part of a multi-method snapshot.
func (b *Budget) UsedBytes() uint64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.usedBytes
}

// Outstanding returns the number of active reservations.
//
// A nil or zero-value Budget reports zero.
func (b *Budget) Outstanding() uint64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.outstanding
}

// PeakUsage returns lifetime reserved-byte and reservation-count maxima.
//
// The two maxima may have occurred at different times.
// Both are read under the same lock. Release does not reset them.
// A nil or zero-value Budget reports zero peaks.
func (b *Budget) PeakUsage() (bytes, reservations uint64) {
	if b == nil {
		return 0, 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.peakBytes, b.peakReservations
}

// Size returns the reservation's original capacity.
//
// Size is immutable and remains unchanged after release.
// A nil or zero-value Reservation reports zero.
func (r *Reservation) Size() uint64 {
	if r == nil {
		return 0
	}
	return r.size
}

// Release ends this reservation's accounting contribution exactly once.
//
// Concurrent and repeated calls are safe. Call only after buffer ownership
// has ended. Release does not free the payload or force garbage collection.
//
// The immutable budget pointer remains available to synchronize subsequent
// Release calls. Retaining a released reservation therefore retains its
// budget bookkeeping, but contributes no active bytes or reservations.
func (r *Reservation) Release() {
	if r == nil || r.budget == nil {
		return
	}

	budget := r.budget
	budget.mu.Lock()
	defer budget.mu.Unlock()

	if r.released {
		return
	}
	budget.usedBytes -= r.size
	budget.outstanding--
	r.released = true
}

// noCopy enables static detection of accidental value copies.
type noCopy struct{}

func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}
