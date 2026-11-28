// Package resource provides single-owner accounting for owned buffer capacity
package resource

import "errors"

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
// A budget must be created with NewBudget before acquisition.
// Its zero value reports zero usage but cannot acquire reservations.
//
// Budget is not safe for concurrent access and must not be copied after
// initialization. Pass its pointer between components.
type Budget struct {
	noCopy noCopy

	maxBytes         uint64
	maxReservations  uint64
	usedBytes        uint64
	outstanding      uint64
	peakBytes        uint64
	peakReservations uint64
}

// Reservation accounts for one owned backing allocation.
//
// A Reservation must not be copied after initialization. Move its pointer
// together with the allocation when transferring ownership.
//
// Its zero value is inactive and may safely be released.
type Reservation struct {
	noCopy noCopy

	budget *Budget
	size   uint64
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
// bytes must be positive. Reserve the allocation's capacity, not merely
// the length of a slice referring to it.
//
// Failure returns a nil reservation without changing either counter.
// The caller remains responsible for allocating and owning the buffer.
func (b *Budget) Acquire(bytes uint64) (*Reservation, error) {
	if b == nil || b.maxBytes == 0 || b.maxReservations == 0 {
		return nil, ErrInvalidLimits
	}

	if bytes == 0 {
		return nil, ErrInvalidReservation
	}

	// Subtraction avoids overflowing usedBytes + bytes.
	if bytes > b.maxBytes-b.usedBytes ||
		b.outstanding >= b.maxReservations {
		return nil, ErrExhausted
	}

	reservation := &Reservation{
		budget: b,
		size:   bytes,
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
func (b *Budget) UsedBytes() uint64 {
	if b == nil {
		return 0
	}
	return b.usedBytes
}

// Outstanding returns the number of active reservations.
//
// A nil or zero-value Budget reports zero.
func (b *Budget) Outstanding() uint64 {
	if b == nil {
		return 0
	}
	return b.outstanding
}

// PeakUsage returns the highest owned byte capacity and outstanding
// reservation count observed since construction.
//
// The two maxima may have occurred at different times.
// A nil or zero-value Budget reports zero peaks.
// Like other Budget methods, it requires external synchronization
// when the budget can be accessed by multiple goroutines.
func (b *Budget) PeakUsage() (bytes, reservations uint64) {
	if b == nil {
		return 0, 0
	}
	return b.peakBytes, b.peakReservations
}

// Size returns the reservation's original capacity.
//
// Size remains unchanged after release. A nil or zero-value Reservation
// reports zero.
func (r *Reservation) Size() uint64 {
	if r == nil {
		return 0
	}
	return r.size
}

// Release ends this reservation's accounting contribution.
//
// Release is idempotent. Call it only after no retained reference depends
// on the corresponding allocation. It does not free payload memory or
// guarantee immediate garbage collection.
func (r *Reservation) Release() {
	if r == nil || r.budget == nil {
		return
	}

	budget := r.budget
	budget.usedBytes -= r.size
	budget.outstanding--

	// Clearing this reference marks the reservation inactive while
	// preserving its original size.
	r.budget = nil
}

// noCopy enables static detection of accidental value copies.
// It must remain a named field rather than an embedded synchronization API.
type noCopy struct{}

// Lock and UnLock are intentionally empty static-analysis markers.
func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}
