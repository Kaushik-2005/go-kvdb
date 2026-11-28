package kv

import (
	"go-kvdb/internal/resource"
)

// ownedBytes owns one byte allocation and its accounting reservation.
//
// Treat this type as move-only. Use take to transfer ownership.
// Borrowed references must not outlive the owner.
type ownedBytes struct {
	data        []byte
	reservation *resource.Reservation
}

// allocateOwnedBytes reserves before allocating exactly size bytes.
//
// Callers must validate their operation-specific size limits first.
// Empty storage needs neither a budget nor a reservation.
func allocateOwnedBytes(
	budget *resource.Budget,
	size int,
) (ownedBytes, error) {
	if size < 0 {
		return ownedBytes{}, resource.ErrInvalidReservation
	}

	if size == 0 {
		return ownedBytes{}, nil
	}

	reservation, err := budget.Acquire(uint64(size))
	if err != nil {
		return ownedBytes{}, err
	}

	return ownedBytes{
		data:        make([]byte, size),
		reservation: reservation,
	}, nil
}

// cloneOwnedBytes creates independent, budgeted storage.
func cloneOwnedBytes(
	budget *resource.Budget,
	source []byte,
) (ownedBytes, error) {
	owned, err := allocateOwnedBytes(budget, len(source))
	if err != nil {
		return ownedBytes{}, err
	}

	copy(owned.data, source)
	return owned, nil
}

// take transfers ownership without copying payload bytes or recharging.
func (b *ownedBytes) take() ownedBytes {
	if b == nil {
		return ownedBytes{}
	}

	moved := *b
	*b = ownedBytes{}
	return moved
}

// release ends ownership and clears retained references.
//
// The caller must first remove any other retained references that depend
// on this allocation. Repeated release is harmless
func (b *ownedBytes) release() {
	if b == nil {
		return
	}

	reservation := b.reservation
	*b = ownedBytes{}
	reservation.Release()
}

// ownedKey owns an immutable key string and its accounting reservation.
//
// Treat this type as move-only. Remove map references before releasing it.
type ownedKey struct {
	value       string
	reservation *resource.Reservation
}

// cloneOwnedKey reserves before converting the source into an owned string.
//
// Empty input requires no allocation. Command validation remains responsible
// for rejecting empty database keys.
func cloneOwnedKey(
	budget *resource.Budget,
	source []byte,
) (ownedKey, error) {
	if len(source) == 0 {
		return ownedKey{}, nil
	}

	reservation, err := budget.Acquire(uint64(len(source)))
	if err != nil {
		return ownedKey{}, err
	}

	return ownedKey{
		value:       string(source),
		reservation: reservation,
	}, nil
}

// take transfers key ownership without recharging.
func (k *ownedKey) take() ownedKey {
	if k == nil {
		return ownedKey{}
	}

	moved := *k
	*k = ownedKey{}
	return moved
}

// release clears the string reference and releases its reservation.
func (k *ownedKey) release() {
	if k == nil {
		return
	}

	reservation := k.reservation
	*k = ownedKey{}
	reservation.Release()
}
