package kv

import (
	"bytes"
	"errors"

	"go-kvdb/internal/resource"
)

// ErrInvalidSnapshot identifies invalid snapshot metadata, record order,
// canonical contents or aggregate relationships. It is not a KV rejection.
var ErrInvalidSnapshot = errors.New("kv: invalid snapshot")

// SnapshotRestore owns an unexposed, partially reconstructed State. Records
// must arrive as sorted KV entries followed by sorted sessions. It is
// single-owner, performs no I/O and must not be copied or used concurrently.
// Any Add/Finish error permanently closes it and releases partial ownership.
type SnapshotRestore struct {
	noCopy   kvNoCopy
	state    *State
	metadata SnapshotMetadata
	revision uint64
	lastKey  string
	lastID   SessionID
}

// BeginSnapshotRestore validates metadata and budget initialization before
// constructing a private empty state. The budget is borrowed. A temporary
// one-byte reservation probes initialization/capacity and is released before
// construction; empty state itself owns no payload reservations.
func BeginSnapshotRestore(metadata SnapshotMetadata, budget *resource.Budget) (*SnapshotRestore, error) {
	if budget == nil {
		return nil, ErrInvalidBudget
	}
	if !plausibleSnapshotMetadata(metadata) {
		return nil, ErrInvalidSnapshot
	}
	probe, err := budget.Acquire(1)
	if err != nil {
		return nil, err
	}
	probe.Release()
	s, err := NewState(budget)
	if err != nil {
		return nil, err
	}
	return &SnapshotRestore{state: s, metadata: metadata}, nil
}

// AddEntry validates count, key order, field lengths and declared logical bytes
// before reserving/copying. The caller may reuse key/value after return. All
// required reservations precede backing allocations. Empty values are valid
// and require no value allocation/reservation.
func (r *SnapshotRestore) AddEntry(key, value []byte) error {
	if r == nil || r.state == nil {
		return ErrSnapshotClosed
	}
	s := r.state
	if uint64(len(s.entries)) >= r.metadata.EntryCount || len(s.sessions) != 0 ||
		len(key) == 0 || len(key) > MaxKeySize || len(value) > MaxValueSize ||
		(r.lastKey != "" && !snapshotKeyAfter(key, r.lastKey)) {
		return r.fail(ErrInvalidSnapshot)
	}
	size := uint64(len(key)) + uint64(len(value))
	if s.usedBytes > r.metadata.KVBytes || size > r.metadata.KVBytes-s.usedBytes {
		return r.fail(ErrInvalidSnapshot)
	}
	keyLease, err := s.budget.Acquire(uint64(len(key)))
	if err != nil {
		return r.fail(err)
	}
	var valueLease *resource.Reservation
	if len(value) != 0 {
		valueLease, err = s.budget.Acquire(uint64(len(value)))
		if err != nil {
			keyLease.Release()
			return r.fail(err)
		}
	}
	entry := &stateEntry{key: ownedKey{value: string(key), reservation: keyLease}}
	if len(value) != 0 {
		entry.value = ownedBytes{data: make([]byte, len(value)), reservation: valueLease}
		copy(entry.value.data, value)
	}
	s.entries[entry.key.value] = entry
	s.usedBytes += size
	r.lastKey = entry.key.value
	return nil
}

// Compare raw key bytes with an owned string without allocating a conversion
// buffer before admission. Keys may contain arbitrary bytes, including NUL.
func snapshotKeyAfter(key []byte, previous string) bool {
	limit := len(key)
	if len(previous) < limit {
		limit = len(previous)
	}
	for index := 0; index < limit; index++ {
		if key[index] != previous[index] {
			return key[index] > previous[index]
		}
	}
	return len(key) > len(previous)
}

// AddSession requires every declared KV entry first, then strictly ascending
// nonzero session IDs. It checks canonical command/result fields and identity,
// reserves both retained buffers before allocating either, and makes independent
// copies. Results are never re-evaluated against the reconstructed map.
func (r *SnapshotRestore) AddSession(v SnapshotSession) error {
	if r == nil || r.state == nil {
		return ErrSnapshotClosed
	}
	s := r.state
	if uint64(len(s.entries)) != r.metadata.EntryCount ||
		uint64(len(s.sessions)) >= r.metadata.SessionCount ||
		v.SessionID == (SessionID{}) || v.RequestNumber == 0 ||
		(len(s.sessions) != 0 && bytes.Compare(v.SessionID[:], r.lastID[:]) <= 0) {
		return r.fail(ErrInvalidSnapshot)
	}
	command, rejection := DecodeCommandView(v.Command)
	if rejection.Code != "" || command.SessionID != v.SessionID || command.RequestNumber != v.RequestNumber {
		return r.fail(ErrInvalidSnapshot)
	}
	result, err := DecodeResultView(v.Result)
	if err != nil {
		return r.fail(errors.Join(ErrInvalidSnapshot, err))
	}
	if result.Operation != command.Operation {
		return r.fail(ErrInvalidSnapshot)
	}
	// The metadata ceiling also prevents uint64 overflow in the running sum.
	if r.revision > r.metadata.Revision || v.RequestNumber > r.metadata.Revision-r.revision {
		return r.fail(ErrInvalidSnapshot)
	}
	commandLease, err := s.budget.Acquire(uint64(len(v.Command)))
	if err != nil {
		return r.fail(err)
	}
	resultLease, err := s.budget.Acquire(uint64(len(v.Result)))
	if err != nil {
		commandLease.Release()
		return r.fail(err)
	}
	session := &sessionRecord{
		number:  v.RequestNumber,
		command: ownedBytes{data: make([]byte, len(v.Command)), reservation: commandLease},
		result:  ownedBytes{data: make([]byte, len(v.Result)), reservation: resultLease},
	}
	copy(session.command.data, v.Command)
	copy(session.result.data, v.Result)
	s.sessions[v.SessionID] = session
	r.revision += v.RequestNumber
	r.lastID = v.SessionID
	return nil
}

// Finish verifies exact counts/bytes/revision and transfers the private state
// once. It establishes semantic validity only, not file CRC, Raft boundary,
// expected identity or durability. The caller must complete those external
// validations before activation. Deferred Close after transfer is harmless.
func (r *SnapshotRestore) Finish() (*State, error) {
	if r == nil || r.state == nil {
		return nil, ErrSnapshotClosed
	}
	s := r.state
	if uint64(len(s.entries)) != r.metadata.EntryCount ||
		uint64(len(s.sessions)) != r.metadata.SessionCount ||
		s.usedBytes != r.metadata.KVBytes || r.revision != r.metadata.Revision {
		return nil, r.fail(ErrInvalidSnapshot)
	}
	s.revision = r.metadata.Revision
	r.state = nil // End builder ownership before clearing its other references.
	r.Close()
	return s, nil
}

func (r *SnapshotRestore) fail(err error) error {
	r.Close()
	return err
}

// Close releases all partially restored payloads and clears borrowed-budget
// references. It never closes the budget or a successfully transferred state.
// Nil, zero-value, failed, transferred and repeated closure are harmless.
func (r *SnapshotRestore) Close() {
	if r == nil {
		return
	}
	s := r.state
	r.state = nil
	r.metadata = SnapshotMetadata{}
	r.revision = 0
	r.lastKey = ""
	r.lastID = SessionID{}
	s.Close()
}
