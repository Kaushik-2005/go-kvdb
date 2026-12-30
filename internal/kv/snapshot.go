package kv

import (
	"bytes"
	"errors"
	"reflect"
	"slices"

	"go-kvdb/internal/resource"
)

var (
	// ErrSnapshotBusy identifies an active export view or prepared operation
	// that prevents starting an export. An active view also blocks mutation.
	ErrSnapshotBusy = errors.New("kv: snapshot busy")
	// ErrSnapshotClosed identifies a nil, uninitialized or closed export view,
	// or a closed, failed or transferred restoration builder.
	ErrSnapshotClosed = errors.New("kv: snapshot closed")
	// ErrInvalidSnapshotIndex identifies an out-of-range export record index.
	ErrInvalidSnapshotIndex = errors.New("kv: invalid snapshot index")
)

// SnapshotMetadata is an owned description of complete KV/session state.
// KVBytes counts logical key/value bytes only. Revision counts newly completed
// session requests, including reads, failed CAS comparisons and DELETE misses.
type SnapshotMetadata struct {
	Revision     uint64
	EntryCount   uint64
	SessionCount uint64
	KVBytes      uint64
}

// SnapshotEntry borrows immutable Key and read-only Value from the source
// State. They must not be retained or accessed after the export view closes.
type SnapshotEntry struct {
	Key   string
	Value []byte
}

// SnapshotSession owns its identifiers and borrows read-only canonical command
// and original result bytes. Borrowed fields expire with the export view.
type SnapshotSession struct {
	SessionID     SessionID
	RequestNumber uint64
	Command       []byte
	Result        []byte
}

// Snapshot pins a State and owns sorted key/session index arrays, not copies
// of the complete database. It is single-owner and must not be copied. Neither
// the view nor State may be accessed concurrently; no synchronization is added.
// Close the view before normal evaluation/application can resume.
type Snapshot struct {
	noCopy   kvNoCopy
	owner    *State
	metadata SnapshotMetadata
	keys     []string
	ids      []SessionID
	keyLease *resource.Reservation
	idLease  *resource.Reservation
}

// BeginSnapshot validates the current state and constructs deterministic export
// indexes. No prepared operation or other export may be active. Both nonempty
// index reservations are acquired before allocating either array. Failure
// releases temporary resources and never pins or mutates the logical state.
// It performs no I/O and retains no caller buffers.
func (s *State) BeginSnapshot() (*Snapshot, error) {
	if !s.valid() {
		return nil, ErrInvalidState
	}
	if s.pending != nil || s.snapshot != nil {
		return nil, ErrSnapshotBusy
	}
	metadata := SnapshotMetadata{
		Revision: s.revision, EntryCount: uint64(len(s.entries)),
		SessionCount: uint64(len(s.sessions)), KVBytes: s.usedBytes,
	}
	if !plausibleSnapshotMetadata(metadata) {
		return nil, ErrInvariantViolation
	}
	keyBytes, err := snapshotIndexBytes(len(s.entries), reflect.TypeFor[string]().Size())
	if err != nil {
		return nil, err
	}
	idBytes, err := snapshotIndexBytes(len(s.sessions), reflect.TypeFor[SessionID]().Size())
	if err != nil {
		return nil, err
	}
	v := &Snapshot{metadata: metadata}
	if keyBytes != 0 {
		v.keyLease, err = s.budget.Acquire(keyBytes)
		if err != nil {
			return nil, err
		}
	}
	if idBytes != 0 {
		v.idLease, err = s.budget.Acquire(idBytes)
		if err != nil {
			v.Close()
			return nil, err
		}
	}
	if len(s.entries) != 0 {
		v.keys = make([]string, len(s.entries))
	}
	if len(s.sessions) != 0 {
		v.ids = make([]SessionID, len(s.sessions))
	}
	var totalBytes uint64
	index := 0
	for key, entry := range s.entries {
		if entry == nil || key != entry.key.value || len(key) == 0 || len(key) > MaxKeySize || len(entry.value.data) > MaxValueSize {
			v.Close()
			return nil, ErrInvariantViolation
		}
		size := uint64(len(key)) + uint64(len(entry.value.data))
		if size > MaxKVBytes-totalBytes {
			v.Close()
			return nil, ErrInvariantViolation
		}
		totalBytes += size
		v.keys[index] = key
		index++
	}
	var revision uint64
	index = 0
	for id, session := range s.sessions {
		if !validSnapshotSession(id, session) || session.number > maxStateCounter-revision {
			v.Close()
			return nil, ErrInvariantViolation
		}
		revision += session.number
		v.ids[index] = id
		index++
	}
	if totalBytes != metadata.KVBytes || revision != metadata.Revision {
		v.Close()
		return nil, ErrInvariantViolation
	}
	slices.Sort(v.keys)
	slices.SortFunc(v.ids, func(a, b SessionID) int { return bytes.Compare(a[:], b[:]) })
	// Publish the pin only after all fallible validation/preparation succeeds.
	v.owner = s
	s.snapshot = v
	return v, nil
}

func snapshotIndexBytes(count int, elementSize uintptr) (uint64, error) {
	if count < 0 || elementSize == 0 || uint64(count) > uint64(^uint(0)>>1)/uint64(elementSize) {
		return 0, ErrInvariantViolation
	}
	return uint64(count) * uint64(elementSize), nil
}

func plausibleSnapshotMetadata(v SnapshotMetadata) bool {
	if v.EntryCount > MaxEntries || v.SessionCount > MaxSessions || v.KVBytes > MaxKVBytes ||
		v.KVBytes < v.EntryCount || v.KVBytes > v.EntryCount*(MaxKeySize+MaxValueSize) {
		return false
	}
	if v.SessionCount == 0 {
		return v.Revision == 0 && v.EntryCount == 0
	}
	return v.Revision >= v.SessionCount && v.Revision >= v.EntryCount
}

func validSnapshotSession(id SessionID, session *sessionRecord) bool {
	if id == (SessionID{}) || session == nil || session.number == 0 {
		return false
	}
	command, rejection := DecodeCommandView(session.command.data)
	if rejection.Code != "" || command.SessionID != id || command.RequestNumber != session.number {
		return false
	}
	result, err := DecodeResultView(session.result.data)
	// A retained result may describe an earlier state. Never evaluate it
	// against the current KV map or require its value to equal current data.
	return err == nil && result.Operation == command.Operation
}

func (v *Snapshot) valid() bool {
	return v != nil && v.owner != nil && v.owner.valid() && v.owner.snapshot == v
}

// Metadata returns an independently owned value without allocating.
func (v *Snapshot) Metadata() (SnapshotMetadata, error) {
	if !v.valid() {
		return SnapshotMetadata{}, ErrSnapshotClosed
	}
	return v.metadata, nil
}

// Entry returns one record in ascending raw-key byte order. The value is a
// read-only borrowed view with capacity equal to length. No allocation occurs.
func (v *Snapshot) Entry(index int) (SnapshotEntry, error) {
	if !v.valid() {
		return SnapshotEntry{}, ErrSnapshotClosed
	}
	if index < 0 || index >= len(v.keys) {
		return SnapshotEntry{}, ErrInvalidSnapshotIndex
	}
	key := v.keys[index]
	entry := v.owner.entries[key]
	if entry == nil || entry.key.value != key {
		return SnapshotEntry{}, ErrInvariantViolation
	}
	return SnapshotEntry{Key: key, Value: entry.value.data[:len(entry.value.data):len(entry.value.data)]}, nil
}

// Session returns one record in ascending session-ID byte order. Its payloads
// are read-only, capacity-restricted borrowed views. No allocation occurs.
func (v *Snapshot) Session(index int) (SnapshotSession, error) {
	if !v.valid() {
		return SnapshotSession{}, ErrSnapshotClosed
	}
	if index < 0 || index >= len(v.ids) {
		return SnapshotSession{}, ErrInvalidSnapshotIndex
	}
	id := v.ids[index]
	session := v.owner.sessions[id]
	if session == nil {
		return SnapshotSession{}, ErrInvariantViolation
	}
	return SnapshotSession{
		SessionID: id, RequestNumber: session.number,
		Command: session.command.data[:len(session.command.data):len(session.command.data)],
		Result:  session.result.data[:len(session.result.data):len(session.result.data)],
	}, nil
}

// Close invalidates all borrowed views, clears index references and releases
// index reservations exactly once. It does not close the source or its budget.
// State.Close invokes this before releasing source buffers. Nil, zero-value
// and repeated closure are harmless. Go cannot revoke slices already returned.
func (v *Snapshot) Close() {
	if v == nil {
		return
	}
	if v.owner != nil && v.owner.snapshot == v {
		v.owner.snapshot = nil
	}
	v.owner = nil
	clear(v.keys)
	v.keys = nil
	clear(v.ids)
	v.ids = nil
	v.metadata = SnapshotMetadata{}
	v.keyLease.Release()
	v.keyLease = nil
	v.idLease.Release()
	v.idLease = nil
}
