package snapshot

import (
	"encoding/binary"
	"io"
)

const (
	// StateMetadataSize is the snapshot body's fixed metadata prefix length.
	StateMetadataSize = 32
	// KVRecordPrefixSize precedes the key and value bytes of one KV record.
	KVRecordPrefixSize = 8
	// SessionRecordPrefixSize precedes one retained command/result pair.
	SessionRecordPrefixSize = 32
)

// These profile-1 format bounds are independent of runtime resource budgets.
// Keep them consistent with the canonical profile without importing KV here.
const (
	stateMaxEntries            = 65536
	stateMaxSessions           = 1024
	stateMaxKVBytes     uint64 = 64 << 20
	stateMaxKeySize            = 1024
	stateMaxValueSize          = 65536
	stateMinCommandSize        = 41
	stateMaxCommandSize        = 135168
	stateMinResultSize         = 8
	stateMaxResultSize         = 66560
)

// StateMetadata owns the aggregate metadata of one complete KV/session state.
// KVBytes counts logical key/value bytes, excluding record prefixes/sessions.
// Validation here checks plausibility, not actual body contents or history.
type StateMetadata struct {
	Revision     uint64
	EntryCount   uint64
	SessionCount uint64
	KVBytes      uint64
}

// KVRecord borrows Key and Value. Decoded fields alias the source with capacity
// equal to length. Consumers must copy bytes retained beyond source ownership.
type KVRecord struct {
	Key   []byte
	Value []byte
}

// SessionRecord owns its scalar fields and borrows Command and Result. These
// codecs validate sizes and scalar identifiers, not canonical KV payloads or
// their agreement with those identifiers. Full restoration checks both.
type SessionRecord struct {
	SessionID     [16]byte
	RequestNumber uint64
	Command       []byte
	Result        []byte
}

// EncodeStateMetadata validates before writing into caller-owned storage.
// Failure returns zero and preserves dst. Success preserves its unused suffix.
func EncodeStateMetadata(dst []byte, v StateMetadata) (int, error) {
	if err := validateStateMetadata(v); err != nil {
		return 0, err
	}
	if len(dst) < StateMetadataSize {
		return 0, io.ErrShortBuffer
	}
	binary.LittleEndian.PutUint64(dst[:8], v.Revision)
	binary.LittleEndian.PutUint64(dst[8:16], v.EntryCount)
	binary.LittleEndian.PutUint64(dst[16:24], v.SessionCount)
	binary.LittleEndian.PutUint64(dst[24:32], v.KVBytes)
	return StateMetadataSize, nil
}

// DecodeStateMetadata requires exactly StateMetadataSize bytes. Short input
// returns io.ErrUnexpectedEOF; trailing bytes or invalid fields return
// ErrInvalidEncoding. Every failure returns a zero StateMetadata.
func DecodeStateMetadata(src []byte) (StateMetadata, error) {
	if len(src) < StateMetadataSize {
		return StateMetadata{}, io.ErrUnexpectedEOF
	}
	if len(src) != StateMetadataSize {
		return StateMetadata{}, ErrInvalidEncoding
	}
	v := StateMetadata{
		Revision:     binary.LittleEndian.Uint64(src[:8]),
		EntryCount:   binary.LittleEndian.Uint64(src[8:16]),
		SessionCount: binary.LittleEndian.Uint64(src[16:24]),
		KVBytes:      binary.LittleEndian.Uint64(src[24:32]),
	}
	if err := validateStateMetadata(v); err != nil {
		return StateMetadata{}, err
	}
	return v, nil
}

func validateStateMetadata(v StateMetadata) error {
	if v.EntryCount > stateMaxEntries || v.SessionCount > stateMaxSessions ||
		v.KVBytes > stateMaxKVBytes {
		return ErrInvalidEncoding
	}
	// EntryCount is bounded before multiplication. Each nonempty key accounts
	// for at least one logical byte; values can be empty.
	if v.KVBytes < v.EntryCount ||
		v.KVBytes > v.EntryCount*(stateMaxKeySize+stateMaxValueSize) {
		return ErrInvalidEncoding
	}
	if v.SessionCount == 0 {
		if v.Revision != 0 || v.EntryCount != 0 {
			return ErrInvalidEncoding
		}
	} else if v.Revision < v.SessionCount || v.Revision < v.EntryCount {
		return ErrInvalidEncoding
	}
	return nil
}

// KVRecordEncodedSize validates field lengths before any size arithmetic.
func KVRecordEncodedSize(v KVRecord) (int, error) {
	return kvRecordSize(uint64(len(v.Key)), uint64(len(v.Value)))
}

func kvRecordSize(keyLength, valueLength uint64) (int, error) {
	if keyLength == 0 || keyLength > stateMaxKeySize || valueLength > stateMaxValueSize {
		return 0, ErrInvalidEncoding
	}
	// The bounded sum fits int on supported 32-bit and 64-bit platforms.
	return KVRecordPrefixSize + int(keyLength) + int(valueLength), nil
}

// EncodeKVRecord validates all fields before checking destination length.
// Failure writes nothing; success preserves the unused suffix. dst must not
// overlap the borrowed key/value bytes. No buffer is allocated or retained.
func EncodeKVRecord(dst []byte, v KVRecord) (int, error) {
	size, err := KVRecordEncodedSize(v)
	if err != nil {
		return 0, err
	}
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}
	out := dst[:size]
	binary.LittleEndian.PutUint32(out[:4], uint32(len(v.Key)))
	binary.LittleEndian.PutUint32(out[4:8], uint32(len(v.Value)))
	endKey := KVRecordPrefixSize + len(v.Key)
	copy(out[KVRecordPrefixSize:endKey], v.Key)
	copy(out[endKey:], v.Value)
	return size, nil
}

// DecodeKVRecordView requires exactly one record and returns borrowed fields.
// A complete prefix is validated before missing payload is classified. Failure
// returns a zero KVRecord. Ordering, aggregate counts and CRC belong to the
// complete-body reader; no KV meaning is inferred here.
func DecodeKVRecordView(src []byte) (KVRecord, error) {
	if len(src) < KVRecordPrefixSize {
		return KVRecord{}, io.ErrUnexpectedEOF
	}
	keyLength := uint64(binary.LittleEndian.Uint32(src[:4]))
	valueLength := uint64(binary.LittleEndian.Uint32(src[4:8]))
	size, err := kvRecordSize(keyLength, valueLength)
	if err != nil {
		return KVRecord{}, err
	}
	if len(src) < size {
		return KVRecord{}, io.ErrUnexpectedEOF
	}
	if len(src) != size {
		return KVRecord{}, ErrInvalidEncoding
	}
	endKey := KVRecordPrefixSize + int(keyLength)
	return KVRecord{
		Key:   src[KVRecordPrefixSize:endKey:endKey],
		Value: src[endKey:size:size],
	}, nil
}

// SessionRecordEncodedSize validates scalar fields and payload lengths.
// Canonical command/result validation belongs to the KV restorer.
func SessionRecordEncodedSize(v SessionRecord) (int, error) {
	if v.SessionID == ([16]byte{}) || v.RequestNumber == 0 {
		return 0, ErrInvalidEncoding
	}
	return sessionRecordSize(uint64(len(v.Command)), uint64(len(v.Result)))
}

func sessionRecordSize(commandLength, resultLength uint64) (int, error) {
	if commandLength < stateMinCommandSize || commandLength > stateMaxCommandSize ||
		resultLength < stateMinResultSize || resultLength > stateMaxResultSize {
		return 0, ErrInvalidEncoding
	}
	return SessionRecordPrefixSize + int(commandLength) + int(resultLength), nil
}

// EncodeSessionRecord writes one structural record into caller-owned storage.
// Fields are validated before destination length. Failure preserves dst;
// success preserves its suffix. dst must not overlap Command or Result.
func EncodeSessionRecord(dst []byte, v SessionRecord) (int, error) {
	size, err := SessionRecordEncodedSize(v)
	if err != nil {
		return 0, err
	}
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}
	out := dst[:size]
	copy(out[:16], v.SessionID[:])
	binary.LittleEndian.PutUint64(out[16:24], v.RequestNumber)
	binary.LittleEndian.PutUint32(out[24:28], uint32(len(v.Command)))
	binary.LittleEndian.PutUint32(out[28:32], uint32(len(v.Result)))
	endCommand := SessionRecordPrefixSize + len(v.Command)
	copy(out[SessionRecordPrefixSize:endCommand], v.Command)
	copy(out[endCommand:], v.Result)
	return size, nil
}

// DecodeSessionRecordView requires exactly one record. Scalars are copied;
// Command and Result borrow capacity-restricted source views. Invalid declared
// lengths are rejected before classifying an incomplete payload. Every failure
// returns a zero SessionRecord and retains no source references.
func DecodeSessionRecordView(src []byte) (SessionRecord, error) {
	if len(src) < SessionRecordPrefixSize {
		return SessionRecord{}, io.ErrUnexpectedEOF
	}
	var v SessionRecord
	copy(v.SessionID[:], src[:16])
	v.RequestNumber = binary.LittleEndian.Uint64(src[16:24])
	if v.SessionID == ([16]byte{}) || v.RequestNumber == 0 {
		return SessionRecord{}, ErrInvalidEncoding
	}
	size, err := sessionRecordSize(
		uint64(binary.LittleEndian.Uint32(src[24:28])),
		uint64(binary.LittleEndian.Uint32(src[28:32])),
	)
	if err != nil {
		return SessionRecord{}, err
	}
	if len(src) < size {
		return SessionRecord{}, io.ErrUnexpectedEOF
	}
	if len(src) != size {
		return SessionRecord{}, ErrInvalidEncoding
	}
	endCommand := SessionRecordPrefixSize + int(binary.LittleEndian.Uint32(src[24:28]))
	v.Command = src[SessionRecordPrefixSize:endCommand:endCommand]
	v.Result = src[endCommand:size:size]
	return v, nil
}
