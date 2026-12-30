// Package checkpoint defines durable selectors for a snapshot and journal generation.
// It does not establish commitment or perform filesystem operations.
package checkpoint

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

// RecordSize is the exact V1 checkpoint selector length.
const RecordSize = 128

var (
	ErrInvalidEncoding    = errors.New("checkpoint: invalid encoding")
	ErrUnsupportedVersion = errors.New("checkpoint: unsupported version")
	ErrChecksumMismatch   = errors.New("checkpoint: checksum mismatch")
	checksumTable         = crc32.MakeTable(crc32.Castagnoli)
)

// Record selects independently validated snapshot bytes and one journal
// generation. FirstSequence anchors replay, including an empty active segment.
// Generation is independent of hard-state generations and journal sequences.
type Record struct {
	DatabaseID        [16]byte
	NodeID            uint64
	Generation        uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	FirstSequence     uint64
	SnapshotSize      uint64
	SnapshotChecksum  uint32
	ProfileID         uint32
	Members           [3]uint64
}

func validate(v Record) error {
	if v.DatabaseID == ([16]byte{}) || v.NodeID == 0 || v.Generation == 0 ||
		v.LastIncludedIndex == 0 || v.LastIncludedTerm == 0 || v.FirstSequence == 0 ||
		v.SnapshotSize < 128 || v.SnapshotSize > 512<<20 || v.ProfileID != 1 ||
		v.Members[0] == 0 || v.Members[0] >= v.Members[1] || v.Members[1] >= v.Members[2] {
		return ErrInvalidEncoding
	}
	for _, member := range v.Members {
		if member == v.NodeID {
			return nil
		}
	}
	return ErrInvalidEncoding
}

// EncodeRecord writes exactly 128 bytes. All validation precedes any write;
// failure preserves dst and success preserves its unused suffix.
func EncodeRecord(dst []byte, v Record) (int, error) {
	if err := validate(v); err != nil {
		return 0, err
	}
	if len(dst) < RecordSize {
		return 0, io.ErrShortBuffer
	}
	out := dst[:RecordSize]
	clear(out)
	copy(out, "GOKVDBCP")
	binary.LittleEndian.PutUint16(out[8:10], 1)
	binary.LittleEndian.PutUint32(out[12:16], RecordSize)
	copy(out[16:32], v.DatabaseID[:])
	values := [6]uint64{v.NodeID, v.Generation, v.LastIncludedIndex, v.LastIncludedTerm, v.FirstSequence, v.SnapshotSize}
	for i := 0; i < 6; i++ {
		binary.LittleEndian.PutUint64(out[32+i*8:40+i*8], values[i])
	}
	binary.LittleEndian.PutUint32(out[80:84], v.SnapshotChecksum)
	binary.LittleEndian.PutUint32(out[84:88], v.ProfileID)
	for i, member := range v.Members {
		binary.LittleEndian.PutUint64(out[88+i*8:96+i*8], member)
	}
	binary.LittleEndian.PutUint32(out[124:128], crc32.Checksum(out[:124], checksumTable))
	return RecordSize, nil
}

// DecodeRecord checks exact length, magic, CRC, version, length, reserved
// fields and record semantics in that order. Failure returns a zero Record.
func DecodeRecord(src []byte) (Record, error) {
	if len(src) < RecordSize {
		return Record{}, io.ErrUnexpectedEOF
	}
	if len(src) != RecordSize || string(src[:8]) != "GOKVDBCP" {
		return Record{}, ErrInvalidEncoding
	}
	if binary.LittleEndian.Uint32(src[124:128]) != crc32.Checksum(src[:124], checksumTable) {
		return Record{}, ErrChecksumMismatch
	}
	if binary.LittleEndian.Uint16(src[8:10]) != 1 {
		return Record{}, ErrUnsupportedVersion
	}
	if src[10] != 0 || src[11] != 0 || binary.LittleEndian.Uint32(src[12:16]) != RecordSize {
		return Record{}, ErrInvalidEncoding
	}
	for _, b := range src[112:124] {
		if b != 0 {
			return Record{}, ErrInvalidEncoding
		}
	}
	var v Record
	copy(v.DatabaseID[:], src[16:32])
	v.NodeID = binary.LittleEndian.Uint64(src[32:40])
	v.Generation = binary.LittleEndian.Uint64(src[40:48])
	v.LastIncludedIndex = binary.LittleEndian.Uint64(src[48:56])
	v.LastIncludedTerm = binary.LittleEndian.Uint64(src[56:64])
	v.FirstSequence = binary.LittleEndian.Uint64(src[64:72])
	v.SnapshotSize = binary.LittleEndian.Uint64(src[72:80])
	v.SnapshotChecksum = binary.LittleEndian.Uint32(src[80:84])
	v.ProfileID = binary.LittleEndian.Uint32(src[84:88])
	for i := range v.Members {
		v.Members[i] = binary.LittleEndian.Uint64(src[88+i*8 : 96+i*8])
	}
	if err := validate(v); err != nil {
		return Record{}, err
	}
	return v, nil
}
