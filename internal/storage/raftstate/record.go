// Package raftstate provides durable Raft election-state representations.
// It does not make consensus decisions.
package raftstate

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

// RecordSize is the exact length of a V1 hard-state record.
const RecordSize = 80

const (
	recordMagic           = "GOKVDBHS"
	recordVersion  uint16 = 1
	checksumOffset        = 76
)

var (
	// ErrInvalidEncoding identifies malformed fields, magic, or lengths.
	ErrInvalidEncoding = errors.New("raftstate: invalid encoding")
	// ErrUnsupportedVersion identifies an unsupported record version.
	ErrUnsupportedVersion = errors.New("raftstate: unsupported version")
	// ErrChecksumMismatch identifies a failed CRC-32C verification.
	ErrChecksumMismatch = errors.New("raftstate: checksum mismatch")
)

// Initialized once and never modified by this package.
var recordCRCTable = crc32.MakeTable(crc32.Castagnoli)

// Record is an owned value representing one durable hard-state generation.
// Generation is independent of the Raft term and driver persistence IDs.
// Record validation does not establish legal historical transitions.
type Record struct {
	DatabaseID [16]byte
	NodeID     uint64
	Generation uint64
	Term       uint64
	VotedFor   uint64
}

// EncodeRecord writes one canonical record into caller-owned storage.
// Validation precedes destination-length checking. Failure writes nothing.
// Success changes only dst[:RecordSize]. No input is retained.
func EncodeRecord(dst []byte, v Record) (int, error) {
	if err := validateRecord(v); err != nil {
		return 0, err
	}
	if len(dst) < RecordSize {
		return 0, io.ErrShortBuffer
	}
	out := dst[:RecordSize]
	clear(out)
	copy(out[:8], recordMagic)
	binary.LittleEndian.PutUint16(out[8:10], recordVersion)
	binary.LittleEndian.PutUint32(out[12:16], RecordSize)
	copy(out[16:32], v.DatabaseID[:])
	binary.LittleEndian.PutUint64(out[32:40], v.NodeID)
	binary.LittleEndian.PutUint64(out[40:48], v.Generation)
	binary.LittleEndian.PutUint64(out[48:56], v.Term)
	binary.LittleEndian.PutUint64(out[56:64], v.VotedFor)
	binary.LittleEndian.PutUint32(out[checksumOffset:],
		crc32.Checksum(out[:checksumOffset], recordCRCTable))
	return RecordSize, nil
}

// DecodeRecord validates exactly one record and returns independently owned
// fields. Failure returns a zero Record. Validation order is length, magic,
// checksum, version, embedded length, reserved bytes, and record fields.
func DecodeRecord(src []byte) (Record, error) {
	if len(src) < RecordSize {
		return Record{}, io.ErrUnexpectedEOF
	}
	if len(src) > RecordSize {
		return Record{}, ErrInvalidEncoding
	}
	if string(src[:8]) != recordMagic {
		return Record{}, ErrInvalidEncoding
	}
	if binary.LittleEndian.Uint32(src[checksumOffset:]) !=
		crc32.Checksum(src[:checksumOffset], recordCRCTable) {
		return Record{}, ErrChecksumMismatch
	}
	if binary.LittleEndian.Uint16(src[8:10]) != recordVersion {
		return Record{}, ErrUnsupportedVersion
	}
	if binary.LittleEndian.Uint32(src[12:16]) != RecordSize {
		return Record{}, ErrInvalidEncoding
	}
	if src[10] != 0 || src[11] != 0 {
		return Record{}, ErrInvalidEncoding
	}
	for _, b := range src[64:76] {
		if b != 0 {
			return Record{}, ErrInvalidEncoding
		}
	}
	var v Record
	copy(v.DatabaseID[:], src[16:32])
	v.NodeID = binary.LittleEndian.Uint64(src[32:40])
	v.Generation = binary.LittleEndian.Uint64(src[40:48])
	v.Term = binary.LittleEndian.Uint64(src[48:56])
	v.VotedFor = binary.LittleEndian.Uint64(src[56:64])
	if err := validateRecord(v); err != nil {
		return Record{}, err
	}
	return v, nil
}

func validateRecord(v Record) error {
	if v.DatabaseID == ([16]byte{}) || v.NodeID == 0 ||
		v.Generation == 0 || (v.Term == 0 && v.VotedFor != 0) {
		return ErrInvalidEncoding
	}
	return nil
}
