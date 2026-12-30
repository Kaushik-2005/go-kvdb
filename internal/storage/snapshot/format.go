// Package snapshot provides bounded durable snapshot representations.
// It does not decide when snapshots may be captured, compacted or installed.
package snapshot

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

const (
	// HeaderSize is the exact V1 snapshot header length.
	HeaderSize = 96
	// MaxSnapshotSize bounds the complete file, including its header. It is
	// a format ceiling, not an allocation size or resource-budget default.
	MaxSnapshotSize uint64 = 512 << 20
)

const (
	headerMagic                 = "GOKVDBSN"
	headerVersion        uint16 = 1
	supportedProfile     uint32 = 1
	headerChecksumOffset        = 92
)

var (
	// ErrInvalidEncoding identifies malformed fields, magic or lengths.
	ErrInvalidEncoding = errors.New("snapshot: invalid encoding")
	// ErrUnsupportedVersion identifies an unsupported snapshot version.
	ErrUnsupportedVersion = errors.New("snapshot: unsupported version")
	// ErrUnsupportedProfile identifies an unsupported semantics profile.
	ErrUnsupportedProfile = errors.New("snapshot: unsupported profile")
	// ErrChecksumMismatch identifies a failed header or body CRC-32C check.
	ErrChecksumMismatch = errors.New("snapshot: checksum mismatch")
	// ErrSnapshotTooLarge identifies an oversized encoder body length.
	// An oversized declared length during decoding is ErrInvalidEncoding.
	ErrSnapshotTooLarge = errors.New("snapshot: snapshot too large")
)

// Initialized once and never modified by this package.
var headerCRCTable = crc32.MakeTable(crc32.Castagnoli)

// Header is independently owned snapshot metadata. BodyLength excludes the
// header; BodyChecksum describes all body bytes, which this codec does not
// inspect. Members is the fixed three-member group in ascending ID order.
//
// Structural validity does not establish expected identity/membership, an
// applied boundary, body integrity or durability. The coordinator checks those
// relationships. No local-node ID is encoded, allowing transfer between members.
type Header struct {
	DatabaseID        [16]byte
	ProfileID         uint32
	Members           [3]uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	BodyLength        uint64
	BodyChecksum      uint32
}

// EncodeHeader writes exactly HeaderSize bytes into caller-owned storage.
// Validation precedes destination-length checking. Failure writes zero bytes
// and preserves dst; success clears reserved fields and preserves its suffix.
// It allocates no replacement buffer and retains no input references.
func EncodeHeader(dst []byte, h Header) (int, error) {
	if err := validateHeader(h); err != nil {
		return 0, err
	}
	if len(dst) < HeaderSize {
		return 0, io.ErrShortBuffer
	}
	out := dst[:HeaderSize]
	clear(out)
	copy(out[:8], headerMagic)
	binary.LittleEndian.PutUint16(out[8:10], headerVersion)
	binary.LittleEndian.PutUint32(out[12:16], HeaderSize)
	copy(out[16:32], h.DatabaseID[:])
	binary.LittleEndian.PutUint32(out[32:36], h.ProfileID)
	binary.LittleEndian.PutUint64(out[40:48], h.LastIncludedIndex)
	binary.LittleEndian.PutUint64(out[48:56], h.LastIncludedTerm)
	binary.LittleEndian.PutUint64(out[56:64], h.BodyLength)
	for index, member := range h.Members {
		offset := 64 + index*8
		binary.LittleEndian.PutUint64(out[offset:offset+8], member)
	}
	binary.LittleEndian.PutUint32(out[88:92], h.BodyChecksum)
	binary.LittleEndian.PutUint32(out[headerChecksumOffset:],
		crc32.Checksum(out[:headerChecksumOffset], headerCRCTable))
	return HeaderSize, nil
}

// DecodeHeader validates exactly HeaderSize bytes and returns owned fields.
// Validation order is supplied length, magic, header checksum, version,
// embedded length, reserved fields, profile, database ID, membership, index,
// term and body-length bounds. Every failure returns a zero Header.
//
// Header validity neither validates body bytes nor authorizes allocating
// BodyLength bytes. The future body reader must use independent bounded I/O.
func DecodeHeader(src []byte) (Header, error) {
	if len(src) < HeaderSize {
		return Header{}, io.ErrUnexpectedEOF
	}
	if len(src) != HeaderSize {
		return Header{}, ErrInvalidEncoding
	}
	if string(src[:8]) != headerMagic {
		return Header{}, ErrInvalidEncoding
	}
	if binary.LittleEndian.Uint32(src[headerChecksumOffset:]) !=
		crc32.Checksum(src[:headerChecksumOffset], headerCRCTable) {
		return Header{}, ErrChecksumMismatch
	}
	if binary.LittleEndian.Uint16(src[8:10]) != headerVersion {
		return Header{}, ErrUnsupportedVersion
	}
	if binary.LittleEndian.Uint32(src[12:16]) != HeaderSize {
		return Header{}, ErrInvalidEncoding
	}
	if src[10] != 0 || src[11] != 0 ||
		src[36] != 0 || src[37] != 0 || src[38] != 0 || src[39] != 0 {
		return Header{}, ErrInvalidEncoding
	}
	var h Header
	copy(h.DatabaseID[:], src[16:32])
	h.ProfileID = binary.LittleEndian.Uint32(src[32:36])
	h.LastIncludedIndex = binary.LittleEndian.Uint64(src[40:48])
	h.LastIncludedTerm = binary.LittleEndian.Uint64(src[48:56])
	h.BodyLength = binary.LittleEndian.Uint64(src[56:64])
	for index := range h.Members {
		offset := 64 + index*8
		h.Members[index] = binary.LittleEndian.Uint64(src[offset : offset+8])
	}
	h.BodyChecksum = binary.LittleEndian.Uint32(src[88:92])
	if err := validateHeader(h); err != nil {
		if err == ErrSnapshotTooLarge {
			err = ErrInvalidEncoding
		}
		return Header{}, err
	}
	return h, nil
}

func validateHeader(h Header) error {
	if h.ProfileID != supportedProfile {
		return ErrUnsupportedProfile
	}
	if h.DatabaseID == ([16]byte{}) {
		return ErrInvalidEncoding
	}
	if h.Members[0] == 0 || h.Members[0] >= h.Members[1] ||
		h.Members[1] >= h.Members[2] {
		return ErrInvalidEncoding
	}
	if h.LastIncludedIndex == 0 || h.LastIncludedTerm == 0 || h.BodyLength == 0 {
		return ErrInvalidEncoding
	}
	// Check before any complete-file-length addition or integer conversion.
	if h.BodyLength > MaxSnapshotSize-HeaderSize {
		return ErrSnapshotTooLarge
	}
	return nil
}
