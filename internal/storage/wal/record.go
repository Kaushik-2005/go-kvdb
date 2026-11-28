package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

const (
	// FileHeaderSize is the fixed WAL file-header length.
	FileHeaderSize = 16

	// RecordHeaderSize is the fixed record-envelope length.
	RecordHeaderSize = 32

	// MinCommandPayloadSize is the minimum opaque command length.
	MinCommandPayloadSize = 41

	// MaxCommandPayloadSize is the absolute command-envelope payload limit.
	// Canonical KV commands have a smaller maximum valid encoding.
	MaxCommandPayloadSize = 135168

	// MinCommandRecordSize included the envelope and minimum payload.
	MinCommandRecordSize = RecordHeaderSize + MinCommandPayloadSize

	// MaxCommandRecordSize includes the envelope and absolute payload limit.
	MaxCommandRecordSize = RecordHeaderSize + MaxCommandPayloadSize

	// StandaloneMode is the supported WAL mode byte.
	StandaloneMode uint8 = 1

	fileMagic = "GOKVDBWL"

	fileVersion   uint16 = 1
	recordVersion byte   = 1
)

var (
	// ErrInvalidEncoding identifies malformed WAL bytes or fields.
	ErrInvalidEncoding = errors.New("wal: invalid encoding")

	// ErrUnsupportedVersion identifies an unsupported encoding version.
	ErrUnsupportedVersion = errors.New("wal: unsupported version")

	// ErrUnsupportedMode identifies an unsupported storage mode.
	ErrUnsupportedMode = errors.New("wal: unsupported mode")

	// ErrChecksumMismatch identifies a failed header or payload checksum.
	ErrChecksumMismatch = errors.New("wal: checksum mismatch")
)

// This shared lookup table must never be modified.
var walCRCTable = crc32.MakeTable(crc32.Castagnoli)

// FileHeader identifies a WAL file's operating mode.
type FileHeader struct {
	Mode uint8
}

// RecordType identifies a supported standalone record.
type RecordType uint8

const (
	// RecordCommand contains an opaque canonical command.
	RecordCommand RecordType = 0x01

	// RecordSegmentDescriptor contains segment identity metadata.
	RecordSegmentDescriptor RecordType = 0x10
)

// Record borrows Payload for encoding or after view decoding.
type Record struct {
	Type    RecordType
	Index   uint64
	Term    uint64
	Payload []byte
}

// RecordHeader contains validated envelope fields.
//
// It does not establish payload integrity, global index continuity
// or a descriptor's position is a segment.
type RecordHeader struct {
	TotalLength uint32
	Type        RecordType
	Index       uint64
	Term        uint64
	PayloadCRC  uint32
}

// EncodeFileHeader writes a standalone file header.
//
// Failure writes nothing. Success changes only dst[:FileHeaderSize]
func EncodeFileHeader(dst []byte, h FileHeader) (int, error) {
	if h.Mode != StandaloneMode {
		return 0, ErrUnsupportedMode
	}
	if len(dst) < FileHeaderSize {
		return 0, io.ErrShortBuffer
	}

	out := dst[:FileHeaderSize]
	clear(out)
	copy(out[:8], fileMagic)
	binary.LittleEndian.PutUint16(out[8:10], fileVersion)
	out[10] = h.Mode
	putChecksum(out[12:16], out[:12])

	return FileHeaderSize, nil
}

// DecodeFileHeader validates an exact fixed-length file header.
// Failure returns a zero FileHeader.
func DecodeFileHeader(src []byte) (FileHeader, error) {
	if err := exactLength(src, FileHeaderSize); err != nil {
		return FileHeader{}, err
	}
	if !checksumMatches(src[12:16], src[:12]) {
		return FileHeader{}, ErrChecksumMismatch
	}
	if string(src[:8]) != fileMagic {
		return FileHeader{}, ErrInvalidEncoding
	}
	if binary.LittleEndian.Uint16(src[8:10]) != fileVersion {
		return FileHeader{}, ErrUnsupportedVersion
	}
	if src[11] != 0 {
		return FileHeader{}, ErrInvalidEncoding
	}
	if src[10] != StandaloneMode {
		return FileHeader{}, ErrUnsupportedMode
	}

	return FileHeader{Mode: src[10]}, nil
}

// RecordEncodedSize validates r and returns its total encoded length.
//
// Command payloads are opaque. Descriptor payloads receive full validation.
func RecordEncodedSize(r Record) (int, error) {
	payloadSize := uint64(len(r.Payload))
	if payloadSize > MaxCommandPayloadSize {
		return 0, ErrInvalidEncoding
	}

	total := uint64(RecordHeaderSize) + payloadSize
	if err := validateEnvelope(r.Type, r.Index, r.Term, total); err != nil {
		return 0, err
	}
	if r.Type == RecordSegmentDescriptor {
		if _, err := DecodeSegmentDescriptorPayload(r.Payload); err != nil {
			return 0, err
		}
	}

	// Type-specific validation bounds total well below the minimum int limit.
	return int(total), nil
}

// EncodeRecord writes a complete record into caller-owned storage.
//
// Validation precedes destination-length checking. Failure writes nothing.
// Success changes only dst[:n]. dst must not overlap r.Payload.
// The function retains no caller-owned buffers.
func EncodeRecord(dst []byte, r Record) (int, error) {
	size, err := RecordEncodedSize(r)
	if err != nil {
		return 0, err
	}
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}

	out := dst[:size]
	payload := out[RecordHeaderSize:]
	copy(payload, r.Payload)

	encodeRecordHeaderInto(out[:RecordHeaderSize], RecordHeader{
		TotalLength: uint32(size),
		Type:        r.Type,
		Index:       r.Index,
		Term:        r.Term,
		PayloadCRC:  crc32.Checksum(payload, walCRCTable),
	})
	return size, nil
}

// encodeRecordHeaderInto requires validates fields and at least 32 bytes.
func encodeRecordHeaderInto(dst []byte, h RecordHeader) {
	header := dst[:RecordHeaderSize]
	clear(header)

	binary.LittleEndian.PutUint32(header[:4], h.TotalLength)
	header[4] = recordVersion
	header[5] = byte(h.Type)
	binary.LittleEndian.PutUint64(header[8:16], h.Index)
	binary.LittleEndian.PutUint64(header[16:24], h.Term)
	binary.LittleEndian.PutUint32(header[24:28], h.PayloadCRC)
	putChecksum(header[28:32], header[:28])
}

// DecodeRecordHeader validates an exact 32-byte envelope.
//
// It verifies the checksum before interpreting fields or trusting length.
// Failure returns a zero RecordHeader.
func DecodeRecordHeader(src []byte) (RecordHeader, error) {
	if err := exactLength(src, RecordHeaderSize); err != nil {
		return RecordHeader{}, err
	}
	if !checksumMatches(src[28:32], src[:28]) {
		return RecordHeader{}, ErrChecksumMismatch
	}
	if src[4] != recordVersion {
		return RecordHeader{}, ErrUnsupportedVersion
	}
	if src[6] != 0 || src[7] != 0 {
		return RecordHeader{}, ErrInvalidEncoding
	}

	h := RecordHeader{
		TotalLength: binary.LittleEndian.Uint32(src[:4]),
		Type:        RecordType(src[5]),
		Index:       binary.LittleEndian.Uint64(src[8:16]),
		Term:        binary.LittleEndian.Uint64(src[16:24]),
		PayloadCRC:  binary.LittleEndian.Uint32(src[24:28]),
	}
	if err := validateEnvelope(
		h.Type, h.Index, h.Term, uint64(h.TotalLength),
	); err != nil {
		return RecordHeader{}, err
	}

	return h, nil
}

// DecodeRecordView validates one exact complete record.
//
// Payload borrows src and has capacity restricted to its length.
// The caller must keep src unchanged while using the returned view.
// Failure returns a zero Record.
//
// io.ErrUnexpectedEOF alone does not authorize filesystem truncation.
func DecodeRecordView(src []byte) (Record, error) {
	if len(src) < RecordHeaderSize {
		return Record{}, io.ErrUnexpectedEOF
	}

	h, err := DecodeRecordHeader(src[:RecordHeaderSize])
	if err != nil {
		return Record{}, err
	}

	// Header validation has bounded TotalLength before conversion or slicing.
	total := int(h.TotalLength)
	if len(src) < total {
		return Record{}, io.ErrUnexpectedEOF
	}
	if len(src) != total {
		return Record{}, ErrInvalidEncoding
	}

	payload := src[RecordHeaderSize:total:total]
	if crc32.Checksum(payload, walCRCTable) != h.PayloadCRC {
		return Record{}, ErrChecksumMismatch
	}
	if h.Type == RecordSegmentDescriptor {
		if _, err := DecodeSegmentDescriptorPayload(payload); err != nil {
			return Record{}, err
		}
	}

	return Record{
		Type:    h.Type,
		Index:   h.Index,
		Term:    h.Term,
		Payload: payload,
	}, nil
}

func validateEnvelope(
	recordType RecordType,
	index uint64,
	term uint64,
	total uint64,
) error {
	switch recordType {
	case RecordCommand:
		if index == 0 || term != 0 {
			return ErrInvalidEncoding
		}
		if total < MinCommandRecordSize || total > MaxCommandRecordSize {
			return ErrInvalidEncoding
		}
	case RecordSegmentDescriptor:
		if index != 0 || term != 0 {
			return ErrInvalidEncoding
		}
		if total != SegmentDescriptorRecordSize {
			return ErrInvalidEncoding
		}
	default:
		return ErrInvalidEncoding
	}
	return nil
}

func exactLength(src []byte, size int) error {
	if len(src) < size {
		return io.ErrUnexpectedEOF
	}
	if len(src) != size {
		return ErrInvalidEncoding
	}
	return nil
}

func checksumMatches(stored, data []byte) bool {
	return binary.LittleEndian.Uint32(stored) ==
		crc32.Checksum(data, walCRCTable)
}

func putChecksum(dst, data []byte) {
	binary.LittleEndian.PutUint32(
		dst, crc32.Checksum(data, walCRCTable),
	)
}
