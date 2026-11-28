package wal

import (
	"encoding/binary"
	"errors"
	"io"
)

const (
	// SegmentDescriptorPayloadSize is the fixed descriptor payload length.
	SegmentDescriptorPayloadSize = 32

	// SegmentDescriptorRecordSize includes its record envelope.
	SegmentDescriptorRecordSize = RecordHeaderSize +
		SegmentDescriptorPayloadSize

	// SegmentPrefixSize includes the file header and descriptor record.
	SegmentPrefixSize = FileHeaderSize + SegmentDescriptorRecordSize

	// SegmentNameSize is the exact canonical filename length.
	SegmentNameSize = 24
)

// ErrInvalidSegmentName identifies a noncanonical segment filename.
var ErrInvalidSegmentName = errors.New("wal: invalid segment name")

// SegmentDescriptor identifies a segment and its first expected command.
type SegmentDescriptor struct {
	DatabaseID        [16]byte
	SegmentNumber     uint64
	FirstCommandIndex uint64
}

// EncodeSegmentDescriptorPayload writes a canonical descriptor payload.
//
// Failure writes nothing. Success changes only the exact payload prefix.
func EncodeSegmentDescriptorPayload(
	dst []byte,
	d SegmentDescriptor,
) (int, error) {
	if err := validateDescriptor(d); err != nil {
		return 0, err
	}
	if len(dst) < SegmentDescriptorPayloadSize {
		return 0, io.ErrShortBuffer
	}

	out := dst[:SegmentDescriptorPayloadSize]
	copy(out[:16], d.DatabaseID[:])
	binary.LittleEndian.PutUint64(out[16:24], d.SegmentNumber)
	binary.LittleEndian.PutUint64(out[24:32], d.FirstCommandIndex)

	return SegmentDescriptorPayloadSize, nil
}

// DecodeSegmentDescriptorPayload validates an exact descriptor payload.
//
// The returned database ID owns its bytes. Failure returns a zero value.
func DecodeSegmentDescriptorPayload(
	src []byte,
) (SegmentDescriptor, error) {
	if err := exactLength(src, SegmentDescriptorPayloadSize); err != nil {
		return SegmentDescriptor{}, err
	}

	d := SegmentDescriptor{
		SegmentNumber:     binary.LittleEndian.Uint64(src[16:24]),
		FirstCommandIndex: binary.LittleEndian.Uint64(src[24:32]),
	}
	copy(d.DatabaseID[:], src[:16])
	if err := validateDescriptor(d); err != nil {
		return SegmentDescriptor{}, err
	}

	return d, nil
}

// FormatSegmentName writes exactly 20 decimal digits followed by ".wal".
//
// The number is validated before destination length. Failure writes nothing.
// Success leaves the destination suffix unchanged.
func FormatSegmentName(dst []byte, number uint64) (int, error) {
	if number == 0 {
		return 0, ErrInvalidSegmentName
	}
	if len(dst) < SegmentNameSize {
		return 0, io.ErrShortBuffer
	}

	for position := 19; position >= 0; position-- {
		dst[position] = byte('0' + number%10)
		number /= 10
	}
	copy(dst[20:24], ".wal")

	return SegmentNameSize, nil
}

// ParseSegmentName validates an exact canonical positive uint64 filename.
func ParseSegmentName(name string) (uint64, error) {
	if len(name) != SegmentNameSize || name[20:] != ".wal" {
		return 0, ErrInvalidSegmentName
	}

	const maximum = ^uint64(0)
	var number uint64
	for position := 0; position < 20; position++ {
		character := name[position]
		if character < '0' || character > '9' {
			return 0, ErrInvalidSegmentName
		}
		digit := uint64(character - '0')
		if number > (maximum-digit)/10 {
			return 0, ErrInvalidSegmentName
		}
		number = number*10 + digit
	}
	if number == 0 {
		return 0, ErrInvalidSegmentName
	}

	return number, nil
}

func validateDescriptor(d SegmentDescriptor) error {
	if d.DatabaseID == ([16]byte{}) ||
		d.SegmentNumber == 0 || d.FirstCommandIndex == 0 {
		return ErrInvalidEncoding
	}
	return nil
}
