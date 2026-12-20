package wal

import (
	"encoding/binary"
	"hash/crc32"
	"io"
)

const (
	// RaftFileHeaderSize is the replicated-journal file-header length.
	RaftFileHeaderSize = 64

	// RaftMutationHeaderSize is the replicated mutation-header length.
	RaftMutationHeaderSize = 64

	// MaxRaftCommandSize bounds opaque replicated command bytes.
	MaxRaftCommandSize = 135168

	// MaxRaftMutationSize includes the header and maximum command.
	MaxRaftMutationSize = RaftMutationHeaderSize + MaxRaftCommandSize

	// MinRaftSegmentTarget fits a file header and maximum mutation.
	MinRaftSegmentTarget = RaftFileHeaderSize + MaxRaftMutationSize

	raftFileMagic              = "GOKVDBRJ"
	raftFileVersion     uint16 = 1
	raftMutationVersion byte   = 1
)

// RaftFileHeader binds a segment to independently supplied database/node
// identities. FirstJournalSequence is independent of the logical log index.
type RaftFileHeader struct {
	DatabaseID           [16]byte
	NodeID               uint64
	SegmentNumber        uint64
	FirstJournalSequence uint64
}

// RaftEntryKind identifies the entry installed by a journal mutation.
type RaftEntryKind uint8

const (
	// RaftEntryCommand contains opaque nonempty command bytes.
	RaftEntryCommand RaftEntryKind = 0x01

	// RaftEntryNoop contains no command bytes.
	RaftEntryNoop RaftEntryKind = 0x02
)

// RaftMutationHeader contains structurally validated mutation metadata.
// Decoding this header alone does not validate command bytes or history.
type RaftMutationHeader struct {
	TotalLength        uint32
	Kind               RaftEntryKind
	JournalSequence    uint64
	ReplacementIndex   uint64
	RetainedPrefixTerm uint64
	EntryTerm          uint64
	CommandLength      uint32
	CommandCRC         uint32
}

// RaftMutation installs one entry and removes the logical suffix starting
// at ReplacementIndex. It does not physically truncate the journal.
//
// Command borrows caller storage during encoding and source storage after
// decoding. This representation does not authorize replacing committed data.
type RaftMutation struct {
	Kind               RaftEntryKind
	JournalSequence    uint64
	ReplacementIndex   uint64
	RetainedPrefixTerm uint64
	EntryTerm          uint64
	Command            []byte
}

// EncodeRaftFileHeader writes one canonical header.
// Validation precedes destination checking. Failure writes nothing.
// Success preserves the destination suffix. No caller storage is retained.
func EncodeRaftFileHeader(dst []byte, h RaftFileHeader) (int, error) {
	if err := validateRaftFileHeader(h); err != nil {
		return 0, err
	}
	if len(dst) < RaftFileHeaderSize {
		return 0, io.ErrShortBuffer
	}

	out := dst[:RaftFileHeaderSize]
	clear(out)
	copy(out[:8], raftFileMagic)
	binary.LittleEndian.PutUint16(out[8:10], raftFileVersion)
	binary.LittleEndian.PutUint32(out[12:16], RaftFileHeaderSize)
	copy(out[16:32], h.DatabaseID[:])
	binary.LittleEndian.PutUint64(out[32:40], h.NodeID)
	binary.LittleEndian.PutUint64(out[40:48], h.SegmentNumber)
	binary.LittleEndian.PutUint64(out[48:56], h.FirstJournalSequence)
	putChecksum(out[60:64], out[:60])
	return RaftFileHeaderSize, nil
}

// DecodeRaftFileHeader validates exactly one header.
// Validation order is length, magic, checksum, version, embedded length,
// reserved bytes, then identity and counter fields.
// Every failure returns a zero header.
func DecodeRaftFileHeader(src []byte) (RaftFileHeader, error) {
	if err := exactLength(src, RaftFileHeaderSize); err != nil {
		return RaftFileHeader{}, err
	}
	if string(src[:8]) != raftFileMagic {
		return RaftFileHeader{}, ErrInvalidEncoding
	}
	if !checksumMatches(src[60:64], src[:60]) {
		return RaftFileHeader{}, ErrChecksumMismatch
	}
	if binary.LittleEndian.Uint16(src[8:10]) != raftFileVersion {
		return RaftFileHeader{}, ErrUnsupportedVersion
	}
	if binary.LittleEndian.Uint32(src[12:16]) != RaftFileHeaderSize {
		return RaftFileHeader{}, ErrInvalidEncoding
	}
	if src[10] != 0 || src[11] != 0 {
		return RaftFileHeader{}, ErrInvalidEncoding
	}
	for _, value := range src[56:60] {
		if value != 0 {
			return RaftFileHeader{}, ErrInvalidEncoding
		}
	}

	h := RaftFileHeader{
		NodeID:               binary.LittleEndian.Uint64(src[32:40]),
		SegmentNumber:        binary.LittleEndian.Uint64(src[40:48]),
		FirstJournalSequence: binary.LittleEndian.Uint64(src[48:56]),
	}
	copy(h.DatabaseID[:], src[16:32])
	if err := validateRaftFileHeader(h); err != nil {
		return RaftFileHeader{}, err
	}
	return h, nil
}

func validateRaftFileHeader(h RaftFileHeader) error {
	if h.DatabaseID == ([16]byte{}) ||
		h.NodeID == 0 ||
		h.SegmentNumber == 0 ||
		h.FirstJournalSequence == 0 {
		return ErrInvalidEncoding
	}
	return nil
}

// EncodeRaftMutationHeader writes a canonical header without command bytes.
// The caller supplies CommandCRC; complete encoding computes it instead.
// Validation precedes destination checking. Failure writes nothing.
// Success preserves the destination suffix. No caller storage is retained.
func EncodeRaftMutationHeader(dst []byte, h RaftMutationHeader) (int, error) {
	if err := validateRaftMutationHeader(h); err != nil {
		return 0, err
	}
	if len(dst) < RaftMutationHeaderSize {
		return 0, io.ErrShortBuffer
	}
	encodeRaftMutationHeaderInto(dst, h)
	return RaftMutationHeaderSize, nil
}

func encodeRaftMutationHeaderInto(dst []byte, h RaftMutationHeader) {
	out := dst[:RaftMutationHeaderSize]
	clear(out)
	binary.LittleEndian.PutUint32(out[:4], h.TotalLength)
	out[4] = raftMutationVersion
	out[5] = byte(h.Kind)
	binary.LittleEndian.PutUint64(out[8:16], h.JournalSequence)
	binary.LittleEndian.PutUint64(out[16:24], h.ReplacementIndex)
	binary.LittleEndian.PutUint64(out[24:32], h.RetainedPrefixTerm)
	binary.LittleEndian.PutUint64(out[32:40], h.EntryTerm)
	binary.LittleEndian.PutUint32(out[40:44], h.CommandLength)
	binary.LittleEndian.PutUint32(out[44:48], h.CommandCRC)
	putChecksum(out[60:64], out[:60])
}

// DecodeRaftMutationHeader validates exactly one mutation header.
// Header integrity is checked before interpreting its length fields.
// Every failure returns a zero header.
func DecodeRaftMutationHeader(src []byte) (RaftMutationHeader, error) {
	if err := exactLength(src, RaftMutationHeaderSize); err != nil {
		return RaftMutationHeader{}, err
	}
	if !checksumMatches(src[60:64], src[:60]) {
		return RaftMutationHeader{}, ErrChecksumMismatch
	}
	if src[4] != raftMutationVersion {
		return RaftMutationHeader{}, ErrUnsupportedVersion
	}
	kind := RaftEntryKind(src[5])
	if kind != RaftEntryCommand && kind != RaftEntryNoop {
		return RaftMutationHeader{}, ErrInvalidEncoding
	}
	if src[6] != 0 || src[7] != 0 {
		return RaftMutationHeader{}, ErrInvalidEncoding
	}
	for _, value := range src[48:60] {
		if value != 0 {
			return RaftMutationHeader{}, ErrInvalidEncoding
		}
	}

	h := RaftMutationHeader{
		TotalLength:        binary.LittleEndian.Uint32(src[:4]),
		Kind:               kind,
		JournalSequence:    binary.LittleEndian.Uint64(src[8:16]),
		ReplacementIndex:   binary.LittleEndian.Uint64(src[16:24]),
		RetainedPrefixTerm: binary.LittleEndian.Uint64(src[24:32]),
		EntryTerm:          binary.LittleEndian.Uint64(src[32:40]),
		CommandLength:      binary.LittleEndian.Uint32(src[40:44]),
		CommandCRC:         binary.LittleEndian.Uint32(src[44:48]),
	}
	if err := validateRaftMutationHeader(h); err != nil {
		return RaftMutationHeader{}, err
	}
	return h, nil
}

func validateRaftMutationHeader(h RaftMutationHeader) error {
	if h.Kind != RaftEntryCommand && h.Kind != RaftEntryNoop {
		return ErrInvalidEncoding
	}
	if h.TotalLength < RaftMutationHeaderSize || h.TotalLength > MaxRaftMutationSize {
		return ErrInvalidEncoding
	}
	if h.JournalSequence == 0 || h.ReplacementIndex == 0 {
		return ErrInvalidEncoding
	}
	if (h.ReplacementIndex == 1 && h.RetainedPrefixTerm != 0) ||
		(h.ReplacementIndex > 1 && h.RetainedPrefixTerm == 0) {
		return ErrInvalidEncoding
	}
	if h.EntryTerm == 0 || h.RetainedPrefixTerm > h.EntryTerm {
		return ErrInvalidEncoding
	}
	if h.CommandLength > MaxRaftCommandSize {
		return ErrInvalidEncoding
	}
	if (h.Kind == RaftEntryCommand && h.CommandLength == 0) ||
		(h.Kind == RaftEntryNoop && h.CommandLength != 0) {
		return ErrInvalidEncoding
	}
	if uint64(h.TotalLength) != uint64(RaftMutationHeaderSize)+uint64(h.CommandLength) {
		return ErrInvalidEncoding
	}
	if h.Kind == RaftEntryNoop && h.CommandCRC != 0 {
		return ErrInvalidEncoding
	}
	return nil
}

func raftHeaderForMutation(v RaftMutation) (RaftMutationHeader, error) {
	// Bound the slice length before arithmetic or conversion.
	if len(v.Command) > MaxRaftCommandSize {
		return RaftMutationHeader{}, ErrInvalidEncoding
	}
	h := RaftMutationHeader{
		TotalLength:        uint32(RaftMutationHeaderSize + len(v.Command)),
		Kind:               v.Kind,
		JournalSequence:    v.JournalSequence,
		ReplacementIndex:   v.ReplacementIndex,
		RetainedPrefixTerm: v.RetainedPrefixTerm,
		EntryTerm:          v.EntryTerm,
		CommandLength:      uint32(len(v.Command)),
	}
	if err := validateRaftMutationHeader(h); err != nil {
		return RaftMutationHeader{}, err
	}
	return h, nil
}

// RaftMutationEncodedSize validates an individual mutation.
// It does not validate journal sequence continuity or replacement history.
func RaftMutationEncodedSize(v RaftMutation) (int, error) {
	h, err := raftHeaderForMutation(v)
	if err != nil {
		return 0, err
	}
	return int(h.TotalLength), nil
}

// EncodeRaftMutation writes one complete mutation into caller-owned storage.
// Failure writes nothing. Success preserves the unused destination suffix.
// dst must not overlap v.Command. No caller storage is retained.
func EncodeRaftMutation(dst []byte, v RaftMutation) (int, error) {
	h, err := raftHeaderForMutation(v)
	if err != nil {
		return 0, err
	}
	size := int(h.TotalLength)
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}
	out := dst[:size]
	command := out[RaftMutationHeaderSize:]
	copy(command, v.Command)
	h.CommandCRC = crc32.Checksum(command, walCRCTable)
	encodeRaftMutationHeaderInto(out, h)
	return size, nil
}

// DecodeRaftMutationView validates exactly one complete mutation.
// Command borrows src, is read-only by contract, and has restricted capacity.
// Keep src unchanged while consuming the result.
// Every failure returns a zero mutation. Unexpected EOF alone grants no repair
// authority; the scanner must establish historical and EOF agreement.
func DecodeRaftMutationView(src []byte) (RaftMutation, error) {
	if len(src) < RaftMutationHeaderSize {
		return RaftMutation{}, io.ErrUnexpectedEOF
	}
	h, err := DecodeRaftMutationHeader(src[:RaftMutationHeaderSize])
	if err != nil {
		return RaftMutation{}, err
	}
	total := int(h.TotalLength)
	if len(src) < total {
		return RaftMutation{}, io.ErrUnexpectedEOF
	}
	if len(src) != total {
		return RaftMutation{}, ErrInvalidEncoding
	}
	command := src[RaftMutationHeaderSize:total:total]
	if crc32.Checksum(command, walCRCTable) != h.CommandCRC {
		return RaftMutation{}, ErrChecksumMismatch
	}
	return RaftMutation{
		Kind:               h.Kind,
		JournalSequence:    h.JournalSequence,
		ReplacementIndex:   h.ReplacementIndex,
		RetainedPrefixTerm: h.RetainedPrefixTerm,
		EntryTerm:          h.EntryTerm,
		Command:            command,
	}, nil
}
