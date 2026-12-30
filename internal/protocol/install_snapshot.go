package protocol

import (
	"encoding/binary"
	"hash/crc32"
	"io"
)

const (
	InstallSnapshotRequestPrefixSize          = 64
	InstallSnapshotResponsePayloadSize        = 32
	MaxSnapshotChunkSize                      = 64 << 10
	MaxInstallSnapshotFileSize         uint64 = 512 << 20
	MaxInstallSnapshotPayloadSize             = InstallSnapshotRequestPrefixSize + MaxSnapshotChunkSize
)

// SnapshotStatus distinguishes chunk acceptance from completed installation.
type SnapshotStatus uint8

const (
	SnapshotRejected SnapshotStatus = iota
	SnapshotChunkAccepted
	SnapshotInstalled
	SnapshotAlreadyApplied
)

var snapshotChunkCRC = crc32.MakeTable(crc32.Castagnoli)

// InstallSnapshotRequestPayload borrows Data. Offsets address complete snapshot
// file bytes, including the existing 96-byte snapshot header.
type InstallSnapshotRequestPayload struct {
	Term              uint64
	TransferID        uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	TotalSize         uint64
	Offset            uint64
	Done              bool
	Data              []byte
}

// InstallSnapshotResponsePayload owns scalar response fields. Request term
// and boundary association remain with the driver, not on the wire.
type InstallSnapshotResponsePayload struct {
	Term       uint64
	TransferID uint64
	NextOffset uint64
	Status     SnapshotStatus
}

func validateSnapshotPrefix(v InstallSnapshotRequestPayload, length uint64) error {
	if v.Term == 0 || v.TransferID == 0 || v.LastIncludedIndex == 0 ||
		v.LastIncludedTerm == 0 || v.LastIncludedTerm > v.Term || v.TotalSize < 128 ||
		v.TotalSize > MaxInstallSnapshotFileSize || v.Offset > v.TotalSize ||
		length == 0 || length > MaxSnapshotChunkSize || length > v.TotalSize-v.Offset ||
		v.Done != (length == v.TotalSize-v.Offset) {
		return ErrInvalidEncoding
	}
	return nil
}

// InstallSnapshotRequestEncodedSize validates before any integer addition.
func InstallSnapshotRequestEncodedSize(v InstallSnapshotRequestPayload) (int, error) {
	if err := validateSnapshotPrefix(v, uint64(len(v.Data))); err != nil {
		return 0, err
	}
	return InstallSnapshotRequestPrefixSize + len(v.Data), nil
}

// EncodeInstallSnapshotRequestPayload uses caller-owned storage. Overlap of
// Data and dst is unsupported. Failure leaves the entire destination unchanged.
func EncodeInstallSnapshotRequestPayload(dst []byte, v InstallSnapshotRequestPayload) (int, error) {
	size, err := InstallSnapshotRequestEncodedSize(v)
	if err != nil {
		return 0, err
	}
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}
	clear(dst[:InstallSnapshotRequestPrefixSize])
	values := [6]uint64{v.Term, v.TransferID, v.LastIncludedIndex, v.LastIncludedTerm, v.TotalSize, v.Offset}
	for i, n := range values {
		binary.LittleEndian.PutUint64(dst[i*8:i*8+8], n)
	}
	binary.LittleEndian.PutUint32(dst[48:52], uint32(len(v.Data)))
	binary.LittleEndian.PutUint32(dst[52:56], crc32.Checksum(v.Data, snapshotChunkCRC))
	if v.Done {
		dst[56] = 1
	}
	copy(dst[64:size], v.Data)
	return size, nil
}

// DecodeInstallSnapshotRequestPayloadView validates metadata before trusting
// its data length. Returned Data aliases src with capacity equal to length.
func DecodeInstallSnapshotRequestPayloadView(src []byte) (InstallSnapshotRequestPayload, error) {
	if len(src) < InstallSnapshotRequestPrefixSize {
		return InstallSnapshotRequestPayload{}, io.ErrUnexpectedEOF
	}
	v := InstallSnapshotRequestPayload{
		Term: binary.LittleEndian.Uint64(src[:8]), TransferID: binary.LittleEndian.Uint64(src[8:16]),
		LastIncludedIndex: binary.LittleEndian.Uint64(src[16:24]), LastIncludedTerm: binary.LittleEndian.Uint64(src[24:32]),
		TotalSize: binary.LittleEndian.Uint64(src[32:40]), Offset: binary.LittleEndian.Uint64(src[40:48]), Done: src[56] == 1,
	}
	if src[56] > 1 {
		return InstallSnapshotRequestPayload{}, ErrInvalidEncoding
	}
	for _, b := range src[57:64] {
		if b != 0 {
			return InstallSnapshotRequestPayload{}, ErrInvalidEncoding
		}
	}
	length := uint64(binary.LittleEndian.Uint32(src[48:52]))
	if err := validateSnapshotPrefix(v, length); err != nil {
		return InstallSnapshotRequestPayload{}, err
	}
	size := InstallSnapshotRequestPrefixSize + int(length)
	if len(src) < size {
		return InstallSnapshotRequestPayload{}, io.ErrUnexpectedEOF
	}
	if len(src) != size {
		return InstallSnapshotRequestPayload{}, ErrInvalidEncoding
	}
	if crc32.Checksum(src[64:size], snapshotChunkCRC) != binary.LittleEndian.Uint32(src[52:56]) {
		return InstallSnapshotRequestPayload{}, ErrInvalidEncoding
	}
	v.Data = src[64:size:size]
	return v, nil
}

func validateSnapshotResponse(v InstallSnapshotResponsePayload) error {
	if v.Term == 0 || v.TransferID == 0 || v.Status > SnapshotAlreadyApplied || v.NextOffset > MaxInstallSnapshotFileSize {
		return ErrInvalidEncoding
	}
	if v.Status == SnapshotRejected {
		if v.NextOffset != 0 {
			return ErrInvalidEncoding
		}
	} else if v.NextOffset == 0 || ((v.Status == SnapshotInstalled || v.Status == SnapshotAlreadyApplied) && v.NextOffset < 128) {
		return ErrInvalidEncoding
	}
	return nil
}

// EncodeInstallSnapshotResponsePayload validates before changing dst.
func EncodeInstallSnapshotResponsePayload(dst []byte, v InstallSnapshotResponsePayload) (int, error) {
	if err := validateSnapshotResponse(v); err != nil {
		return 0, err
	}
	if len(dst) < InstallSnapshotResponsePayloadSize {
		return 0, io.ErrShortBuffer
	}
	clear(dst[:InstallSnapshotResponsePayloadSize])
	binary.LittleEndian.PutUint64(dst[:8], v.Term)
	binary.LittleEndian.PutUint64(dst[8:16], v.TransferID)
	binary.LittleEndian.PutUint64(dst[16:24], v.NextOffset)
	dst[24] = byte(v.Status)
	return InstallSnapshotResponsePayloadSize, nil
}

// DecodeInstallSnapshotResponsePayload returns independently owned fields.
func DecodeInstallSnapshotResponsePayload(src []byte) (InstallSnapshotResponsePayload, error) {
	if len(src) < InstallSnapshotResponsePayloadSize {
		return InstallSnapshotResponsePayload{}, io.ErrUnexpectedEOF
	}
	if len(src) != InstallSnapshotResponsePayloadSize {
		return InstallSnapshotResponsePayload{}, ErrInvalidEncoding
	}
	for _, b := range src[25:32] {
		if b != 0 {
			return InstallSnapshotResponsePayload{}, ErrInvalidEncoding
		}
	}
	v := InstallSnapshotResponsePayload{Term: binary.LittleEndian.Uint64(src[:8]), TransferID: binary.LittleEndian.Uint64(src[8:16]), NextOffset: binary.LittleEndian.Uint64(src[16:24]), Status: SnapshotStatus(src[24])}
	if err := validateSnapshotResponse(v); err != nil {
		return InstallSnapshotResponsePayload{}, err
	}
	return v, nil
}
