package protocol

import (
	"encoding/binary"
	"io"
)

const (
	// ClientResponsePrefixSize is the status/reserved/result-length prefix.
	ClientResponsePrefixSize = 8
	// MinClientResultSize is the completed-result prefix length. This codec
	// validates byte counts only; canonical result fields belong to the caller.
	MinClientResultSize = 8
	// MaxClientResultSize bounds canonical completed-result bytes.
	MaxClientResultSize = 66560
)

// ClientStatus is an explicit permanent wire assignment. Unknown values fail
// decoding; statuses must never be renumbered or reused. Operational statuses
// describe this attempt and cannot resolve an earlier uncertain attempt.
type ClientStatus uint16

const (
	// ClientStatusCompleted carries the original completed operation result.
	ClientStatusCompleted ClientStatus = 0x0000
	// ClientStatusInvalidArgument identifies an invalid canonical command.
	ClientStatusInvalidArgument ClientStatus = 0x0001
	// ClientStatusCommandTooLarge identifies an oversized canonical command.
	ClientStatusCommandTooLarge ClientStatus = 0x0002
	// ClientStatusRequestIDConflict identifies reuse with different bytes.
	ClientStatusRequestIDConflict ClientStatus = 0x0003
	// ClientStatusStaleRequest identifies an older, no longer retained request.
	ClientStatusStaleRequest ClientStatus = 0x0004
	// ClientStatusOutOfSequence identifies a skipped session request number.
	ClientStatusOutOfSequence ClientStatus = 0x0005
	// ClientStatusSessionCapacityExceeded identifies a full session table.
	ClientStatusSessionCapacityExceeded ClientStatus = 0x0006
	// ClientStatusResourceLimitExceeded identifies a deterministic KV limit.
	ClientStatusResourceLimitExceeded ClientStatus = 0x0007
	// ClientStatusNotLeader identifies a known nonleader rejection.
	ClientStatusNotLeader ClientStatus = 0x0101
	// ClientStatusOverloaded identifies known admission exhaustion.
	ClientStatusOverloaded ClientStatus = 0x0102
	// ClientStatusUnavailable identifies a known inability to submit this attempt.
	ClientStatusUnavailable ClientStatus = 0x0103
	// ClientStatusOutcomeUnknown means execution cannot be ruled out.
	ClientStatusOutcomeUnknown ClientStatus = 0x0104
)

// ClientResponsePayload carries either opaque completed-result bytes or a
// noncompletion status with no result. Encoding borrows Result; decoding
// returns a capacity-restricted borrowed view. No input is retained.
type ClientResponsePayload struct {
	Status ClientStatus
	Result []byte
}

// ClientResponseEncodedSize validates fields before calculating encoded size.
// Failure returns zero and ErrInvalidEncoding.
func ClientResponseEncodedSize(v ClientResponsePayload) (int, error) {
	if err := validateClientResponse(v.Status, uint64(len(v.Result))); err != nil {
		return 0, err
	}
	return ClientResponsePrefixSize + len(v.Result), nil
}

// EncodeClientResponsePrefix writes exactly eight status/reserved/length bytes.
// It never reads or writes result bytes, so a caller can fill a result region
// first and then encode the prefix without overlapping source/destination data.
// resultLength is validated but need not fit in dst after the prefix.
// Validation precedes destination-length checking. Failure preserves dst;
// success clears reserved bytes and preserves everything after the prefix.
func EncodeClientResponsePrefix(dst []byte, status ClientStatus, resultLength uint32) (int, error) {
	if err := validateClientResponse(status, uint64(resultLength)); err != nil {
		return 0, err
	}
	if len(dst) < ClientResponsePrefixSize {
		return 0, io.ErrShortBuffer
	}
	writeClientResponsePrefix(dst, status, resultLength)
	return ClientResponsePrefixSize, nil
}

// EncodeClientResponsePayload writes into caller-owned storage. Validation
// precedes length checking. Failure leaves dst unchanged. Success explicitly
// clears reserved bytes and preserves the unused suffix. Overlap is unsupported.
func EncodeClientResponsePayload(dst []byte, v ClientResponsePayload) (int, error) {
	size, err := ClientResponseEncodedSize(v)
	if err != nil {
		return 0, err
	}
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}
	writeClientResponsePrefix(dst, v.Status, uint32(len(v.Result)))
	copy(dst[ClientResponsePrefixSize:size], v.Result)
	return size, nil
}

func writeClientResponsePrefix(dst []byte, status ClientStatus, resultLength uint32) {
	binary.LittleEndian.PutUint16(dst[:2], uint16(status))
	clear(dst[2:4])
	binary.LittleEndian.PutUint32(dst[4:8], resultLength)
}

// DecodeClientResponsePayloadView validates the prefix, status and declared
// result length before classifying missing bytes. Valid truncation returns
// io.ErrUnexpectedEOF; invalid fields or trailing bytes return ErrInvalidEncoding.
// Failure returns a zero payload. Success borrows Result with cap equal to len.
func DecodeClientResponsePayloadView(src []byte) (ClientResponsePayload, error) {
	if len(src) < ClientResponsePrefixSize {
		return ClientResponsePayload{}, io.ErrUnexpectedEOF
	}
	status := ClientStatus(binary.LittleEndian.Uint16(src[:2]))
	if binary.LittleEndian.Uint16(src[2:4]) != 0 {
		return ClientResponsePayload{}, ErrInvalidEncoding
	}
	length := uint64(binary.LittleEndian.Uint32(src[4:8]))
	if err := validateClientResponse(status, length); err != nil {
		return ClientResponsePayload{}, err
	}
	total := ClientResponsePrefixSize + int(length)
	if len(src) < total {
		return ClientResponsePayload{}, io.ErrUnexpectedEOF
	}
	if len(src) != total {
		return ClientResponsePayload{}, ErrInvalidEncoding
	}
	return ClientResponsePayload{Status: status, Result: src[ClientResponsePrefixSize:total:total]}, nil
}

func validateClientResponse(status ClientStatus, length uint64) error {
	switch status {
	case ClientStatusCompleted:
		if length < MinClientResultSize || length > MaxClientResultSize {
			return ErrInvalidEncoding
		}
	case ClientStatusInvalidArgument, ClientStatusCommandTooLarge,
		ClientStatusRequestIDConflict, ClientStatusStaleRequest,
		ClientStatusOutOfSequence, ClientStatusSessionCapacityExceeded,
		ClientStatusResourceLimitExceeded, ClientStatusNotLeader,
		ClientStatusOverloaded, ClientStatusUnavailable, ClientStatusOutcomeUnknown:
		if length != 0 {
			return ErrInvalidEncoding
		}
	default:
		return ErrInvalidEncoding
	}
	return nil
}
