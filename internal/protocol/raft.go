package protocol

import (
	"encoding/binary"
	"io"
)

const (
	// RequestVotePayloadSize is the exact election-request payload length.
	RequestVotePayloadSize = 24

	// RequestVoteResponsePayloadSize is the exact vote-response payload length.
	RequestVoteResponsePayloadSize = 16

	// HeartbeatRequestPayloadSize is the exact restricted heartbeat length.
	HeartbeatRequestPayloadSize = 32

	// HeartbeatResponsePayloadSize is the exact heartbeat-response length.
	HeartbeatResponsePayloadSize = 16
)

// RequestVotePayload contains independently owned election-request fields.
// Candidate identity comes from the enclosing frame's sender.
type RequestVotePayload struct {
	Term         uint64
	LastLogIndex uint64
	LastLogTerm  uint64
}

// RequestVoteResponsePayload contains independently owned response fields.
// Original-request association remains outside the wire payload.
type RequestVoteResponsePayload struct {
	Term        uint64
	VoteGranted bool
}

// HeartbeatRequestPayload represents empty AppendEntries for elections only.
//
// LeaderCommit must be zero. This format cannot carry log entries or commit
// advancement. Future replication uses a separately assigned message format.
type HeartbeatRequestPayload struct {
	Term         uint64
	PrevLogIndex uint64
	PrevLogTerm  uint64
	LeaderCommit uint64
}

// HeartbeatResponsePayload contains independently owned response fields.
// Success confirms a previous-log match, not commitment or read authority
type HeartbeatResponsePayload struct {
	Term    uint64
	Success bool
}

// EncodeRequestVotePayload writers one canonical payload.
// Invalid fields precede destination-length checking. Failure writes nothing.
// Success preserves the destination suffix and retains no input.
func EncodeRequestVotePayload(
	dst []byte,
	v RequestVotePayload,
) (int, error) {
	if err := validateRaftPosition(
		v.Term, v.LastLogIndex, v.LastLogTerm,
	); err != nil {
		return 0, err
	}
	if len(dst) < RequestVotePayloadSize {
		return 0, io.ErrShortBuffer
	}

	binary.LittleEndian.PutUint64(dst[0:8], v.Term)
	binary.LittleEndian.PutUint64(dst[8:16], v.LastLogIndex)
	binary.LittleEndian.PutUint64(dst[16:24], v.LastLogTerm)
	return RequestVotePayloadSize, nil
}

// DecodeRequestVotePayload validates one exact payload and returns owned
// scalar fields. Failure returns a zero value.
func DecodeRequestVotePayload(
	src []byte,
) (RequestVotePayload, error) {
	if err := validateRaftPayloadLength(
		src, RequestVotePayloadSize,
	); err != nil {
		return RequestVotePayload{}, err
	}

	v := RequestVotePayload{
		Term:         binary.LittleEndian.Uint64(src[0:8]),
		LastLogIndex: binary.LittleEndian.Uint64(src[8:16]),
		LastLogTerm:  binary.LittleEndian.Uint64(src[16:24]),
	}
	if err := validateRaftPosition(
		v.Term, v.LastLogIndex, v.LastLogTerm,
	); err != nil {
		return RequestVotePayload{}, err
	}
	return v, nil
}

// EncodeRequestVoteResponsePayload writes one canonical response.
// Failure writes nothing. Success explicitly zeroes reserved bytes and
// preserves the destination suffix.
func EncodeRequestVoteResponsePayload(
	dst []byte,
	v RequestVoteResponsePayload,
) (int, error) {
	return encodeRaftResponse(dst, v.Term, v.VoteGranted)
}

// DecodeRequestVoteResponsePayload validates one exact response.
// Validation order is supplied length, positive term, boolean, reserved bytes.
// Failure returns a zero value.
func DecodeRequestVoteResponsePayload(
	src []byte,
) (RequestVoteResponsePayload, error) {
	term, granted, err := decodeRaftResponse(src)
	if err != nil {
		return RequestVoteResponsePayload{}, err
	}
	return RequestVoteResponsePayload{
		Term:        term,
		VoteGranted: granted,
	}, nil
}

// EncodeHeartbeatRequestPayload writes one restricted heartbeat payload.
// Invalid fields precede destination-length checking. Failure writes nothing.
// Success preserves the destination suffix.
func EncodeHeartbeatRequestPayload(
	dst []byte,
	v HeartbeatRequestPayload,
) (int, error) {
	if err := validateRaftPosition(
		v.Term, v.PrevLogIndex, v.PrevLogTerm,
	); err != nil {
		return 0, err
	}
	if v.LeaderCommit != 0 {
		return 0, ErrInvalidEncoding
	}
	if len(dst) < HeartbeatRequestPayloadSize {
		return 0, io.ErrShortBuffer
	}

	binary.LittleEndian.PutUint64(dst[0:8], v.Term)
	binary.LittleEndian.PutUint64(dst[8:16], v.PrevLogIndex)
	binary.LittleEndian.PutUint64(dst[16:24], v.PrevLogTerm)
	binary.LittleEndian.PutUint64(dst[24:32], v.LeaderCommit)
	return HeartbeatRequestPayloadSize, nil
}

// DecodeHeartbeatRequestPayload validates one exact restricted heartbeat.
// Validation order is supplied length, positive term, log pairing, log term
// bound, then zero LeaderCommit. Failure returns a zero value.
func DecodeHeartbeatRequestPayload(
	src []byte,
) (HeartbeatRequestPayload, error) {
	if err := validateRaftPayloadLength(
		src, HeartbeatRequestPayloadSize,
	); err != nil {
		return HeartbeatRequestPayload{}, err
	}

	v := HeartbeatRequestPayload{
		Term:         binary.LittleEndian.Uint64(src[0:8]),
		PrevLogIndex: binary.LittleEndian.Uint64(src[8:16]),
		PrevLogTerm:  binary.LittleEndian.Uint64(src[16:24]),
		LeaderCommit: binary.LittleEndian.Uint64(src[24:32]),
	}
	if err := validateRaftPosition(
		v.Term, v.PrevLogIndex, v.PrevLogTerm,
	); err != nil {
		return HeartbeatRequestPayload{}, err
	}
	if v.LeaderCommit != 0 {
		return HeartbeatRequestPayload{}, ErrInvalidEncoding
	}
	return v, nil
}

// EncodeHeartbeatResponsePayload writes one canonical response.
// Failure writes nothing. Success explicitly zeroes reserved bytes and
// preserves the destination suffix.
func EncodeHeartbeatResponsePayload(
	dst []byte,
	v HeartbeatResponsePayload,
) (int, error) {
	return encodeRaftResponse(dst, v.Term, v.Success)
}

// DecodeHeartbeatResponsePayload validates one exact response.
// Validation order is supplied length, positive term, boolean, reserved bytes.
// Failure returns a zero value.
func DecodeHeartbeatResponsePayload(
	src []byte,
) (HeartbeatResponsePayload, error) {
	term, success, err := decodeRaftResponse(src)
	if err != nil {
		return HeartbeatResponsePayload{}, err
	}
	return HeartbeatResponsePayload{
		Term:    term,
		Success: success,
	}, nil
}

func validateRaftPosition(term, index, logTerm uint64) error {
	if term == 0 {
		return ErrInvalidEncoding
	}
	if (index == 0) != (logTerm == 0) {
		return ErrInvalidEncoding
	}
	if logTerm > term {
		return ErrInvalidEncoding
	}
	return nil
}

func validateRaftPayloadLength(src []byte, size int) error {
	if len(src) < size {
		return io.ErrUnexpectedEOF
	}
	if len(src) != size {
		return ErrInvalidEncoding
	}
	return nil
}

// Both response payloads deliberately share this exact representation.
// Their enclosing message identifiers establish their different meanings.
func encodeRaftResponse(
	dst []byte,
	term uint64,
	flag bool,
) (int, error) {
	if term == 0 {
		return 0, ErrInvalidEncoding
	}
	if len(dst) < RequestVoteResponsePayloadSize {
		return 0, io.ErrShortBuffer
	}

	out := dst[:RequestVoteResponsePayloadSize]
	clear(out)
	binary.LittleEndian.PutUint64(out[0:8], term)
	if flag {
		out[8] = 1
	}
	return RequestVoteResponsePayloadSize, nil
}

func decodeRaftResponse(src []byte) (uint64, bool, error) {
	if err := validateRaftPayloadLength(
		src, RequestVoteResponsePayloadSize,
	); err != nil {
		return 0, false, err
	}

	term := binary.LittleEndian.Uint64(src[0:8])
	if term == 0 {
		return 0, false, ErrInvalidEncoding
	}
	if src[8] > 1 {
		return 0, false, ErrInvalidEncoding
	}
	for _, b := range src[9:16] {
		if b != 0 {
			return 0, false, ErrInvalidEncoding
		}
	}
	return term, src[8] == 1, nil
}
