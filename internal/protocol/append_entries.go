package protocol

import (
	"encoding/binary"
	"io"
)

// AppendEntriesEntryKind identifies absence or the single entry in a request.
// These are explicit wire values, independent of Raft and storage Go types.
type AppendEntriesEntryKind uint8

const (
	// AppendEntriesNoEntry checks a prefix without adding an entry.
	AppendEntriesNoEntry AppendEntriesEntryKind = 0
	// AppendEntriesCommandEntry carries a nonempty opaque command.
	AppendEntriesCommandEntry AppendEntriesEntryKind = 1
	// AppendEntriesNoopEntry carries a real entry without command bytes.
	AppendEntriesNoopEntry AppendEntriesEntryKind = 2
)

const (
	// AppendEntriesRequestPrefixSize is the fixed request prefix length.
	AppendEntriesRequestPrefixSize = 64
	// MaxAppendEntriesCommandSize bounds one command's encoded bytes.
	MaxAppendEntriesCommandSize = 135168
	// MaxAppendEntriesRequestPayloadSize includes prefix and command bytes.
	MaxAppendEntriesRequestPayloadSize = AppendEntriesRequestPrefixSize + MaxAppendEntriesCommandSize
	// AppendEntriesResponsePayloadSize is the exact response payload length.
	AppendEntriesResponsePayloadSize = 16
)

// AppendEntriesRequestPayload describes zero or one entry. Command length is
// derived from Command during encoding, rather than supplied separately.
//
// Decoding owns scalar fields and borrows Command from the source. The caller
// must keep that source unchanged and live while consuming the view.
type AppendEntriesRequestPayload struct {
	Term         uint64
	PrevLogIndex uint64
	PrevLogTerm  uint64
	LeaderCommit uint64

	EntryIndex uint64
	EntryTerm  uint64
	EntryKind  AppendEntriesEntryKind
	Command    []byte
}

// AppendEntriesResponsePayload owns responder fields. Original-request
// association and routing remain outside this payload.
type AppendEntriesResponsePayload struct {
	Term    uint64
	Success bool
}

// AppendEntriesRequestEncodedSize validates the request before calculating its
// encoded size. Message-specific size errors are ErrInvalidEncoding.
func AppendEntriesRequestEncodedSize(v AppendEntriesRequestPayload) (int, error) {
	if err := validateAppendEntriesPosition(v); err != nil {
		return 0, err
	}
	if err := validateAppendEntriesEntry(v, uint64(len(v.Command))); err != nil {
		return 0, err
	}
	// Command length is bounded before addition or conversion to uint32.
	return AppendEntriesRequestPrefixSize + len(v.Command), nil
}

// EncodeAppendEntriesRequestPayload writes one canonical request. All field
// validation precedes destination-length checking. Failure writes nothing;
// success preserves the unused suffix and explicitly clears reserved bytes.
// Source/destination overlap is unsupported. No source buffer is retained.
func EncodeAppendEntriesRequestPayload(dst []byte, v AppendEntriesRequestPayload) (int, error) {
	size, err := AppendEntriesRequestEncodedSize(v)
	if err != nil {
		return 0, err
	}
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}
	out := dst[:size]
	clear(out[:AppendEntriesRequestPrefixSize])
	binary.LittleEndian.PutUint64(out[0:8], v.Term)
	binary.LittleEndian.PutUint64(out[8:16], v.PrevLogIndex)
	binary.LittleEndian.PutUint64(out[16:24], v.PrevLogTerm)
	binary.LittleEndian.PutUint64(out[24:32], v.LeaderCommit)
	binary.LittleEndian.PutUint64(out[32:40], v.EntryIndex)
	binary.LittleEndian.PutUint64(out[40:48], v.EntryTerm)
	out[48] = byte(v.EntryKind)
	binary.LittleEndian.PutUint32(out[56:60], uint32(len(v.Command)))
	copy(out[AppendEntriesRequestPrefixSize:], v.Command)
	return size, nil
}

// DecodeAppendEntriesRequestPayloadView validates a prefix before trusting its
// command length. Valid but incomplete input returns io.ErrUnexpectedEOF;
// invalid fields or trailing bytes return ErrInvalidEncoding.
//
// Every failure returns a zero value. The successful command is a read-only
// borrowed view whose capacity equals its length. No input is retained.
func DecodeAppendEntriesRequestPayloadView(src []byte) (AppendEntriesRequestPayload, error) {
	if len(src) < AppendEntriesRequestPrefixSize {
		return AppendEntriesRequestPayload{}, io.ErrUnexpectedEOF
	}
	v := AppendEntriesRequestPayload{
		Term:         binary.LittleEndian.Uint64(src[0:8]),
		PrevLogIndex: binary.LittleEndian.Uint64(src[8:16]),
		PrevLogTerm:  binary.LittleEndian.Uint64(src[16:24]),
		LeaderCommit: binary.LittleEndian.Uint64(src[24:32]),
		EntryIndex:   binary.LittleEndian.Uint64(src[32:40]),
		EntryTerm:    binary.LittleEndian.Uint64(src[40:48]),
		EntryKind:    AppendEntriesEntryKind(src[48]),
	}
	if err := validateAppendEntriesPosition(v); err != nil {
		return AppendEntriesRequestPayload{}, err
	}
	for _, b := range src[49:56] {
		if b != 0 {
			return AppendEntriesRequestPayload{}, ErrInvalidEncoding
		}
	}
	for _, b := range src[60:64] {
		if b != 0 {
			return AppendEntriesRequestPayload{}, ErrInvalidEncoding
		}
	}
	commandLength := binary.LittleEndian.Uint32(src[56:60])
	if err := validateAppendEntriesEntry(v, uint64(commandLength)); err != nil {
		return AppendEntriesRequestPayload{}, err
	}
	end := AppendEntriesRequestPrefixSize + int(commandLength)
	if len(src) < end {
		return AppendEntriesRequestPayload{}, io.ErrUnexpectedEOF
	}
	if len(src) != end {
		return AppendEntriesRequestPayload{}, ErrInvalidEncoding
	}
	v.Command = src[AppendEntriesRequestPrefixSize:end:end]
	return v, nil
}

// EncodeAppendEntriesResponsePayload writes a positive term, canonical
// boolean and zero reserved bytes. Failure preserves the destination.
func EncodeAppendEntriesResponsePayload(dst []byte, v AppendEntriesResponsePayload) (int, error) {
	return encodeRaftResponse(dst, v.Term, v.Success)
}

// DecodeAppendEntriesResponsePayload validates an exact response. Both higher
// and lower positive responder terms are structurally valid. Failure returns
// a zero value; successful scalar fields are independently owned.
func DecodeAppendEntriesResponsePayload(src []byte) (AppendEntriesResponsePayload, error) {
	term, success, err := decodeRaftResponse(src)
	if err != nil {
		return AppendEntriesResponsePayload{}, err
	}
	return AppendEntriesResponsePayload{Term: term, Success: success}, nil
}

// Position and kind checks precede reserved-byte checks in the decoder.
func validateAppendEntriesPosition(v AppendEntriesRequestPayload) error {
	if err := validateRaftPosition(v.Term, v.PrevLogIndex, v.PrevLogTerm); err != nil {
		return err
	}
	switch v.EntryKind {
	case AppendEntriesNoEntry, AppendEntriesCommandEntry, AppendEntriesNoopEntry:
		return nil
	default:
		return ErrInvalidEncoding
	}
}

// Index, term and command-length checks run in that order. LeaderCommit is
// intentionally unrestricted: safe advancement is a core responsibility.
func validateAppendEntriesEntry(v AppendEntriesRequestPayload, commandLength uint64) error {
	if v.EntryKind == AppendEntriesNoEntry {
		if v.EntryIndex != 0 || v.EntryTerm != 0 || commandLength != 0 {
			return ErrInvalidEncoding
		}
		return nil
	}
	if v.PrevLogIndex == ^uint64(0) || v.EntryIndex != v.PrevLogIndex+1 {
		return ErrInvalidEncoding
	}
	if v.EntryTerm == 0 || v.EntryTerm < v.PrevLogTerm || v.EntryTerm > v.Term {
		return ErrInvalidEncoding
	}
	if commandLength > MaxAppendEntriesCommandSize ||
		(v.EntryKind == AppendEntriesCommandEntry && commandLength == 0) ||
		(v.EntryKind == AppendEntriesNoopEntry && commandLength != 0) {
		return ErrInvalidEncoding
	}
	return nil
}
