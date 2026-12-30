// Package protocol defines bounded client and peer wire encodings.
package protocol

import (
	"encoding/binary"
	"errors"
	"io"
)

const (
	// FrameHeaderSize is the exact V1 header length.
	FrameHeaderSize = 40

	// MaxFrameSize includes the header and payload.
	MaxFrameSize = 1 << 20

	// MaxPayloadSize is the largest permitted payload.
	MaxPayloadSize = MaxFrameSize - FrameHeaderSize

	frameMagic   = "GOKVDBTP"
	frameVersion = 1
)

var (
	// ErrInvalidEncoding identifies malformed fields or encoded lengths.
	ErrInvalidEncoding = errors.New("protocol: invalid encoding")

	// ErrUnsupportedVersion identifies an unsupported wire version.
	ErrUnsupportedVersion = errors.New("protocol: unsupported version")

	// ErrUnsupportedType identifies an unsupported message identifier.
	ErrUnsupportedType = errors.New("protocol: unsupported message type")

	// ErrFrameTooLarge identifies an oversized encoder payload.
	ErrFrameTooLarge = errors.New("protocol: frame too large")
)

// MessageType identifies a peer message.
// Identifiers must never be renumbered or reused.
type MessageType uint16

const (
	// MessageEchoRequest requests a byte-for-byte diagnostic response.
	MessageEchoRequest MessageType = 0x0001

	// MessageEchoResponse carries the original request payload.
	MessageEchoResponse MessageType = 0x0002

	// MessageRequestVote carries a fixed-size election request.
	MessageRequestVote MessageType = 0x0101

	// MessageRequestVoteResponse carries a fixed-size election response.
	MessageRequestVoteResponse MessageType = 0x0102

	// MessageHeartbeatRequest carries restricted empty AppendEntries.
	// It cannot carry log entries or a nonzero leader commit index.
	MessageHeartbeatRequest MessageType = 0x0103

	// MessageHeartbeatResponse carries the restricted heartbeat result.
	MessageHeartbeatResponse MessageType = 0x0104

	// MessageAppendEntriesRequest carries zero or one entry and a commit index.
	MessageAppendEntriesRequest MessageType = 0x0105

	// MessageAppendEntriesResponse carries the full AppendEntries result.
	MessageAppendEntriesResponse MessageType = 0x0106
	// MessageInstallSnapshotRequest carries one bounded snapshot chunk.
	MessageInstallSnapshotRequest MessageType = 0x0107
	// MessageInstallSnapshotResponse distinguishes acceptance and installation.
	MessageInstallSnapshotResponse MessageType = 0x0108
)

// Header contains decoded V1 header fields.
// TotalLength includes the fixed header.
type Header struct {
	TotalLength   uint32
	Type          MessageType
	CorrelationID uint64
	SenderID      uint64
	RecipientID   uint64
}

// Frame describes a complete peer message.
//
// Encoding borrows Payload for the duration of the call.
// DecodeFrameView returns a borrowed Payload whose source must remain
// unchanged while the view is consumed. No codec retains input buffers.
type Frame struct {
	Type          MessageType
	CorrelationID uint64
	SenderID      uint64
	RecipientID   uint64
	Payload       []byte
}

// EncodeHeader writes exactly FrameHeaderSize bytes.
//
// Field validation precedes destination-length checking.
// Failure returns zero and leaves dst unchanged.
// Success preserves the destination suffix.
func EncodeHeader(dst []byte, h Header) (int, error) {
	if err := validateHeader(h); err != nil {
		return 0, err
	}
	if len(dst) < FrameHeaderSize {
		return 0, io.ErrShortBuffer
	}
	writeHeader(dst, h)
	return FrameHeaderSize, nil
}

// DecodeHeader validates exactly FrameHeaderSize supplied bytes.
//
// Validation order is supplied length, magic, version, type, total length,
// correlation ID, sender ID, then recipient ID. Failure returns a zero Header.
func DecodeHeader(src []byte) (Header, error) {
	if len(src) < FrameHeaderSize {
		return Header{}, io.ErrUnexpectedEOF
	}
	if len(src) != FrameHeaderSize {
		return Header{}, ErrInvalidEncoding
	}
	if string(src[:8]) != frameMagic {
		return Header{}, ErrInvalidEncoding
	}
	if binary.LittleEndian.Uint16(src[8:10]) != frameVersion {
		return Header{}, ErrUnsupportedVersion
	}

	h := Header{
		TotalLength:   binary.LittleEndian.Uint32(src[12:16]),
		Type:          MessageType(binary.LittleEndian.Uint16(src[10:12])),
		CorrelationID: binary.LittleEndian.Uint64(src[16:24]),
		SenderID:      binary.LittleEndian.Uint64(src[24:32]),
		RecipientID:   binary.LittleEndian.Uint64(src[32:40]),
	}
	if err := validateHeader(h); err != nil {
		return Header{}, err
	}
	return h, nil
}

// FrameEncodedSize validates f and returns its complete encoded length.
//
// Payload size precedes type and identifier validation.
// Failure returns size zero.
func FrameEncodedSize(f Frame) (int, error) {
	if len(f.Payload) > MaxPayloadSize {
		return 0, ErrFrameTooLarge
	}

	// Payload length is bounded before addition or uint32 conversion.
	size := FrameHeaderSize + len(f.Payload)
	if err := validateHeader(headerForFrame(f, size)); err != nil {
		return 0, err
	}
	return size, nil
}

// EncodeFrame writes f into a caller-owned destination.
//
// Validation precedes destination-length checking. Failure returns zero
// and leaves dst unchanged. Success preserves the destination suffix.
// Payload and dst must not overlap.
func EncodeFrame(dst []byte, f Frame) (int, error) {
	size, err := FrameEncodedSize(f)
	if err != nil {
		return 0, err
	}
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}

	writeHeader(dst, headerForFrame(f, size))
	copy(dst[FrameHeaderSize:size], f.Payload)
	return size, nil
}

// DecodeFrameView validates one exact complete frame.
//
// Payload aliases src and has capacity equal to its length.
// Failure returns a zero Frame. Trailing bytes are invalid.
// A complete header is validated before its declared length is trusted.
func DecodeFrameView(src []byte) (Frame, error) {
	if len(src) < FrameHeaderSize {
		return Frame{}, io.ErrUnexpectedEOF
	}

	h, err := DecodeHeader(src[:FrameHeaderSize])
	if err != nil {
		return Frame{}, err
	}

	// DecodeHeader bounded TotalLength to at most 1 MiB, representable as int.
	total := int(h.TotalLength)
	if len(src) < total {
		return Frame{}, io.ErrUnexpectedEOF
	}
	if len(src) != total {
		return Frame{}, ErrInvalidEncoding
	}

	return Frame{
		Type:          h.Type,
		CorrelationID: h.CorrelationID,
		SenderID:      h.SenderID,
		RecipientID:   h.RecipientID,
		Payload:       src[FrameHeaderSize:total:total],
	}, nil
}

func validateHeader(h Header) error {
	if err := validateMessageLength(h.Type, h.TotalLength); err != nil {
		return err
	}
	if h.CorrelationID == 0 {
		return ErrInvalidEncoding
	}
	if h.SenderID == 0 {
		return ErrInvalidEncoding
	}
	if h.RecipientID == 0 {
		return ErrInvalidEncoding
	}
	return nil
}

// validateMessageLength checks type before length. Echo and full AppendEntries
// requests have bounded variable lengths; other Raft messages have exact sizes.
//
// It validates only the envelope, never payload contents.
func validateMessageLength(kind MessageType, total uint32) error {
	var exact uint32

	switch kind {
	case MessageEchoRequest, MessageEchoResponse:
		// Variable payload, bounded by the common frame limits.
	case MessageRequestVote:
		exact = FrameHeaderSize + RequestVotePayloadSize
	case MessageRequestVoteResponse:
		exact = FrameHeaderSize + RequestVoteResponsePayloadSize
	case MessageHeartbeatRequest:
		exact = FrameHeaderSize + HeartbeatRequestPayloadSize
	case MessageHeartbeatResponse:
		exact = FrameHeaderSize + HeartbeatResponsePayloadSize
	case MessageAppendEntriesRequest:
		// Check the message-specific range after the common frame limits.
	case MessageAppendEntriesResponse:
		exact = FrameHeaderSize + AppendEntriesResponsePayloadSize
	case MessageInstallSnapshotRequest:
	case MessageInstallSnapshotResponse:
		exact = FrameHeaderSize + InstallSnapshotResponsePayloadSize
	default:
		return ErrUnsupportedType
	}

	if total < FrameHeaderSize || total > MaxFrameSize {
		return ErrInvalidEncoding
	}
	if exact != 0 && total != exact {
		return ErrInvalidEncoding
	}
	if kind == MessageAppendEntriesRequest &&
		(total < FrameHeaderSize+AppendEntriesRequestPrefixSize ||
			total > FrameHeaderSize+MaxAppendEntriesRequestPayloadSize) {
		return ErrInvalidEncoding
	}
	if kind == MessageInstallSnapshotRequest &&
		(total < FrameHeaderSize+InstallSnapshotRequestPrefixSize+1 ||
			total > FrameHeaderSize+MaxInstallSnapshotPayloadSize) {
		return ErrInvalidEncoding
	}
	return nil
}

func headerForFrame(f Frame, size int) Header {
	return Header{
		TotalLength:   uint32(size),
		Type:          f.Type,
		CorrelationID: f.CorrelationID,
		SenderID:      f.SenderID,
		RecipientID:   f.RecipientID,
	}
}

// writeHeader requires validated fields and sufficient destination length.
func writeHeader(dst []byte, h Header) {
	copy(dst[:8], frameMagic)
	binary.LittleEndian.PutUint16(dst[8:10], frameVersion)
	binary.LittleEndian.PutUint16(dst[10:12], uint16(h.Type))
	binary.LittleEndian.PutUint32(dst[12:16], h.TotalLength)
	binary.LittleEndian.PutUint64(dst[16:24], h.CorrelationID)
	binary.LittleEndian.PutUint64(dst[24:32], h.SenderID)
	binary.LittleEndian.PutUint64(dst[32:40], h.RecipientID)
}
