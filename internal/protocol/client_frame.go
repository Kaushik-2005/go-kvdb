package protocol

import (
	"encoding/binary"
	"io"
)

const (
	// ClientFrameHeaderSize is the exact V1 client envelope length.
	ClientFrameHeaderSize = 32
	// MaxClientCommandSize bounds opaque canonical request bytes.
	MaxClientCommandSize = 135168
	// MaxClientRequestFrameSize includes the envelope and command.
	MaxClientRequestFrameSize = ClientFrameHeaderSize + MaxClientCommandSize
	// MaxClientResponseFrameSize includes the envelope and response payload.
	MaxClientResponseFrameSize = ClientFrameHeaderSize + ClientResponsePrefixSize + MaxClientResultSize
	// MaxClientFrameSize is the largest supported complete client frame.
	MaxClientFrameSize = MaxClientRequestFrameSize
	// MaxClientPayloadSize bounds payload length before encoder arithmetic.
	MaxClientPayloadSize = MaxClientFrameSize - ClientFrameHeaderSize

	clientFrameMagic   = "GOKVDBCP"
	clientFrameVersion = 1
)

// ClientMessageType identifies a client message, separately from peer IDs.
// Assigned identifiers must never be renumbered or reused.
type ClientMessageType uint16

const (
	// ClientMessageExecuteRequest carries opaque canonical command bytes.
	ClientMessageExecuteRequest ClientMessageType = 0x0001
	// ClientMessageExecuteResponse carries a status and optional result.
	ClientMessageExecuteResponse ClientMessageType = 0x0002
)

// ClientHeader owns decoded envelope fields. TotalLength includes the header.
// CorrelationID matches one exchange, not a durable client request identity.
type ClientHeader struct {
	Type          ClientMessageType
	TotalLength   uint32
	CorrelationID uint64
}

// ClientFrame describes one client envelope. Encoding borrows Payload.
// DecodeClientFrameView returns a capacity-restricted borrowed payload; keep
// its source unchanged and live until the view's final consumer finishes.
type ClientFrame struct {
	Type          ClientMessageType
	CorrelationID uint64
	Payload       []byte
}

// EncodeClientHeader writes exactly ClientFrameHeaderSize bytes.
// Validation precedes destination-length checking. Failure writes nothing;
// success clears reserved bytes and preserves the unused suffix.
func EncodeClientHeader(dst []byte, h ClientHeader) (int, error) {
	if err := validateClientHeader(h); err != nil {
		return 0, err
	}
	if len(dst) < ClientFrameHeaderSize {
		return 0, io.ErrShortBuffer
	}
	writeClientHeader(dst, h)
	return ClientFrameHeaderSize, nil
}

// DecodeClientHeader requires exactly 32 bytes. Validation order is supplied
// length, magic, version, type, type-specific length, correlation and reserved
// bytes. Failure returns a zero ClientHeader. No input references are retained.
func DecodeClientHeader(src []byte) (ClientHeader, error) {
	if len(src) < ClientFrameHeaderSize {
		return ClientHeader{}, io.ErrUnexpectedEOF
	}
	if len(src) != ClientFrameHeaderSize {
		return ClientHeader{}, ErrInvalidEncoding
	}
	if string(src[:8]) != clientFrameMagic {
		return ClientHeader{}, ErrInvalidEncoding
	}
	if binary.LittleEndian.Uint16(src[8:10]) != clientFrameVersion {
		return ClientHeader{}, ErrUnsupportedVersion
	}
	h := ClientHeader{
		Type:          ClientMessageType(binary.LittleEndian.Uint16(src[10:12])),
		TotalLength:   binary.LittleEndian.Uint32(src[12:16]),
		CorrelationID: binary.LittleEndian.Uint64(src[16:24]),
	}
	if err := validateClientHeader(h); err != nil {
		return ClientHeader{}, err
	}
	if binary.LittleEndian.Uint64(src[24:32]) != 0 {
		return ClientHeader{}, ErrInvalidEncoding
	}
	return h, nil
}

// ClientFrameEncodedSize validates the envelope without decoding its payload.
// Global payload overflow returns ErrFrameTooLarge before other validation.
// Type-specific length violations return ErrInvalidEncoding.
func ClientFrameEncodedSize(f ClientFrame) (int, error) {
	if len(f.Payload) > MaxClientPayloadSize {
		return 0, ErrFrameTooLarge
	}
	size := ClientFrameHeaderSize + len(f.Payload)
	if err := validateClientHeader(clientHeaderForFrame(f, size)); err != nil {
		return 0, err
	}
	return size, nil
}

// EncodeClientFrame writes an envelope and opaque payload to caller storage.
// Validation precedes destination-length checking. Failure preserves dst;
// success preserves its unused suffix. dst and Payload must not overlap.
// No replacement buffer is allocated and no source is retained.
func EncodeClientFrame(dst []byte, f ClientFrame) (int, error) {
	size, err := ClientFrameEncodedSize(f)
	if err != nil {
		return 0, err
	}
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}
	writeClientHeader(dst, clientHeaderForFrame(f, size))
	copy(dst[ClientFrameHeaderSize:size], f.Payload)
	return size, nil
}

// DecodeClientFrameView validates the complete header before trusting length.
// Incomplete valid input returns io.ErrUnexpectedEOF; trailing bytes return
// ErrInvalidEncoding. Failure returns a zero frame. Success borrows Payload
// with capacity equal to length. Canonical KV decoding belongs to the caller.
func DecodeClientFrameView(src []byte) (ClientFrame, error) {
	if len(src) < ClientFrameHeaderSize {
		return ClientFrame{}, io.ErrUnexpectedEOF
	}
	h, err := DecodeClientHeader(src[:ClientFrameHeaderSize])
	if err != nil {
		return ClientFrame{}, err
	}
	total := int(h.TotalLength)
	if len(src) < total {
		return ClientFrame{}, io.ErrUnexpectedEOF
	}
	if len(src) != total {
		return ClientFrame{}, ErrInvalidEncoding
	}
	return ClientFrame{
		Type: h.Type, CorrelationID: h.CorrelationID,
		Payload: src[ClientFrameHeaderSize:total:total],
	}, nil
}

func validateClientHeader(h ClientHeader) error {
	var minimum, maximum uint32
	switch h.Type {
	case ClientMessageExecuteRequest:
		// Empty commands are framed successfully and rejected by KV validation.
		minimum, maximum = ClientFrameHeaderSize, MaxClientRequestFrameSize
	case ClientMessageExecuteResponse:
		minimum = ClientFrameHeaderSize + ClientResponsePrefixSize
		maximum = MaxClientResponseFrameSize
	default:
		return ErrUnsupportedType
	}
	if h.TotalLength < minimum || h.TotalLength > maximum || h.CorrelationID == 0 {
		return ErrInvalidEncoding
	}
	return nil
}

func clientHeaderForFrame(f ClientFrame, size int) ClientHeader {
	return ClientHeader{Type: f.Type, TotalLength: uint32(size), CorrelationID: f.CorrelationID}
}

func writeClientHeader(dst []byte, h ClientHeader) {
	copy(dst[:8], clientFrameMagic)
	binary.LittleEndian.PutUint16(dst[8:10], clientFrameVersion)
	binary.LittleEndian.PutUint16(dst[10:12], uint16(h.Type))
	binary.LittleEndian.PutUint32(dst[12:16], h.TotalLength)
	binary.LittleEndian.PutUint64(dst[16:24], h.CorrelationID)
	clear(dst[24:32])
}
