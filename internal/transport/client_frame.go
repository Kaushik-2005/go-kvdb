package transport

import (
	"io"

	"go-kvdb/internal/protocol"
	"go-kvdb/internal/resource"
)

// ReceivedClientFrame owns a client payload and its reservation. It must not
// be copied. View and Close require externally serialized access; sharing a
// concurrency-safe budget does not synchronize access to borrowed payloads.
type ReceivedClientFrame struct {
	noCopy frameNoCopy

	frame protocol.ClientFrame
	lease *resource.Reservation
	live  bool
}

// ReadClientFrame consumes exactly one client envelope and opaque payload.
// expected must be Execute request or Execute response; other values are
// rejected before reservation or I/O. A direction mismatch is rejected after
// validated header consumption and before payload reservation or reading.
//
// The caller owns r and serializes complete reads. This function does not
// close r or consume bytes beyond the current frame through that reader.
// Buffered readers may independently read ahead from their underlying stream.
// Nil arguments are invalid; typed-nil readers are unsupported.
//
// Header and payload capacities are reserved before allocation. Failure
// releases all acquired ownership. Success transfers only payload ownership.
func ReadClientFrame(
	r io.Reader,
	budget *resource.Budget,
	expected protocol.ClientMessageType,
) (*ReceivedClientFrame, error) {
	return readClientFrame(r, budget, expected, nil)
}

// readClientFrame supports a connection-layer header boundary, such as setting
// a payload deadline. onHeader receives validated scalar fields after checking
// direction and before payload reservation. It must not consume stream bytes
// or reenter reading on this stream. No accounting lock covers the callback.
func readClientFrame(
	r io.Reader,
	budget *resource.Budget,
	expected protocol.ClientMessageType,
	onHeader func(protocol.ClientHeader) error,
) (*ReceivedClientFrame, error) {
	if r == nil || budget == nil ||
		(expected != protocol.ClientMessageExecuteRequest && expected != protocol.ClientMessageExecuteResponse) {
		return nil, ErrInvalidArgument
	}
	headerLease, err := budget.Acquire(protocol.ClientFrameHeaderSize)
	if err != nil {
		return nil, err
	}
	defer headerLease.Release()
	headerBytes := make([]byte, protocol.ClientFrameHeaderSize)
	if _, err := io.ReadFull(r, headerBytes); err != nil {
		return nil, err
	}
	header, err := protocol.DecodeClientHeader(headerBytes)
	if err != nil {
		return nil, err
	}
	if header.Type != expected {
		return nil, ErrUnexpectedMessage
	}
	if onHeader != nil {
		if err := onHeader(header); err != nil {
			return nil, err
		}
	}

	// The decoder bounded TotalLength before conversion and subtraction.
	payloadSize := int(header.TotalLength) - protocol.ClientFrameHeaderSize
	var payload []byte
	var payloadLease *resource.Reservation
	if payloadSize != 0 {
		payloadLease, err = budget.Acquire(uint64(payloadSize))
		if err != nil {
			return nil, err
		}
		payload = make([]byte, payloadSize)
		if _, err := io.ReadFull(r, payload); err != nil {
			payloadLease.Release()
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
	}
	return &ReceivedClientFrame{
		frame: protocol.ClientFrame{
			Type: header.Type, CorrelationID: header.CorrelationID,
			Payload: payload[:len(payload):len(payload)],
		},
		lease: payloadLease,
		live:  true,
	}, nil
}

// WriteClientFrame validates the complete envelope before reservation or I/O.
// It owns only a 32-byte temporary header and borrows frame.Payload until return.
// The caller owns w, preserves the payload and serializes complete writes.
// Nil arguments are invalid; typed-nil writers are unsupported.
//
// Positive short writes continue. Zero progress returns io.ErrShortWrite.
// Invalid byte counts are excluded from progress and return ErrInvalidWriteCount.
// Counts describe writer-reported progress, not remote receipt or execution.
// The stream is never closed and no payload encoding/decoding is performed.
func WriteClientFrame(
	w io.Writer,
	budget *resource.Budget,
	frame protocol.ClientFrame,
) (int64, error) {
	if w == nil || budget == nil {
		return 0, ErrInvalidArgument
	}
	size, err := protocol.ClientFrameEncodedSize(frame)
	if err != nil {
		return 0, err
	}
	lease, err := budget.Acquire(protocol.ClientFrameHeaderSize)
	if err != nil {
		return 0, err
	}
	defer lease.Release()
	header := make([]byte, protocol.ClientFrameHeaderSize)
	if _, err := protocol.EncodeClientHeader(header, protocol.ClientHeader{
		Type: frame.Type, TotalLength: uint32(size), CorrelationID: frame.CorrelationID,
	}); err != nil {
		return 0, err
	}
	written, err := writeFramePart(w, header)
	if err != nil {
		return written, err
	}
	payloadWritten, err := writeFramePart(w, frame.Payload)
	return written + payloadWritten, err
}

// View returns scalar metadata and a borrowed payload. The view is valid only
// until Close; Go cannot revoke slices already returned to the caller.
func (f *ReceivedClientFrame) View() (protocol.ClientFrame, error) {
	if f == nil || !f.live {
		return protocol.ClientFrame{}, ErrFrameClosed
	}
	return f.frame, nil
}

// Close releases payload ownership exactly once and clears internal references.
// It is harmless on nil, zero-value and previously closed frames. It neither
// closes a stream nor forces garbage collection.
func (f *ReceivedClientFrame) Close() {
	if f == nil || !f.live {
		return
	}
	f.live = false
	f.frame = protocol.ClientFrame{}
	lease := f.lease
	f.lease = nil
	lease.Release()
}
