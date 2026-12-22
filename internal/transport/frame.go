// Package transport provides bounded client and peer stream operations.
package transport

import (
	"errors"
	"io"

	"go-kvdb/internal/protocol"
	"go-kvdb/internal/resource"
)

var (
	// ErrInvalidArgument identifies a nil stream or missing budget.
	ErrInvalidArgument = errors.New("transport: invalid argument")

	// ErrFrameClosed identifies an invalid or closed received frame.
	ErrFrameClosed = errors.New("transport: received frame closed")

	// ErrInvalidWriteCount identifies a writer byte-count violation.
	ErrInvalidWriteCount = errors.New("transport: invalid write count")
)

// ReceivedFrame owns one received payload and its reservation.
//
// It must not be copied. View and Close require externally serialized
// access to this frame. Its budget may be shared with other goroutines;
// budget synchronization does not synchronize access to borrowed payloads.
type ReceivedFrame struct {
	noCopy frameNoCopy

	frame protocol.Frame
	lease *resource.Reservation
	live  bool
}

// ReadFrame consumes exactly one frame from r.
//
// The callers owns r and serializes reads on that stream. The budget may
// be shared with other goroutines. This function doesn't close r or read
// ahead beyond current frame through the supplied reader.
//
// A nil stream or budget is invalid. Typed-nil streams are unsupported;
// callers must supply a usable io.Reader.
//
// Header and payload buffers are reserved before allocation.
// On failure, all acquired ownership is released.
func ReadFrame(
	r io.Reader,
	budget *resource.Budget,
) (*ReceivedFrame, error) {
	return readFrame(r, budget, nil)
}

// readFrame invokes onHeader after structural validation and before
// payload reservation. The callback must not retain stream buffers.
func readFrame(
	r io.Reader,
	budget *resource.Budget,
	onHeader func(protocol.Header) error,
) (*ReceivedFrame, error) {
	if r == nil || budget == nil {
		return nil, ErrInvalidArgument
	}

	headerLease, err := budget.Acquire(protocol.FrameHeaderSize)
	if err != nil {
		return nil, err
	}
	defer headerLease.Release()

	headerBytes := make([]byte, protocol.FrameHeaderSize)
	if _, err := io.ReadFull(r, headerBytes); err != nil {
		return nil, err
	}

	header, err := protocol.DecodeHeader(headerBytes)
	if err != nil {
		return nil, err
	}
	if onHeader != nil {
		if err := onHeader(header); err != nil {
			return nil, err
		}
	}

	// DecodeHeader has bounded TotalLength before conversion/subtraction.
	payloadSize := int(header.TotalLength) - protocol.FrameHeaderSize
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
				// A validated header declared a nonempty payload.
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
	}

	return &ReceivedFrame{
		frame: protocol.Frame{
			Type:          header.Type,
			CorrelationID: header.CorrelationID,
			SenderID:      header.SenderID,
			RecipientID:   header.RecipientID,
			Payload:       payload[:len(payload):len(payload)],
		},
		lease: payloadLease,
		live:  true,
	}, nil
}

// WriteFrame writes one validated header followed by the borrowed payload.
//
// The caller owns w, preserves frame.Payload throughout the call, and
// serializes complete frame writes on the stream. The budget may be shared
// with other goroutines. This function neither choses w nor copies payloads.
//
// The returned count is valid progress reported by w, not evidence of
// remote receipt or processing. An invalid writer count is excluded.
func WriteFrame(
	w io.Writer,
	budget *resource.Budget,
	frame protocol.Frame,
) (int64, error) {
	if w == nil || budget == nil {
		return 0, ErrInvalidArgument
	}

	size, err := protocol.FrameEncodedSize(frame)
	if err != nil {
		return 0, err
	}

	lease, err := budget.Acquire(protocol.FrameHeaderSize)
	if err != nil {
		return 0, err
	}
	defer lease.Release()

	header := make([]byte, protocol.FrameHeaderSize)
	_, err = protocol.EncodeHeader(header, protocol.Header{
		TotalLength:   uint32(size),
		Type:          frame.Type,
		CorrelationID: frame.CorrelationID,
		SenderID:      frame.SenderID,
		RecipientID:   frame.RecipientID,
	})
	if err != nil {
		return 0, err
	}

	written, err := writeFramePart(w, header)
	if err != nil {
		return written, err
	}

	payloadWritten, err := writeFramePart(w, frame.Payload)
	return written + payloadWritten, err
}

// View returns metadata and a read-only borrowed payload.
//
// The view expires when Close is called. Go cannot revoke slices already
// returned to callers; callers must stop using every view before closure.
func (f *ReceivedFrame) View() (protocol.Frame, error) {
	if f == nil || !f.live {
		return protocol.Frame{}, ErrFrameClosed
	}
	return f.frame, nil
}

// Close releases payload ownership exactly once.
//
// It is harmless on nil, zero-value, or previously closed frames.
// Closing does not force garbage collection.
func (f *ReceivedFrame) Close() {
	if f == nil || !f.live {
		return
	}

	f.live = false
	f.frame = protocol.Frame{}
	lease := f.lease
	f.lease = nil
	lease.Release()
}

func writeFramePart(w io.Writer, remaining []byte) (int64, error) {
	var total int64
	for len(remaining) != 0 {
		n, err := w.Write(remaining)
		if n < 0 || n > len(remaining) {
			// Preserve an accompanying underlying error as well.
			return total, errors.Join(ErrInvalidWriteCount, err)
		}

		total += int64(n)
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.ErrShortWrite
		}
		remaining = remaining[n:]
	}
	return total, nil
}

type frameNoCopy struct{}

func (*frameNoCopy) Lock()   {}
func (*frameNoCopy) Unlock() {}
