package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"testing"
)

func TestFrameGoldenVectors(t *testing.T) {
	tests := []struct {
		name    string
		frame   Frame
		encoded string
	}{
		{
			name: "request",
			frame: Frame{
				Type: MessageEchoRequest, CorrelationID: 1,
				SenderID: 2, RecipientID: 3,
				Payload: []byte{0x00, 0xff, 0x41},
			},
			encoded: "474f4b5644425450" +
				"0100" + "0100" + "2b000000" +
				"0100000000000000" +
				"0200000000000000" +
				"0300000000000000" + "00ff41",
		},
		{
			name: "empty response",
			frame: Frame{
				Type: MessageEchoResponse, CorrelationID: 1,
				SenderID: 3, RecipientID: 2,
			},
			encoded: "474f4b5644425450" +
				"0100" + "0200" + "28000000" +
				"0100000000000000" +
				"0300000000000000" +
				"0200000000000000",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			want, err := hex.DecodeString(test.encoded)
			if err != nil {
				t.Fatal(err)
			}
			size, err := FrameEncodedSize(test.frame)
			if err != nil || size != len(want) {
				t.Fatalf("size=%d error=%v", size, err)
			}
			dst := bytes.Repeat([]byte{0xcc}, size+3)
			n, err := EncodeFrame(dst, test.frame)
			if err != nil || n != size ||
				!bytes.Equal(dst[:size], want) ||
				!bytes.Equal(dst[size:], []byte{0xcc, 0xcc, 0xcc}) {
				t.Fatalf("encoding=%x n=%d error=%v", dst, n, err)
			}

			h := Header{
				TotalLength: uint32(size), Type: test.frame.Type,
				CorrelationID: test.frame.CorrelationID,
				SenderID:      test.frame.SenderID,
				RecipientID:   test.frame.RecipientID,
			}
			header := bytes.Repeat([]byte{0xcc}, FrameHeaderSize+1)
			n, err = EncodeHeader(header, h)
			if err != nil || n != FrameHeaderSize ||
				!bytes.Equal(header[:FrameHeaderSize], want[:FrameHeaderSize]) ||
				header[FrameHeaderSize] != 0xcc {
				t.Fatal("header encoding or suffix mismatch")
			}
			gotHeader, err := DecodeHeader(want[:FrameHeaderSize])
			if err != nil || gotHeader != h {
				t.Fatalf("header=%+v error=%v", gotHeader, err)
			}

			view, err := DecodeFrameView(want)
			if err != nil || view.Type != test.frame.Type ||
				view.CorrelationID != test.frame.CorrelationID ||
				view.SenderID != test.frame.SenderID ||
				view.RecipientID != test.frame.RecipientID ||
				!bytes.Equal(view.Payload, test.frame.Payload) {
				t.Fatalf("frame=%+v error=%v", view, err)
			}
			again := make([]byte, size)
			if _, err := EncodeFrame(again, view); err != nil ||
				!bytes.Equal(again, want) {
				t.Fatal("canonical re-encoding mismatch")
			}
		})
	}
}

func TestFrameHeaderValidation(t *testing.T) {
	original := encodedFrameForTest(t, []byte{1, 2, 3})
	for size := 0; size < FrameHeaderSize; size++ {
		h, err := DecodeHeader(original[:size])
		if h != (Header{}) || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("header length=%d header=%+v error=%v", size, h, err)
		}
		f, err := DecodeFrameView(original[:size])
		assertZeroFrameError(t, f, err, io.ErrUnexpectedEOF)
	}
	if h, err := DecodeHeader(original[:41]); h != (Header{}) ||
		!errors.Is(err, ErrInvalidEncoding) {
		t.Fatal("oversized header accepted")
	}

	tests := []struct {
		name   string
		mutate func([]byte)
		want   error
	}{
		{"magic", func(b []byte) { b[0] ^= 1 }, ErrInvalidEncoding},
		{"version", func(b []byte) {
			binary.LittleEndian.PutUint16(b[8:10], 2)
		}, ErrUnsupportedVersion},
		{"zero type", func(b []byte) {
			binary.LittleEndian.PutUint16(b[10:12], 0)
		}, ErrUnsupportedType},
		{"unknown type", func(b []byte) {
			binary.LittleEndian.PutUint16(b[10:12], 0xffff)
		}, ErrUnsupportedType},
		{"short total", func(b []byte) {
			binary.LittleEndian.PutUint32(b[12:16], 39)
		}, ErrInvalidEncoding},
		{"large total", func(b []byte) {
			binary.LittleEndian.PutUint32(b[12:16], MaxFrameSize+1)
		}, ErrInvalidEncoding},
		{"uint32 maximum", func(b []byte) {
			binary.LittleEndian.PutUint32(b[12:16], ^uint32(0))
		}, ErrInvalidEncoding},
		{"zero correlation", func(b []byte) {
			clear(b[16:24])
		}, ErrInvalidEncoding},
		{"zero sender", func(b []byte) {
			clear(b[24:32])
		}, ErrInvalidEncoding},
		{"zero recipient", func(b []byte) {
			clear(b[32:40])
		}, ErrInvalidEncoding},
		{"magic before version", func(b []byte) {
			b[0] ^= 1
			b[8] = 2
		}, ErrInvalidEncoding},
		{"version before type", func(b []byte) {
			b[8] = 2
			clear(b[10:12])
		}, ErrUnsupportedVersion},
		{"type before length", func(b []byte) {
			clear(b[10:16])
		}, ErrUnsupportedType},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			src := bytes.Clone(original)
			test.mutate(src)
			h, err := DecodeHeader(src[:FrameHeaderSize])
			if h != (Header{}) || !errors.Is(err, test.want) {
				t.Fatalf("header=%+v error=%v want=%v", h, err, test.want)
			}
			// An invalid complete header takes precedence over absent payload.
			f, err := DecodeFrameView(src[:FrameHeaderSize])
			assertZeroFrameError(t, f, err, test.want)
		})
	}
}

func TestFramePayloadBoundariesAndBorrowing(t *testing.T) {
	for _, payload := range [][]byte{
		nil, {}, {0, 0xff, 1}, make([]byte, MaxPayloadSize),
	} {
		src := encodedFrameForTest(t, payload)
		view, err := DecodeFrameView(src)
		if err != nil || len(view.Payload) != len(payload) ||
			cap(view.Payload) != len(payload) {
			t.Fatalf("length=%d capacity=%d error=%v",
				len(view.Payload), cap(view.Payload), err)
		}
		if len(payload) > 0 {
			src[FrameHeaderSize] ^= 0xff
			if view.Payload[0] != src[FrameHeaderSize] {
				t.Fatal("payload did not borrow source")
			}
		}
	}

	src := encodedFrameForTest(t, []byte{1, 2, 3})
	for size := FrameHeaderSize; size < len(src); size++ {
		f, err := DecodeFrameView(src[:size])
		assertZeroFrameError(t, f, err, io.ErrUnexpectedEOF)
	}
	f, err := DecodeFrameView(append(src, 0))
	assertZeroFrameError(t, f, err, ErrInvalidEncoding)

	// Self-directed routing is a transport policy, not a codec rejection.
	self := validFrameForTest(nil)
	self.RecipientID = self.SenderID
	if _, err := FrameEncodedSize(self); err != nil {
		t.Fatal(err)
	}
}

func TestFrameEncoderFailuresPreserveDestination(t *testing.T) {
	tests := []struct {
		name  string
		frame Frame
		want  error
	}{
		{"short destination", validFrameForTest([]byte{1}), io.ErrShortBuffer},
		{"unknown type", Frame{Type: 99}, ErrUnsupportedType},
		{"zero correlation", Frame{
			Type: MessageEchoRequest, SenderID: 1, RecipientID: 2,
		}, ErrInvalidEncoding},
		{"zero sender", Frame{
			Type: MessageEchoRequest, CorrelationID: 1, RecipientID: 2,
		}, ErrInvalidEncoding},
		{"zero recipient", Frame{
			Type: MessageEchoRequest, CorrelationID: 1, SenderID: 2,
		}, ErrInvalidEncoding},
		{"size before type", Frame{
			Payload: make([]byte, MaxPayloadSize+1),
		}, ErrFrameTooLarge},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			backing := bytes.Repeat([]byte{0xa5}, 64)
			before := bytes.Clone(backing)
			n, err := EncodeFrame(backing[:1], test.frame)
			if n != 0 || !errors.Is(err, test.want) ||
				!bytes.Equal(backing, before) {
				t.Fatalf("n=%d error=%v destination changed=%v",
					n, err, !bytes.Equal(backing, before))
			}
			if test.want != io.ErrShortBuffer {
				size, err := FrameEncodedSize(test.frame)
				if size != 0 || !errors.Is(err, test.want) {
					t.Fatalf("size=%d error=%v", size, err)
				}
			}
		})
	}

	for _, test := range []struct {
		header Header
		want   error
	}{
		{Header{}, ErrUnsupportedType},
		{Header{Type: MessageEchoRequest}, ErrInvalidEncoding},
		{Header{
			TotalLength: 40, Type: MessageEchoRequest,
			CorrelationID: 1, SenderID: 2, RecipientID: 3,
		}, io.ErrShortBuffer},
	} {
		backing := bytes.Repeat([]byte{0xa5}, 64)
		before := bytes.Clone(backing)
		n, err := EncodeHeader(backing[:1], test.header)
		if n != 0 || !errors.Is(err, test.want) ||
			!bytes.Equal(backing, before) {
			t.Fatalf("header n=%d error=%v", n, err)
		}
	}
}

func TestFrameValidPathsAllocateNothing(t *testing.T) {
	frame := validFrameForTest([]byte{0, 1, 0xff})
	dst := make([]byte, FrameHeaderSize+len(frame.Payload))
	header := Header{
		TotalLength: uint32(len(dst)), Type: frame.Type,
		CorrelationID: frame.CorrelationID,
		SenderID:      frame.SenderID, RecipientID: frame.RecipientID,
	}

	allocations := testing.AllocsPerRun(1000, func() {
		if _, err := EncodeHeader(dst, header); err != nil {
			panic(err)
		}
		if _, err := DecodeHeader(dst[:FrameHeaderSize]); err != nil {
			panic(err)
		}
		if _, err := FrameEncodedSize(frame); err != nil {
			panic(err)
		}
		if _, err := EncodeFrame(dst, frame); err != nil {
			panic(err)
		}
		if _, err := DecodeFrameView(dst); err != nil {
			panic(err)
		}
	})
	if allocations != 0 {
		t.Fatalf("valid codec paths allocate: %g", allocations)
	}
}

func validFrameForTest(payload []byte) Frame {
	return Frame{
		Type: MessageEchoRequest, CorrelationID: 1,
		SenderID: 2, RecipientID: 3, Payload: payload,
	}
}

func encodedFrameForTest(t *testing.T, payload []byte) []byte {
	t.Helper()
	dst := make([]byte, FrameHeaderSize+len(payload))
	if _, err := EncodeFrame(dst, validFrameForTest(payload)); err != nil {
		t.Fatal(err)
	}
	return dst
}

func assertZeroFrameError(t *testing.T, f Frame, err, want error) {
	t.Helper()
	if !errors.Is(err, want) || f.Type != 0 || f.CorrelationID != 0 ||
		f.SenderID != 0 || f.RecipientID != 0 || f.Payload != nil {
		t.Fatalf("frame=%+v error=%v want=%v", f, err, want)
	}
}
