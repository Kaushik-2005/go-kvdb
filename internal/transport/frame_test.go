package transport

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"go-kvdb/internal/protocol"
	"go-kvdb/internal/resource"
)

func TestReadFrameFragmentationCoalescingAndOwnership(t *testing.T) {
	for _, chunk := range []int{1, 3, 17, 4096} {
		budget := frameBudget(t, protocol.MaxFrameSize, 8)
		unrelated, err := budget.Acquire(7)
		if err != nil {
			t.Fatal(err)
		}

		first := wireFrame(t, protocol.MessageEchoRequest, []byte{0, 0xff, 1})
		second := wireFrame(t, protocol.MessageEchoResponse, nil)
		stream := bytes.NewReader(append(first, second...))
		reader := &chunkReader{reader: stream, limit: chunk}

		received, err := ReadFrame(reader, budget)
		if err != nil {
			t.Fatal(err)
		}
		view, err := received.View()
		if err != nil || view.Type != protocol.MessageEchoRequest ||
			view.CorrelationID != 1 || view.SenderID != 2 ||
			view.RecipientID != 3 ||
			!bytes.Equal(view.Payload, []byte{0, 0xff, 1}) ||
			len(view.Payload) != cap(view.Payload) {
			t.Fatalf("view=%+v error=%v", view, err)
		}
		if stream.Len() != len(second) {
			t.Fatal("read consumed bytes from the next frame")
		}
		assertFrameBudget(t, budget, 10, 2)

		received.Close()
		received.Close()
		assertFrameBudget(t, budget, 7, 1)
		if _, err := received.View(); !errors.Is(err, ErrFrameClosed) {
			t.Fatal(err)
		}

		empty, err := ReadFrame(reader, budget)
		if err != nil {
			t.Fatal(err)
		}
		view, err = empty.View()
		if err != nil || view.Type != protocol.MessageEchoResponse ||
			len(view.Payload) != 0 || cap(view.Payload) != 0 {
			t.Fatal("invalid empty response")
		}
		assertFrameBudget(t, budget, 7, 1)
		empty.Close()

		if got, err := ReadFrame(reader, budget); got != nil ||
			!errors.Is(err, io.EOF) {
			t.Fatalf("frame=%v error=%v", got, err)
		}
		unrelated.Release()
		assertFrameBudget(t, budget, 0, 0)
	}
}

func TestReadFrameEveryTruncation(t *testing.T) {
	wire := wireFrame(t, protocol.MessageEchoRequest, []byte{1, 2, 3, 4})
	for offset := 0; offset < len(wire); offset++ {
		budget := frameBudget(t, 1024, 4)
		frame, err := ReadFrame(bytes.NewReader(wire[:offset]), budget)
		want := io.ErrUnexpectedEOF
		if offset == 0 {
			want = io.EOF
		}
		if frame != nil || !errors.Is(err, want) {
			t.Fatalf("offset=%d frame=%v error=%v want=%v",
				offset, frame, err, want)
		}
		assertFrameBudget(t, budget, 0, 0)
	}
}

func TestReadFrameMaximumPayload(t *testing.T) {
	payload := bytes.Repeat([]byte{0xa5}, protocol.MaxPayloadSize)
	wire := wireFrame(t, protocol.MessageEchoResponse, payload)
	budget := frameBudget(t, protocol.MaxFrameSize, 2)

	frame, err := ReadFrame(bytes.NewReader(wire), budget)
	if err != nil {
		t.Fatal(err)
	}
	defer frame.Close()

	view, err := frame.View()
	if err != nil || !bytes.Equal(view.Payload, payload) ||
		cap(view.Payload) != len(payload) {
		t.Fatal("maximum payload mismatch")
	}
	assertFrameBudget(t, budget, protocol.MaxPayloadSize, 1)
	peakBytes, peakCount := budget.PeakUsage()
	if peakBytes != protocol.MaxFrameSize || peakCount != 2 {
		t.Fatalf("peak bytes=%d count=%d", peakBytes, peakCount)
	}
	frame.Close()
	assertFrameBudget(t, budget, 0, 0)
}

func TestReadFrameValidationAndBudgetFailures(t *testing.T) {
	wire := wireFrame(t, protocol.MessageEchoRequest, []byte{1, 2, 3})
	tests := []struct {
		name       string
		maxBytes   uint64
		maxCount   uint64
		mutate     func([]byte)
		want       error
		wantUnread int
	}{
		{"header bytes", 39, 2, nil, resource.ErrExhausted, len(wire)},
		{"payload bytes", 42, 2, nil, resource.ErrExhausted, 3},
		{"payload count", 1024, 1, nil, resource.ErrExhausted, 3},
		{"invalid magic", 40, 1, func(b []byte) {
			b[0] ^= 1
		}, protocol.ErrInvalidEncoding, 3},
		{"invalid length", 40, 1, func(b []byte) {
			binary.LittleEndian.PutUint32(b[12:16], ^uint32(0))
		}, protocol.ErrInvalidEncoding, 3},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			src := bytes.Clone(wire)
			if test.mutate != nil {
				test.mutate(src)
			}
			reader := bytes.NewReader(src)
			budget := frameBudget(t, test.maxBytes, test.maxCount)
			frame, err := ReadFrame(reader, budget)
			if frame != nil || !errors.Is(err, test.want) ||
				reader.Len() != test.wantUnread {
				t.Fatalf("frame=%v error=%v unread=%d",
					frame, err, reader.Len())
			}
			assertFrameBudget(t, budget, 0, 0)
		})
	}
}

func TestReadFrameUnderlyingErrors(t *testing.T) {
	failure := errors.New("injected read failure")
	wire := wireFrame(t, protocol.MessageEchoRequest, []byte{1, 2, 3})
	for _, offset := range []int{0, 5, 40, 41} {
		budget := frameBudget(t, 1024, 4)
		reader := &terminalReader{data: wire[:offset], err: failure}
		frame, err := ReadFrame(reader, budget)
		if frame != nil || !errors.Is(err, failure) {
			t.Fatalf("offset=%d frame=%v error=%v", offset, frame, err)
		}
		assertFrameBudget(t, budget, 0, 0)
	}

	// Adopt io.ReadFull behavior: a simultaneous error is discarded
	// when the requested header has been obtained completely.
	empty := wireFrame(t, protocol.MessageEchoRequest, nil)
	budget := frameBudget(t, 40, 1)
	frame, err := ReadFrame(&terminalReader{
		data: empty, err: failure, errorWithData: true,
	}, budget)
	if err != nil {
		t.Fatal(err)
	}
	frame.Close()
	assertFrameBudget(t, budget, 0, 0)

	// The same rule applies when the complete payload accompanies an error.
	budget = frameBudget(t, 1024, 2)
	frame, err = ReadFrame(&terminalReader{
		data: wire, err: failure, errorWithData: true,
	}, budget)
	if err != nil {
		t.Fatal(err)
	}
	frame.Close()
	assertFrameBudget(t, budget, 0, 0)
}

func TestWriteFramePositiveShortWrites(t *testing.T) {
	for _, payload := range [][]byte{
		nil, {0, 0xff, 1}, make([]byte, protocol.MaxPayloadSize),
	} {
		budget := frameBudget(t, 40, 1)
		writer := &chunkWriter{limit: 17}
		frame := sampleFrame(protocol.MessageEchoResponse, payload)
		n, err := WriteFrame(writer, budget, frame)
		want := wireFrame(t, frame.Type, payload)
		if err != nil || n != int64(len(want)) ||
			!bytes.Equal(writer.data.Bytes(), want) ||
			writer.zeroLengthCalls != 0 {
			t.Fatalf("n=%d error=%v zero writes=%d",
				n, err, writer.zeroLengthCalls)
		}
		assertFrameBudget(t, budget, 0, 0)
		peakBytes, peakCount := budget.PeakUsage()
		if peakBytes != 40 || peakCount != 1 {
			t.Fatalf("write peak bytes=%d count=%d", peakBytes, peakCount)
		}
	}
}

func TestWriteFrameFailures(t *testing.T) {
	failure := errors.New("injected write failure")
	frame := sampleFrame(protocol.MessageEchoRequest, []byte{1, 2, 3})

	tests := []struct {
		name  string
		steps []writeStep
		wantN int64
		want  error
	}{
		{"no progress", []writeStep{{0, nil}}, 0, io.ErrShortWrite},
		{"header error", []writeStep{{5, failure}}, 5, failure},
		{"zero error", []writeStep{{0, failure}}, 0, failure},
		{"complete header error", []writeStep{{40, failure}}, 40, failure},
		{"payload error", []writeStep{{40, nil}, {1, failure}}, 41, failure},
		{"complete payload error", []writeStep{{40, nil}, {3, failure}}, 43, failure},
		{"payload no progress", []writeStep{{40, nil}, {0, nil}}, 40, io.ErrShortWrite},
		{"negative count", []writeStep{{-1, nil}}, 0, ErrInvalidWriteCount},
		{"excessive count", []writeStep{{41, nil}}, 0, ErrInvalidWriteCount},
		{"invalid payload count", []writeStep{{40, nil}, {4, failure}}, 40, ErrInvalidWriteCount},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			budget := frameBudget(t, 40, 1)
			writer := &scriptWriter{steps: test.steps}
			n, err := WriteFrame(writer, budget, frame)
			if n != test.wantN || !errors.Is(err, test.want) ||
				writer.calls != len(test.steps) {
				t.Fatalf("n=%d error=%v calls=%d", n, err, writer.calls)
			}
			if test.name == "invalid payload count" &&
				!errors.Is(err, failure) {
				t.Fatal("invalid count concealed underlying error")
			}
			assertFrameBudget(t, budget, 0, 0)
		})
	}
}

func TestFrameArgumentsAndPreIOFailures(t *testing.T) {
	budget := frameBudget(t, 40, 1)
	frame := sampleFrame(protocol.MessageEchoRequest, nil)
	if got, err := ReadFrame(nil, budget); got != nil ||
		!errors.Is(err, ErrInvalidArgument) {
		t.Fatal(err)
	}
	reader := bytes.NewReader([]byte{1})
	if got, err := ReadFrame(reader, nil); got != nil ||
		!errors.Is(err, ErrInvalidArgument) || reader.Len() != 1 {
		t.Fatal("nil budget consumed input")
	}
	if n, err := WriteFrame(nil, budget, frame); n != 0 ||
		!errors.Is(err, ErrInvalidArgument) {
		t.Fatal(err)
	}
	var dst bytes.Buffer
	if n, err := WriteFrame(&dst, nil, frame); n != 0 ||
		!errors.Is(err, ErrInvalidArgument) {
		t.Fatal(err)
	}
	for _, invalid := range []protocol.Frame{
		{},
		sampleFrame(protocol.MessageEchoRequest, make([]byte, protocol.MaxPayloadSize+1)),
	} {
		if n, err := WriteFrame(&dst, budget, invalid); n != 0 || err == nil {
			t.Fatal("invalid frame accepted")
		}
	}
	small := frameBudget(t, 39, 1)
	if n, err := WriteFrame(&dst, small, frame); n != 0 ||
		!errors.Is(err, resource.ErrExhausted) {
		t.Fatal(err)
	}
	if dst.Len() != 0 {
		t.Fatal("pre-I/O failure wrote bytes")
	}
	assertFrameBudget(t, budget, 0, 0)

	var zeroBudget resource.Budget
	reader = bytes.NewReader([]byte{1})
	if got, err := ReadFrame(reader, &zeroBudget); got != nil ||
		!errors.Is(err, resource.ErrInvalidLimits) || reader.Len() != 1 {
		t.Fatal("zero budget accepted or input consumed")
	}
	for _, received := range []*ReceivedFrame{nil, {}} {
		if _, err := received.View(); !errors.Is(err, ErrFrameClosed) {
			t.Fatal(err)
		}
		received.Close()
		received.Close()
	}
}

func TestFrameIOLeavesStreamOpen(t *testing.T) {
	budget := frameBudget(t, 1024, 4)
	stream := &closeTrackingBuffer{}
	frame := sampleFrame(protocol.MessageEchoRequest, []byte{1})
	if _, err := WriteFrame(stream, budget, frame); err != nil {
		t.Fatal(err)
	}
	received, err := ReadFrame(stream, budget)
	if err != nil {
		t.Fatal(err)
	}
	received.Close()
	if stream.closes != 0 {
		t.Fatal("frame I/O closed caller-owned stream")
	}
	assertFrameBudget(t, budget, 0, 0)
}

func sampleFrame(kind protocol.MessageType, payload []byte) protocol.Frame {
	return protocol.Frame{
		Type: kind, CorrelationID: 1,
		SenderID: 2, RecipientID: 3, Payload: payload,
	}
}

func wireFrame(t *testing.T, kind protocol.MessageType, payload []byte) []byte {
	t.Helper()
	wire := make([]byte, protocol.FrameHeaderSize+len(payload))
	if _, err := protocol.EncodeFrame(wire, sampleFrame(kind, payload)); err != nil {
		t.Fatal(err)
	}
	return wire
}

func frameBudget(t *testing.T, maxBytes, maxCount uint64) *resource.Budget {
	t.Helper()
	budget, err := resource.NewBudget(maxBytes, maxCount)
	if err != nil {
		t.Fatal(err)
	}
	return budget
}

func assertFrameBudget(t *testing.T, budget *resource.Budget, bytes, count uint64) {
	t.Helper()
	if budget.UsedBytes() != bytes || budget.Outstanding() != count {
		t.Fatalf("budget bytes=%d count=%d want bytes=%d count=%d",
			budget.UsedBytes(), budget.Outstanding(), bytes, count)
	}
}

type chunkReader struct {
	reader io.Reader
	limit  int
}

func (r *chunkReader) Read(dst []byte) (int, error) {
	if len(dst) > r.limit {
		dst = dst[:r.limit]
	}
	return r.reader.Read(dst)
}

type terminalReader struct {
	data          []byte
	err           error
	errorWithData bool
}

func (r *terminalReader) Read(dst []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(dst, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 && r.errorWithData {
		return n, r.err
	}
	return n, nil
}

type chunkWriter struct {
	data            bytes.Buffer
	limit           int
	zeroLengthCalls int
}

func (w *chunkWriter) Write(src []byte) (int, error) {
	if len(src) == 0 {
		w.zeroLengthCalls++
	}
	if len(src) > w.limit {
		src = src[:w.limit]
	}
	return w.data.Write(src)
}

type writeStep struct {
	n   int
	err error
}

type scriptWriter struct {
	steps []writeStep
	calls int
}

func (w *scriptWriter) Write(_ []byte) (int, error) {
	if w.calls >= len(w.steps) {
		return 0, errors.New("unexpected write after script ended")
	}
	step := w.steps[w.calls]
	w.calls++
	return step.n, step.err
}

type closeTrackingBuffer struct {
	bytes.Buffer
	closes int
}

func (b *closeTrackingBuffer) Close() error {
	b.closes++
	return nil
}
