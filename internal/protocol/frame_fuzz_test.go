package protocol

import (
	"bytes"
	"testing"
)

func FuzzDecodeHeader(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("GOKVDBTP"))

	valid := make([]byte, FrameHeaderSize)
	_, err := EncodeHeader(valid, Header{
		TotalLength:   FrameHeaderSize,
		Type:          MessageEchoRequest,
		CorrelationID: 1,
		SenderID:      2,
		RecipientID:   3,
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(valid)

	f.Fuzz(func(t *testing.T, src []byte) {
		header, err := DecodeHeader(src)
		if err != nil {
			if header != (Header{}) {
				t.Fatal("failed decoding returned nonzero header")
			}
			return
		}
		var dst [FrameHeaderSize]byte
		n, err := EncodeHeader(dst[:], header)
		if err != nil || n != len(src) || !bytes.Equal(dst[:], src) {
			t.Fatal("header did not canonically re-encode")
		}
	})
}

func FuzzDecodeFrameView(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("GOKVDBTP"))
	for _, payload := range [][]byte{nil, {0, 0xff, 1}} {
		dst := make([]byte, FrameHeaderSize+len(payload))
		if _, err := EncodeFrame(dst, validFrameForTest(payload)); err != nil {
			f.Fatal(err)
		}
		f.Add(dst)
	}

	f.Fuzz(func(t *testing.T, src []byte) {
		view, err := DecodeFrameView(src)
		if err != nil {
			if view.Type != 0 || view.CorrelationID != 0 ||
				view.SenderID != 0 || view.RecipientID != 0 ||
				view.Payload != nil {
				t.Fatal("failed decoding returned nonzero frame")
			}
			return
		}
		if len(src) > MaxFrameSize ||
			len(view.Payload) != cap(view.Payload) {
			t.Fatal("invalid borrowed-view bounds")
		}
		dst := make([]byte, len(src))
		n, err := EncodeFrame(dst, view)
		if err != nil || n != len(src) || !bytes.Equal(dst, src) {
			t.Fatal("frame did not canonically re-encode")
		}
	})
}
