package wal

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
	"testing"
)

func TestCRC32CKnownVector(t *testing.T) {
	const want uint32 = 0xE3069283
	src := []byte("123456789")
	if referenceCRC(src) != want ||
		crc32.Checksum(src, walCRCTable) != want {
		t.Fatal("CRC-32C known vector failed")
	}
}

func TestCodecGoldenLayouts(t *testing.T) {
	file := make([]byte, FileHeaderSize+3)
	n, err := EncodeFileHeader(file, FileHeader{Mode: StandaloneMode})
	if err != nil || n != FileHeaderSize {
		t.Fatalf("file header: n=%d error=%v", n, err)
	}

	wantFile := mustHex(t, "474f4b564442574c01000100")
	wantFile = appendReferenceCRC(wantFile)
	if !bytes.Equal(file[:n], wantFile) {
		t.Fatalf("file header=%x want=%x", file[:n], wantFile)
	}

	descriptor := descriptorForTest()
	payload := make([]byte, SegmentDescriptorPayloadSize)
	if _, err := EncodeSegmentDescriptorPayload(payload, descriptor); err != nil {
		t.Fatal(err)
	}
	wantPayload := mustHex(t,
		"0102030405060708090a0b0c0d0e0f10"+
			"0807060504030201"+
			"1817161514131211",
	)
	if !bytes.Equal(payload, wantPayload) {
		t.Fatalf("descriptor=%x want=%x", payload, wantPayload)
	}

	tests := []struct {
		record Record
		header string
	}{
		{
			record: commandForTest(MinCommandPayloadSize),
			header: "4900000001010000" +
				"0807060504030201" +
				"0000000000000000",
		},
		{
			record: Record{
				Type: RecordSegmentDescriptor, Payload: payload,
			},
			header: "4000000001100000" +
				"0000000000000000" +
				"0000000000000000",
		},
	}
	for _, test := range tests {
		header := mustHex(t, test.header)
		header = appendReferenceCRCForData(header, test.record.Payload)
		header = appendReferenceCRC(header)
		want := append(header, test.record.Payload...)

		dst := bytes.Repeat([]byte{0xA5}, len(want)+3)
		n, err := EncodeRecord(dst, test.record)
		if err != nil || n != len(want) {
			t.Fatalf("record: n=%d error=%v", n, err)
		}
		if !bytes.Equal(dst[:n], want) ||
			!bytes.Equal(dst[n:], []byte{0xA5, 0xA5, 0xA5}) {
			t.Fatal("record layout or suffix mismatch")
		}
	}
}

func TestFileHeaderValidation(t *testing.T) {
	original := fileBytesForTest(t)
	for length := 0; length < FileHeaderSize; length++ {
		_, err := DecodeFileHeader(original[:length])
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("length %d: %v", length, err)
		}
	}
	if _, err := DecodeFileHeader(append(bytes.Clone(original), 0)); !errors.Is(err, ErrInvalidEncoding) {
		t.Fatalf("trailing bytes: %v", err)
	}

	tests := []struct {
		offset int
		value  byte
		want   error
	}{
		{0, 'X', ErrInvalidEncoding},
		{8, 2, ErrUnsupportedVersion},
		{10, 0, ErrUnsupportedMode},
		{10, 2, ErrUnsupportedMode},
		{10, 255, ErrUnsupportedMode},
		{11, 1, ErrInvalidEncoding},
	}
	for _, test := range tests {
		src := bytes.Clone(original)
		src[test.offset] = test.value
		refreshCRC(src, 12)
		value, err := DecodeFileHeader(src)
		if !errors.Is(err, test.want) || value != (FileHeader{}) {
			t.Fatalf("offset %d: value=%+v error=%v",
				test.offset, value, err)
		}
	}
	for offset := range original {
		src := bytes.Clone(original)
		src[offset] ^= 1
		if _, err := DecodeFileHeader(src); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("corruption at %d: %v", offset, err)
		}
	}
}

func TestRecordLengthsAndBorrowedPayload(t *testing.T) {
	for _, size := range []int{MinCommandPayloadSize, MaxCommandPayloadSize} {
		record := commandForTest(size)
		src := recordBytesForTest(t, record)
		if len(src) != RecordHeaderSize+size {
			t.Fatal("incorrect record size")
		}

		header, err := DecodeRecordHeader(src[:RecordHeaderSize])
		if err != nil || int(header.TotalLength) != len(src) {
			t.Fatalf("header=%+v error=%v", header, err)
		}
		view, err := DecodeRecordView(src)
		if err != nil || view.Index != record.Index ||
			view.Type != record.Type || view.Term != 0 {
			t.Fatalf("view=%+v error=%v", view, err)
		}
		if len(view.Payload) != size || cap(view.Payload) != size {
			t.Fatal("payload length or capacity incorrect")
		}

		// This mutation demonstrates borrowing; real callers must not do it.
		src[RecordHeaderSize] ^= 1
		if view.Payload[0] != src[RecordHeaderSize] {
			t.Fatal("decoded payload does not alias source")
		}
	}

	src := recordBytesForTest(t, commandForTest(MinCommandPayloadSize))
	for length := 0; length < len(src); length++ {
		_, err := DecodeRecordView(src[:length])
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("record truncation at %d: %v", length, err)
		}
	}
	for length := 0; length < RecordHeaderSize; length++ {
		if _, err := DecodeRecordHeader(src[:length]); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("header truncation at %d: %v", length, err)
		}
	}
	if _, err := DecodeRecordHeader(src[:RecordHeaderSize+1]); !errors.Is(err, ErrInvalidEncoding) {
		t.Fatalf("extra header byte: %v", err)
	}
	if _, err := DecodeRecordView(append(bytes.Clone(src), 0)); !errors.Is(err, ErrInvalidEncoding) {
		t.Fatalf("extra record byte: %v", err)
	}

	// Maximum index is valid in isolation. Continuity belongs to scanning.
	record := commandForTest(MinCommandPayloadSize)
	record.Index = ^uint64(0)
	if _, err := DecodeRecordView(recordBytesForTest(t, record)); err != nil {
		t.Fatal(err)
	}
}

func TestRecordInvalidHeaders(t *testing.T) {
	original := recordBytesForTest(t, commandForTest(MinCommandPayloadSize))
	tests := []struct {
		name   string
		mutate func([]byte)
		want   error
	}{
		{"version", func(b []byte) { b[4] = 2 }, ErrUnsupportedVersion},
		{"type", func(b []byte) { b[5] = 255 }, ErrInvalidEncoding},
		{"reserved 6", func(b []byte) { b[6] = 1 }, ErrInvalidEncoding},
		{"reserved 7", func(b []byte) { b[7] = 1 }, ErrInvalidEncoding},
		{"zero index", func(b []byte) {
			clear(b[8:16])
		}, ErrInvalidEncoding},
		{"nonzero term", func(b []byte) {
			b[16] = 1
		}, ErrInvalidEncoding},
	}
	for _, length := range []uint32{
		0, 31, 32, MinCommandRecordSize - 1,
		MaxCommandRecordSize + 1, ^uint32(0),
	} {
		tests = append(tests, struct {
			name   string
			mutate func([]byte)
			want   error
		}{
			name: "invalid length",
			mutate: func(b []byte) {
				binary.LittleEndian.PutUint32(b[:4], length)
			},
			want: ErrInvalidEncoding,
		})
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			src := bytes.Clone(original)
			test.mutate(src)
			refreshCRC(src, 28)
			before := bytes.Clone(src)

			h, err := DecodeRecordHeader(src[:RecordHeaderSize])
			if !errors.Is(err, test.want) || h != (RecordHeader{}) {
				t.Fatalf("header=%+v error=%v", h, err)
			}
			record, err := DecodeRecordView(src)
			if !errors.Is(err, test.want) || !zeroRecord(record) {
				t.Fatalf("record=%+v error=%v", record, err)
			}
			if !bytes.Equal(src, before) {
				t.Fatal("decoder modified source")
			}
		})
	}
}

func TestRecordChecksumFailures(t *testing.T) {
	original := recordBytesForTest(t, commandForTest(MinCommandPayloadSize))
	for offset := range original {
		src := bytes.Clone(original)
		src[offset] ^= 1
		if _, err := DecodeRecordView(src); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("corruption at %d: %v", offset, err)
		}
	}

	// A changed payload checksum with a valid header CRC must still fail.
	src := bytes.Clone(original)
	src[24] ^= 1
	refreshCRC(src, 28)
	if _, err := DecodeRecordView(src); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("payload CRC field: %v", err)
	}

	// The stored header checksum must use little-endian encoding.
	src = bytes.Clone(original)
	sum := referenceCRC(src[:28])
	binary.BigEndian.PutUint32(src[28:32], sum)
	if bytes.Equal(src, original) {
		t.Fatal("fixture does not distinguish checksum byte order")
	}
	if _, err := DecodeRecordView(src); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("big-endian header checksum: %v", err)
	}
}

func TestDescriptorValidation(t *testing.T) {
	valid := descriptorForTest()
	var payload [SegmentDescriptorPayloadSize]byte
	if _, err := EncodeSegmentDescriptorPayload(payload[:], valid); err != nil {
		t.Fatal(err)
	}

	for length := 0; length < len(payload); length++ {
		if _, err := DecodeSegmentDescriptorPayload(payload[:length]); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("descriptor truncation %d: %v", length, err)
		}
	}
	if _, err := DecodeSegmentDescriptorPayload(append(payload[:], 0)); !errors.Is(err, ErrInvalidEncoding) {
		t.Fatalf("descriptor trailing byte: %v", err)
	}

	bad := []SegmentDescriptor{valid, valid, valid}
	bad[0].DatabaseID = [16]byte{}
	bad[1].SegmentNumber = 0
	bad[2].FirstCommandIndex = 0

	for _, descriptor := range bad {
		dst := bytes.Repeat([]byte{0xA5}, SegmentDescriptorPayloadSize+3)
		before := bytes.Clone(dst)
		if n, err := EncodeSegmentDescriptorPayload(dst, descriptor); n != 0 || !errors.Is(err, ErrInvalidEncoding) {
			t.Fatalf("invalid descriptor: n=%d error=%v", n, err)
		}
		if !bytes.Equal(dst, before) {
			t.Fatal("failed descriptor encoder modified destination")
		}
	}

	// Validate fields through a complete record with both CRCs corrected.
	for _, interval := range [][2]int{{0, 16}, {16, 24}, {24, 32}} {
		src := recordBytesForTest(t, Record{
			Type: RecordSegmentDescriptor, Payload: payload[:],
		})
		clear(src[RecordHeaderSize+interval[0] : RecordHeaderSize+interval[1]])
		refreshRecordCRCs(src)
		record, err := DecodeRecordView(src)
		if !errors.Is(err, ErrInvalidEncoding) || !zeroRecord(record) {
			t.Fatalf("invalid descriptor record: %+v %v", record, err)
		}
		if _, err := RecordEncodedSize(Record{
			Type: RecordSegmentDescriptor, Payload: src[RecordHeaderSize:],
		}); !errors.Is(err, ErrInvalidEncoding) {
			t.Fatalf("invalid descriptor sizing: %v", err)
		}
	}

	decoded, err := DecodeSegmentDescriptorPayload(payload[:])
	if err != nil || decoded != valid {
		t.Fatalf("descriptor=%+v error=%v", decoded, err)
	}
	clear(payload[:])
	if decoded != valid {
		t.Fatal("decoded descriptor aliases input")
	}
}

func TestRecordEncoderFailures(t *testing.T) {
	valid := commandForTest(MinCommandPayloadSize)
	tests := []Record{
		{Type: RecordCommand, Index: 0, Payload: valid.Payload},
		{Type: RecordCommand, Index: 1, Term: 1, Payload: valid.Payload},
		{Type: RecordCommand, Index: 1, Payload: make([]byte, 40)},
		{Type: RecordCommand, Index: 1, Payload: make([]byte, MaxCommandPayloadSize+1)},
		{Type: 255, Index: 1, Payload: valid.Payload},
		{Type: RecordSegmentDescriptor, Payload: make([]byte, 32)},
		{Type: RecordSegmentDescriptor, Payload: make([]byte, 31)},
	}
	var descriptorPayload [SegmentDescriptorPayloadSize]byte
	if _, err := EncodeSegmentDescriptorPayload(
		descriptorPayload[:], descriptorForTest(),
	); err != nil {
		t.Fatal(err)
	}
	tests = append(tests,
		Record{Type: RecordSegmentDescriptor, Index: 1, Payload: descriptorPayload[:]},
		Record{Type: RecordSegmentDescriptor, Term: 1, Payload: descriptorPayload[:]},
	)

	for _, record := range tests {
		dst := bytes.Repeat([]byte{0xA5}, 200)
		before := bytes.Clone(dst)
		if size, err := RecordEncodedSize(record); size != 0 || !errors.Is(err, ErrInvalidEncoding) {
			t.Fatalf("invalid size=%d error=%v", size, err)
		}
		if n, err := EncodeRecord(dst, record); n != 0 || !errors.Is(err, ErrInvalidEncoding) {
			t.Fatalf("invalid encode n=%d error=%v", n, err)
		}
		if !bytes.Equal(dst, before) {
			t.Fatal("failed record encoder modified destination")
		}
	}

	assertUnchangedEncoding(t, MinCommandRecordSize,
		func(dst []byte) (int, error) { return EncodeRecord(dst, valid) })
	assertUnchangedEncoding(t, FileHeaderSize,
		func(dst []byte) (int, error) {
			return EncodeFileHeader(dst, FileHeader{Mode: StandaloneMode})
		})
	assertUnchangedEncoding(t, SegmentDescriptorPayloadSize,
		func(dst []byte) (int, error) {
			return EncodeSegmentDescriptorPayload(dst, descriptorForTest())
		})

	if n, err := EncodeFileHeader(nil, FileHeader{Mode: 2}); n != 0 || !errors.Is(err, ErrUnsupportedMode) {
		t.Fatalf("invalid mode precedence: n=%d error=%v", n, err)
	}
}

func TestSegmentNames(t *testing.T) {
	for _, test := range []struct {
		number uint64
		name   string
	}{
		{1, "00000000000000000001.wal"},
		{42, "00000000000000000042.wal"},
		{^uint64(0), "18446744073709551615.wal"},
	} {
		dst := bytes.Repeat([]byte{0xA5}, SegmentNameSize+3)
		n, err := FormatSegmentName(dst, test.number)
		if err != nil || n != SegmentNameSize ||
			string(dst[:n]) != test.name {
			t.Fatalf("format n=%d error=%v bytes=%q", n, err, dst)
		}
		if !bytes.Equal(dst[n:], []byte{0xA5, 0xA5, 0xA5}) {
			t.Fatal("formatter modified suffix")
		}
		number, err := ParseSegmentName(test.name)
		if err != nil || number != test.number {
			t.Fatalf("parse number=%d error=%v", number, err)
		}
	}

	for _, name := range []string{
		"", "1.wal", "00000000000000000000.wal",
		"18446744073709551616.wal",
		"00000000000000000001.WAL",
		"00000000000000000001.wal.tmp",
		"+0000000000000000001.wal",
		"0000000000000000000x.wal",
		"0000000000000000000/.wal",
		"0000000000000000000\x00.wal",
	} {
		if number, err := ParseSegmentName(name); number != 0 || !errors.Is(err, ErrInvalidSegmentName) {
			t.Fatalf("invalid name %q: number=%d error=%v", name, number, err)
		}
	}

	assertUnchangedEncoding(t, SegmentNameSize,
		func(dst []byte) (int, error) { return FormatSegmentName(dst, 1) })
	if n, err := FormatSegmentName(nil, 0); n != 0 || !errors.Is(err, ErrInvalidSegmentName) {
		t.Fatalf("zero number precedence: n=%d error=%v", n, err)
	}
}

func TestCodecAllocations(t *testing.T) {
	record := commandForTest(MinCommandPayloadSize)
	descriptor := descriptorForTest()
	var recordBuffer [MinCommandRecordSize]byte
	var fileBuffer [FileHeaderSize]byte
	var descriptorBuffer [SegmentDescriptorPayloadSize]byte
	var nameBuffer [SegmentNameSize]byte

	allocations := testing.AllocsPerRun(100, func() {
		if _, err := EncodeRecord(recordBuffer[:], record); err != nil {
			panic(err)
		}
		if _, err := DecodeRecordView(recordBuffer[:]); err != nil {
			panic(err)
		}
		if _, err := DecodeRecordHeader(recordBuffer[:RecordHeaderSize]); err != nil {
			panic(err)
		}
		if _, err := EncodeFileHeader(fileBuffer[:], FileHeader{StandaloneMode}); err != nil {
			panic(err)
		}
		if _, err := DecodeFileHeader(fileBuffer[:]); err != nil {
			panic(err)
		}
		if _, err := EncodeSegmentDescriptorPayload(descriptorBuffer[:], descriptor); err != nil {
			panic(err)
		}
		if _, err := DecodeSegmentDescriptorPayload(descriptorBuffer[:]); err != nil {
			panic(err)
		}
		if _, err := FormatSegmentName(nameBuffer[:], 1); err != nil {
			panic(err)
		}
		if _, err := ParseSegmentName(string(nameBuffer[:])); err != nil {
			panic(err)
		}
	})
	if allocations != 0 {
		t.Fatalf("allocations=%v want=0", allocations)
	}
}

func FuzzDecodeRecordView(f *testing.F) {
	f.Add([]byte{})
	f.Add(recordBytesForTest(f, commandForTest(MinCommandPayloadSize)))
	var payload [SegmentDescriptorPayloadSize]byte
	if _, err := EncodeSegmentDescriptorPayload(
		payload[:], descriptorForTest(),
	); err != nil {
		f.Fatal(err)
	}
	f.Add(recordBytesForTest(f, Record{
		Type: RecordSegmentDescriptor, Payload: payload[:],
	}))

	f.Fuzz(func(t *testing.T, src []byte) {
		record, err := DecodeRecordView(src)
		if err != nil {
			if !zeroRecord(record) {
				t.Fatal("failed decoder returned a nonzero record")
			}
			return
		}
		if cap(record.Payload) != len(record.Payload) {
			t.Fatal("unrestricted payload capacity")
		}
		dst := make([]byte, len(src))
		n, err := EncodeRecord(dst, record)
		if err != nil || n != len(src) || !bytes.Equal(dst, src) {
			t.Fatalf("round trip n=%d error=%v", n, err)
		}
	})
}

func FuzzDecodeWALFixed(f *testing.F) {
	f.Add([]byte{})
	f.Add(fileBytesForTest(f))
	f.Add(recordBytesForTest(f, commandForTest(MinCommandPayloadSize))[:RecordHeaderSize])
	var payload [SegmentDescriptorPayloadSize]byte
	if _, err := EncodeSegmentDescriptorPayload(payload[:], descriptorForTest()); err != nil {
		f.Fatal(err)
	}
	f.Add(payload[:])

	f.Fuzz(func(t *testing.T, src []byte) {
		if h, err := DecodeFileHeader(src); err == nil {
			var dst [FileHeaderSize]byte
			if _, err := EncodeFileHeader(dst[:], h); err != nil ||
				!bytes.Equal(dst[:], src) {
				t.Fatal("file-header round trip failed")
			}
		} else if h != (FileHeader{}) {
			t.Fatal("failed file-header decode returned nonzero value")
		}

		if h, err := DecodeRecordHeader(src); err == nil {
			if h.TotalLength < SegmentDescriptorRecordSize ||
				h.TotalLength > MaxCommandRecordSize {
				t.Fatal("unbounded decoded header")
			}
		} else if h != (RecordHeader{}) {
			t.Fatal("failed record-header decode returned nonzero value")
		}

		if d, err := DecodeSegmentDescriptorPayload(src); err == nil {
			var dst [SegmentDescriptorPayloadSize]byte
			if _, err := EncodeSegmentDescriptorPayload(dst[:], d); err != nil ||
				!bytes.Equal(dst[:], src) {
				t.Fatal("descriptor round trip failed")
			}
		} else if d != (SegmentDescriptor{}) {
			t.Fatal("failed descriptor decode returned nonzero value")
		}
	})
}

func FuzzParseSegmentName(f *testing.F) {
	f.Add("")
	f.Add("00000000000000000001.wal")
	f.Add("18446744073709551615.wal")
	f.Add("18446744073709551616.wal")

	f.Fuzz(func(t *testing.T, name string) {
		number, err := ParseSegmentName(name)
		if err != nil {
			if number != 0 {
				t.Fatal("failed parser returned nonzero number")
			}
			return
		}
		var dst [SegmentNameSize]byte
		if _, err := FormatSegmentName(dst[:], number); err != nil ||
			string(dst[:]) != name {
			t.Fatal("filename round trip failed")
		}
	})
}

func descriptorForTest() SegmentDescriptor {
	return SegmentDescriptor{
		DatabaseID: [16]byte{
			1, 2, 3, 4, 5, 6, 7, 8,
			9, 10, 11, 12, 13, 14, 15, 16,
		},
		SegmentNumber:     0x0102030405060708,
		FirstCommandIndex: 0x1112131415161718,
	}
}

func commandForTest(size int) Record {
	return Record{
		Type:    RecordCommand,
		Index:   0x0102030405060708,
		Payload: bytes.Repeat([]byte{0xA5}, size),
	}
}

func fileBytesForTest(t testing.TB) []byte {
	t.Helper()
	dst := make([]byte, FileHeaderSize)
	if _, err := EncodeFileHeader(dst, FileHeader{StandaloneMode}); err != nil {
		t.Fatal(err)
	}
	return dst
}

func recordBytesForTest(t testing.TB, r Record) []byte {
	t.Helper()
	size, err := RecordEncodedSize(r)
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]byte, size)
	if _, err := EncodeRecord(dst, r); err != nil {
		t.Fatal(err)
	}
	return dst
}

func assertUnchangedEncoding(
	t *testing.T,
	size int,
	encode func([]byte) (int, error),
) {
	t.Helper()
	dst := bytes.Repeat([]byte{0xA5}, size+3)
	before := bytes.Clone(dst)
	n, err := encode(dst[:size-1])
	if n != 0 || !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("short destination: n=%d error=%v", n, err)
	}
	if !bytes.Equal(dst, before) {
		t.Fatal("short-buffer failure modified destination")
	}
}

func zeroRecord(r Record) bool {
	return r.Type == 0 && r.Index == 0 && r.Term == 0 && r.Payload == nil
}

func mustHex(t testing.TB, value string) []byte {
	t.Helper()
	decoded, err := hex.DecodeString(value)
	if err != nil {
		t.Fatal(err)
	}
	return decoded
}

func refreshCRC(dst []byte, offset int) {
	binary.LittleEndian.PutUint32(
		dst[offset:offset+4], referenceCRC(dst[:offset]),
	)
}

func refreshRecordCRCs(dst []byte) {
	binary.LittleEndian.PutUint32(
		dst[24:28], referenceCRC(dst[RecordHeaderSize:]),
	)
	refreshCRC(dst, 28)
}

func appendReferenceCRC(src []byte) []byte {
	return appendReferenceCRCForData(src, src)
}

func appendReferenceCRCForData(dst, data []byte) []byte {
	var encoded [4]byte
	binary.LittleEndian.PutUint32(encoded[:], referenceCRC(data))
	return append(dst, encoded[:]...)
}

// Independent bitwise oracle: no production lookup table or helper.
func referenceCRC(src []byte) uint32 {
	checksum := ^uint32(0)
	for _, value := range src {
		checksum ^= uint32(value)
		for bit := 0; bit < 8; bit++ {
			if checksum&1 != 0 {
				checksum = (checksum >> 1) ^ uint32(0x82F63B78)
			} else {
				checksum >>= 1
			}
		}
	}
	return ^checksum
}
