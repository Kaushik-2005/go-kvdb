package kv

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"testing"
)

func TestResultGoldenEncodings(t *testing.T) {
	tests := []struct {
		name   string
		result Result
		hex    string
	}{
		{
			"put",
			Result{Operation: OpPut},
			"0101000000000000",
		},
		{
			"get missing",
			Result{Operation: OpGet},
			"0102000000000000",
		},
		{
			"get existing empty",
			Result{Operation: OpGet, Found: true},
			"0102010000000000",
		},
		{
			"get value",
			Result{Operation: OpGet, Found: true, Value: []byte("abc")},
			"0102010003000000616263",
		},
		{
			"delete missing",
			Result{Operation: OpDelete},
			"0103000000000000",
		},
		{
			"delete successful",
			Result{Operation: OpDelete, Deleted: true},
			"0103040000000000",
		},
		{
			"cas missing",
			Result{Operation: OpCAS},
			"0104000000000000",
		},
		{
			"cas mismatch",
			Result{Operation: OpCAS, Found: true},
			"0104010000000000",
		},
		{
			"cas successful",
			Result{Operation: OpCAS, Found: true, Swapped: true},
			"0104030000000000",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			expected, err := hex.DecodeString(test.hex)
			if err != nil {
				t.Fatal(err)
			}

			actual := encodeResultForTest(t, test.result)
			if !bytes.Equal(actual, expected) {
				t.Fatalf("encoding:\n got %x\nwant %x", actual, expected)
			}

			decoded, err := DecodeResultView(expected)
			if err != nil {
				t.Fatal(err)
			}
			assertResultEqual(t, decoded, test.result)
		})
	}
}

func TestResultMaximumValue(t *testing.T) {
	result := Result{
		Operation: OpGet,
		Found:     true,
		Value:     bytes.Repeat([]byte("v"), MaxValueSize),
	}

	encoded := encodeResultForTest(t, result)
	if len(encoded) != 65544 {
		t.Fatalf("maximum result size = %d, want 65544", len(encoded))
	}

	decoded, err := DecodeResultView(encoded)
	if err != nil {
		t.Fatal(err)
	}
	assertResultEqual(t, decoded, result)
}

func TestResultRejectsInvalidValues(t *testing.T) {
	tests := []struct {
		name   string
		result Result
	}{
		{
			"unknown operation",
			Result{},
		},
		{
			"put found",
			Result{Operation: OpPut, Found: true},
		},
		{
			"put value",
			Result{Operation: OpPut, Value: []byte("x")},
		},
		{
			"get swapped",
			Result{Operation: OpGet, Found: true, Swapped: true},
		},
		{
			"get deleted",
			Result{Operation: OpGet, Deleted: true},
		},
		{
			"missing get with value",
			Result{Operation: OpGet, Value: []byte("x")},
		},
		{
			"delete found",
			Result{Operation: OpDelete, Found: true},
		},
		{
			"delete swapped",
			Result{Operation: OpDelete, Swapped: true},
		},
		{
			"delete value",
			Result{Operation: OpDelete, Value: []byte("x")},
		},
		{
			"cas swapped without found",
			Result{Operation: OpCAS, Swapped: true},
		},
		{
			"cas deleted",
			Result{Operation: OpCAS, Deleted: true},
		},
		{
			"cas value",
			Result{Operation: OpCAS, Found: true, Value: []byte("x")},
		},
		{
			"value too large",
			Result{
				Operation: OpGet,
				Found:     true,
				Value:     make([]byte, MaxValueSize+1),
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			size, err := ResultEncodedSize(test.result)
			if size != 0 || !errors.Is(err, ErrInvalidResult) {
				t.Fatalf("size=%d err=%v", size, err)
			}

			destination := bytes.Repeat([]byte{0xa5}, 32)
			before := bytes.Clone(destination)

			n, err := EncodeResult(destination, test.result)
			if n != 0 || !errors.Is(err, ErrInvalidResult) {
				t.Fatalf("encode: n=%d err=%v", n, err)
			}
			if !bytes.Equal(destination, before) {
				t.Fatal("invalid result changed destination")
			}
		})
	}
}

func TestEncodeResultDestination(t *testing.T) {
	result := Result{
		Operation: OpGet,
		Found:     true,
		Value:     []byte("abc"),
	}
	expected := encodeResultForTest(t, result)

	t.Run("short length despite sufficient capacity", func(t *testing.T) {
		backing := bytes.Repeat([]byte{0xa5}, len(expected)+16)
		before := bytes.Clone(backing)
		short := backing[:len(expected)-1]

		n, err := EncodeResult(short, result)
		if n != 0 || !errors.Is(err, io.ErrShortBuffer) {
			t.Fatalf("n=%d err=%v", n, err)
		}
		if !bytes.Equal(backing, before) {
			t.Fatal("short-buffer failure changed backing storage")
		}
	})

	t.Run("success preserves suffix", func(t *testing.T) {
		destination := bytes.Repeat([]byte{0xa5}, len(expected)+16)
		suffix := bytes.Clone(destination[len(expected):])

		n, err := EncodeResult(destination, result)
		if err != nil || n != len(expected) {
			t.Fatalf("n=%d err=%v", n, err)
		}
		if !bytes.Equal(destination[:n], expected) {
			t.Fatal("encoded prefix differs")
		}
		if !bytes.Equal(destination[n:], suffix) {
			t.Fatal("encoding changed destination suffix")
		}
	})

	t.Run("invalid result precedes short buffer", func(t *testing.T) {
		n, err := EncodeResult(nil, Result{Operation: OpCAS, Swapped: true})
		if n != 0 || !errors.Is(err, ErrInvalidResult) {
			t.Fatalf("n=%d err=%v", n, err)
		}
	})
}

func TestDecodeResultOperationFlagMatrix(t *testing.T) {
	// Independent specification of valid flags for empty-value results.
	allowed := map[Operation]map[byte]bool{
		OpPut:    {0x00: true},
		OpGet:    {0x00: true, 0x01: true},
		OpDelete: {0x00: true, 0x04: true},
		OpCAS:    {0x00: true, 0x01: true, 0x03: true},
	}

	for operation := 0; operation < 256; operation++ {
		for flags := 0; flags < 256; flags++ {
			encoded := [ResultPrefixSize]byte{
				1, byte(operation), byte(flags),
			}

			result, err := DecodeResultView(encoded[:])
			wantValid := allowed[Operation(operation)][byte(flags)]

			if wantValid {
				if err != nil {
					t.Fatalf("op=%d flags=%02x rejected: %v",
						operation, flags, err)
				}

				reencoded := encodeResultForTest(t, result)
				if !bytes.Equal(reencoded, encoded[:]) {
					t.Fatalf("op=%d flags=%02x changed on re-encoding",
						operation, flags)
				}
				continue
			}

			if !errors.Is(err, ErrInvalidResult) {
				t.Fatalf("op=%d flags=%02x accepted or wrong error: %v",
					operation, flags, err)
			}
			assertZeroResult(t, result)
		}
	}
}

func TestDecodeResultRejectsMalformed(t *testing.T) {
	valid := encodeResultForTest(t, Result{
		Operation: OpGet,
		Found:     true,
		Value:     []byte("abc"),
	})

	mutated := func(change func([]byte)) []byte {
		data := bytes.Clone(valid)
		change(data)
		return data
	}

	tests := []struct {
		name string
		data []byte
	}{
		{"nil", nil},
		{"oversized", make([]byte, MaxResultSize+1)},
		{
			"version",
			mutated(func(b []byte) { b[0] = 2 }),
		},
		{
			"reserved byte",
			mutated(func(b []byte) { b[3] = 1 }),
		},
		{
			"reserved flag",
			mutated(func(b []byte) { b[2] |= 0x80 }),
		},
		{
			"missing with value",
			mutated(func(b []byte) { b[2] = 0 }),
		},
		{
			"huge declared length",
			mutated(func(b []byte) {
				binary.LittleEndian.PutUint32(b[4:8], ^uint32(0))
			}),
		},
		{
			"wrong declared length",
			mutated(func(b []byte) {
				binary.LittleEndian.PutUint32(b[4:8], 2)
			}),
		},
		{"trailing byte", append(bytes.Clone(valid), 0)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := DecodeResultView(test.data)
			if !errors.Is(err, ErrInvalidResult) {
				t.Fatalf("error=%v, want ErrInvalidResult", err)
			}
			assertZeroResult(t, result)
		})
	}
}

func TestDecodeResultEveryTruncation(t *testing.T) {
	encoded := encodeResultForTest(t, Result{
		Operation: OpGet,
		Found:     true,
		Value:     []byte("abc"),
	})

	for length := 0; length < len(encoded); length++ {
		result, err := DecodeResultView(encoded[:length])
		if !errors.Is(err, ErrInvalidResult) {
			t.Fatalf("length %d: error=%v", length, err)
		}
		assertZeroResult(t, result)
	}
}

func TestDecodeResultBorrowedView(t *testing.T) {
	encoded := encodeResultForTest(t, Result{
		Operation: OpGet,
		Found:     true,
		Value:     []byte("abc"),
	})

	backing := bytes.Repeat([]byte{0xa5}, len(encoded)+16)
	copy(backing, encoded)

	result, err := DecodeResultView(backing[:len(encoded)])
	if err != nil {
		t.Fatal(err)
	}
	if cap(result.Value) != len(result.Value) {
		t.Fatalf("length=%d capacity=%d", len(result.Value), cap(result.Value))
	}

	backing[ResultPrefixSize] = 'X'
	if result.Value[0] != 'X' {
		t.Fatal("value does not borrow source")
	}

	before := bytes.Clone(backing)
	appended := append(result.Value, '!')
	if !bytes.Equal(appended, []byte("Xbc!")) {
		t.Fatalf("appended value=%q", appended)
	}
	if !bytes.Equal(backing, before) {
		t.Fatal("append changed source backing storage")
	}
}

func FuzzDecodeResultView(f *testing.F) {
	f.Add([]byte{})
	f.Add(encodeResultForTest(f, Result{Operation: OpPut}))
	f.Add(encodeResultForTest(f, Result{Operation: OpGet}))
	f.Add(encodeResultForTest(f, Result{
		Operation: OpGet,
		Found:     true,
		Value:     []byte("abc"),
	}))
	f.Add(encodeResultForTest(f, Result{
		Operation: OpCAS,
		Found:     true,
		Swapped:   true,
	}))
	f.Add(make([]byte, MaxResultSize+1))

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > MaxResultSize+1 {
			return
		}

		result, err := DecodeResultView(data)
		if err != nil {
			if !errors.Is(err, ErrInvalidResult) {
				t.Fatalf("unexpected decode error: %v", err)
			}
			assertZeroResult(t, result)
			return
		}

		if cap(result.Value) != len(result.Value) {
			t.Fatal("borrowed value has excess capacity")
		}

		encoded := encodeResultForTest(t, result)
		if !bytes.Equal(encoded, data) {
			t.Fatal("accepted result encoding is not canonical")
		}
	})
}

func encodeResultForTest(t testing.TB, result Result) []byte {
	t.Helper()

	size, err := ResultEncodedSize(result)
	if err != nil {
		t.Fatal(err)
	}

	encoded := make([]byte, size)
	n, err := EncodeResult(encoded, result)
	if err != nil || n != size {
		t.Fatalf("encode: n=%d size=%d err=%v", n, size, err)
	}

	return encoded
}

func assertResultEqual(t *testing.T, actual, expected Result) {
	t.Helper()

	if actual.Operation != expected.Operation ||
		actual.Found != expected.Found ||
		actual.Swapped != expected.Swapped ||
		actual.Deleted != expected.Deleted ||
		!bytes.Equal(actual.Value, expected.Value) {
		t.Fatal("decoded result differs from input")
	}
}

func assertZeroResult(t *testing.T, result Result) {
	t.Helper()

	if result.Operation != 0 ||
		result.Found ||
		result.Swapped ||
		result.Deleted ||
		result.Value != nil {
		t.Fatal("failed decode returned a nonzero result")
	}
}
