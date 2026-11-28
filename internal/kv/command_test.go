package kv

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"testing"
)

func TestCommandGoldenEncoding(t *testing.T) {
	command := Command{
		Operation: OpPut,
		SessionID: SessionID{
			1, 2, 3, 4, 5, 6, 7, 8,
			9, 10, 11, 12, 13, 14, 15, 16,
		},
		RequestNumber: 0x0102030405060708,
		Key:           []byte("k"),
		Value:         []byte("v"),
	}

	expected, err := hex.DecodeString(
		"01010000" +
			"0102030405060708090a0b0c0d0e0f10" +
			"0807060504030201" +
			"01000000" +
			"00000000" +
			"01000000" +
			"6b76",
	)
	if err != nil {
		t.Fatal(err)
	}

	actual := encodeCommandForTest(t, command)
	if !bytes.Equal(actual, expected) {
		t.Fatalf("encoding:\n got %x\nwant %x", actual, expected)
	}

	decoded, rejection := DecodeCommandView(expected)
	if rejection.Code != "" {
		t.Fatalf("decode rejected: %s", rejection.Code)
	}
	assertCommandEqual(t, decoded, command)
}

func TestCommandRoundTrips(t *testing.T) {
	putEmpty := commandForTest(OpPut)
	putEmpty.Value = nil

	casEmpty := commandForTest(OpCAS)
	casEmpty.Expected = nil
	casEmpty.Value = nil

	maximumCAS := commandForTest(OpCAS)
	maximumCAS.Key = bytes.Repeat([]byte("k"), MaxKeySize)
	maximumCAS.Expected = bytes.Repeat([]byte("a"), MaxValueSize)
	maximumCAS.Value = bytes.Repeat([]byte("b"), MaxValueSize)

	maximumRequest := commandForTest(OpGet)
	maximumRequest.RequestNumber = ^uint64(0)

	tests := []struct {
		name    string
		command Command
	}{
		{"put", commandForTest(OpPut)},
		{"put empty", putEmpty},
		{"get", commandForTest(OpGet)},
		{"delete", commandForTest(OpDelete)},
		{"cas", commandForTest(OpCAS)},
		{"cas empty", casEmpty},
		{"maximum cas", maximumCAS},
		{"maximum request number", maximumRequest},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			encoded := encodeCommandForTest(t, test.command)
			decoded, rejection := DecodeCommandView(encoded)
			if rejection.Code != "" {
				t.Fatalf("decode rejected: %s", rejection.Code)
			}
			assertCommandEqual(t, decoded, test.command)

			if test.name == "maximum cas" && len(encoded) != 132136 {
				t.Fatalf("maximum CAS size = %d, want 132136", len(encoded))
			}

			if reencoded := encodeCommandForTest(t, decoded); !bytes.Equal(reencoded, encoded) {
				t.Fatal("canonical re-encoding changed the command")
			}
		})
	}
}

func TestCommandRejectsInvalidValues(t *testing.T) {
	tests := []struct {
		name   string
		change func(*Command)
		code   RejectionCode
	}{
		{
			"unknown operation",
			func(c *Command) { c.Operation = 0 },
			CodeInvalidArgument,
		},
		{
			"zero session",
			func(c *Command) { c.SessionID = SessionID{} },
			CodeInvalidArgument,
		},
		{
			"zero request",
			func(c *Command) { c.RequestNumber = 0 },
			CodeInvalidArgument,
		},
		{
			"empty key",
			func(c *Command) { c.Key = nil },
			CodeInvalidArgument,
		},
		{
			"key too large",
			func(c *Command) { c.Key = make([]byte, MaxKeySize+1) },
			CodeInvalidArgument,
		},
		{
			"value too large",
			func(c *Command) { c.Value = make([]byte, MaxValueSize+1) },
			CodeInvalidArgument,
		},
		{
			"expected too large",
			func(c *Command) {
				c.Operation = OpCAS
				c.Expected = make([]byte, MaxValueSize+1)
			},
			CodeInvalidArgument,
		},
		{
			"put expected value",
			func(c *Command) { c.Expected = []byte("unexpected") },
			CodeInvalidArgument,
		},
		{
			"get value",
			func(c *Command) { c.Operation = OpGet },
			CodeInvalidArgument,
		},
		{
			"delete value",
			func(c *Command) { c.Operation = OpDelete },
			CodeInvalidArgument,
		},
		{
			"get expected value",
			func(c *Command) {
				c.Operation = OpGet
				c.Value = nil
				c.Expected = []byte("unexpected")
			},
			CodeInvalidArgument,
		},
		{
			"size takes precedence",
			func(c *Command) {
				c.Operation = 0
				c.Value = make([]byte, MaxCommandSize)
			},
			CodeCommandTooLarge,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			command := commandForTest(OpPut)
			test.change(&command)

			size, rejection := CommandEncodedSize(command)
			if size != 0 || rejection.Code != test.code {
				t.Fatalf("size=%d rejection=%s; want 0, %s",
					size, rejection.Code, test.code)
			}

			destination := bytes.Repeat([]byte{0xa5}, 64)
			before := bytes.Clone(destination)

			n, rejection, err := EncodeCommand(destination, command)
			if n != 0 || rejection.Code != test.code || err != nil {
				t.Fatalf("encode: n=%d rejection=%s err=%v",
					n, rejection.Code, err)
			}
			if !bytes.Equal(destination, before) {
				t.Fatal("rejected encoding changed destination")
			}
		})
	}
}

func TestEncodeCommandDestination(t *testing.T) {
	command := commandForTest(OpCAS)
	expected := encodeCommandForTest(t, command)

	t.Run("short length despite sufficient capacity", func(t *testing.T) {
		backing := bytes.Repeat([]byte{0xa5}, len(expected)+16)
		before := bytes.Clone(backing)
		short := backing[:len(expected)-1]

		n, rejection, err := EncodeCommand(short, command)
		if n != 0 || rejection.Code != "" ||
			!errors.Is(err, io.ErrShortBuffer) {
			t.Fatalf("n=%d rejection=%s err=%v", n, rejection.Code, err)
		}
		if !bytes.Equal(backing, before) {
			t.Fatal("short-buffer failure changed backing storage")
		}
	})

	t.Run("success preserves suffix", func(t *testing.T) {
		destination := bytes.Repeat([]byte{0xa5}, len(expected)+16)
		suffix := bytes.Clone(destination[len(expected):])

		n, rejection, err := EncodeCommand(destination, command)
		if err != nil || rejection.Code != "" || n != len(expected) {
			t.Fatalf("n=%d rejection=%s err=%v", n, rejection.Code, err)
		}
		if !bytes.Equal(destination[:n], expected) {
			t.Fatal("encoded prefix differs")
		}
		if !bytes.Equal(destination[n:], suffix) {
			t.Fatal("encoding changed destination suffix")
		}
	})
}

func TestDecodeCommandRejectsMalformed(t *testing.T) {
	valid := encodeCommandForTest(t, commandForTest(OpCAS))

	mutated := func(change func([]byte)) []byte {
		data := bytes.Clone(valid)
		change(data)
		return data
	}

	tests := []struct {
		name string
		data []byte
		code RejectionCode
	}{
		{"nil", nil, CodeInvalidArgument},
		{"oversized", make([]byte, MaxCommandSize+1), CodeCommandTooLarge},
		{
			"version",
			mutated(func(b []byte) { b[0] = 2 }),
			CodeInvalidArgument,
		},
		{
			"operation",
			mutated(func(b []byte) { b[1] = 0 }),
			CodeInvalidArgument,
		},
		{
			"reserved",
			mutated(func(b []byte) { b[2] = 1 }),
			CodeInvalidArgument,
		},
		{
			"zero session",
			mutated(func(b []byte) { clear(b[4:20]) }),
			CodeInvalidArgument,
		},
		{
			"zero request",
			mutated(func(b []byte) { clear(b[20:28]) }),
			CodeInvalidArgument,
		},
		{
			"huge declared length",
			mutated(func(b []byte) {
				binary.LittleEndian.PutUint32(b[28:32], ^uint32(0))
			}),
			CodeInvalidArgument,
		},
		{
			"unused fields",
			mutated(func(b []byte) { b[1] = byte(OpGet) }),
			CodeInvalidArgument,
		},
		{
			"trailing byte",
			append(bytes.Clone(valid), 0),
			CodeInvalidArgument,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			command, rejection := DecodeCommandView(test.data)
			if rejection.Code != test.code {
				t.Fatalf("rejection=%s, want %s", rejection.Code, test.code)
			}
			assertZeroCommand(t, command)
		})
	}
}

func TestDecodeCommandEveryTruncation(t *testing.T) {
	encoded := encodeCommandForTest(t, commandForTest(OpCAS))

	for length := 0; length < len(encoded); length++ {
		command, rejection := DecodeCommandView(encoded[:length])
		if rejection.Code != CodeInvalidArgument {
			t.Fatalf("length %d: rejection=%s", length, rejection.Code)
		}
		assertZeroCommand(t, command)
	}
}

func TestDecodeCommandBorrowedViews(t *testing.T) {
	encoded := encodeCommandForTest(t, commandForTest(OpCAS))
	command, rejection := DecodeCommandView(encoded)
	if rejection.Code != "" {
		t.Fatalf("decode rejected: %s", rejection.Code)
	}

	for name, field := range map[string][]byte{
		"key":      command.Key,
		"expected": command.Expected,
		"value":    command.Value,
	} {
		if cap(field) != len(field) {
			t.Fatalf("%s: length=%d capacity=%d", name, len(field), cap(field))
		}
	}

	encoded[CommandPrefixSize] = 'X'
	if command.Key[0] != 'X' {
		t.Fatal("key does not borrow source")
	}

	expectedOffset := CommandPrefixSize + len(command.Key)
	command.Expected[0] = 'Z'
	if encoded[expectedOffset] != 'Z' {
		t.Fatal("expected value does not borrow source")
	}

	originalID := command.SessionID
	encoded[4] ^= 0xff
	if command.SessionID != originalID {
		t.Fatal("session ID aliases source instead of being copied")
	}

	before := bytes.Clone(encoded)
	appended := append(command.Key, '!')
	if appended[len(appended)-1] != '!' {
		t.Fatal("append failed")
	}
	if !bytes.Equal(encoded, before) {
		t.Fatal("append through field capacity changed adjacent source bytes")
	}
}

func FuzzDecodeCommandView(f *testing.F) {
	f.Add([]byte{})
	for _, operation := range []Operation{OpPut, OpGet, OpDelete, OpCAS} {
		f.Add(encodeCommandForTest(f, commandForTest(operation)))
	}
	f.Add(make([]byte, MaxCommandSize+1))

	f.Fuzz(func(t *testing.T, data []byte) {
		// Keep each test input bounded, including one oversized boundary.
		if len(data) > MaxCommandSize+1 {
			return
		}

		command, rejection := DecodeCommandView(data)
		if rejection.Code != "" {
			if rejection.Code != CodeInvalidArgument &&
				rejection.Code != CodeCommandTooLarge {
				t.Fatalf("unexpected codec rejection: %s", rejection.Code)
			}
			assertZeroCommand(t, command)
			return
		}

		for _, field := range [][]byte{
			command.Key, command.Expected, command.Value,
		} {
			if cap(field) != len(field) {
				t.Fatal("borrowed field has excess capacity")
			}
		}

		encoded := encodeCommandForTest(t, command)
		if !bytes.Equal(encoded, data) {
			t.Fatal("accepted encoding is not canonical")
		}
	})
}

func commandForTest(operation Operation) Command {
	command := Command{
		Operation:     operation,
		SessionID:     SessionID{1},
		RequestNumber: 1,
		Key:           []byte("key"),
	}

	switch operation {
	case OpPut:
		command.Value = []byte("value")
	case OpCAS:
		command.Expected = []byte("A")
		command.Value = []byte("B")
	}

	return command
}

func encodeCommandForTest(t testing.TB, command Command) []byte {
	t.Helper()

	size, rejection := CommandEncodedSize(command)
	if rejection.Code != "" {
		t.Fatalf("size rejected: %s", rejection.Code)
	}

	encoded := make([]byte, size)
	n, rejection, err := EncodeCommand(encoded, command)
	if err != nil || rejection.Code != "" || n != size {
		t.Fatalf("encode: n=%d size=%d rejection=%s err=%v",
			n, size, rejection.Code, err)
	}

	return encoded
}

func assertCommandEqual(t *testing.T, actual, expected Command) {
	t.Helper()

	if actual.Operation != expected.Operation ||
		actual.SessionID != expected.SessionID ||
		actual.RequestNumber != expected.RequestNumber ||
		!bytes.Equal(actual.Key, expected.Key) ||
		!bytes.Equal(actual.Expected, expected.Expected) ||
		!bytes.Equal(actual.Value, expected.Value) {
		t.Fatal("decoded command differs from input")
	}
}

func assertZeroCommand(t *testing.T, command Command) {
	t.Helper()

	if command.Operation != 0 ||
		command.SessionID != (SessionID{}) ||
		command.RequestNumber != 0 ||
		command.Key != nil ||
		command.Expected != nil ||
		command.Value != nil {
		t.Fatal("failed decode returned a nonzero command")
	}
}
