package kv

import (
	"encoding/binary"
	"io"
)

const (
	// CommandPrefixSize is the fixed command-header length.
	CommandPrefixSize = 40

	commandVersion byte = 1
)

// Operation identifies a KV operation.
type Operation uint8

const (
	// OpPut creates or replaces a value.
	OpPut Operation = 1

	// OpGet reads a value.
	OpGet Operation = 2

	// OpDelete removes a key.
	OpDelete Operation = 3

	// OpCAS compares and replaces an existing value.
	OpCAS Operation = 4
)

// SessionID identifies a client session.
// Its all-zero value is invalid
type SessionID [16]byte

// Command describes a client operation.
//
// Codecs borrow its slices. Caller must not modify them during codec calls.
type Command struct {
	Operation     Operation
	SessionID     SessionID
	RequestNumber uint64
	Key           []byte
	Expected      []byte
	Value         []byte
}

// CommandEncodedSize validates c and returns its canonical encoded length.
//
// Encoded-size rejection precedes other field validation.
// A rejection command returns size zero.
func CommandEncodedSize(c Command) (int, Rejection) {
	size := uint64(CommandPrefixSize)

	for _, field := range [3][]byte{c.Key, c.Expected, c.Value} {
		fieldSize := uint64(len(field))
		if fieldSize > uint64(MaxCommandSize)-size {
			return 0, Rejection{Code: CodeCommandTooLarge}
		}
		size += fieldSize
	}

	if rejection := validateCommandFields(c); rejection.Code != "" {
		return 0, rejection
	}

	// size is bounded by MaxCommandSize before conversion.
	return int(size), Rejection{}
}

// EncodeCommand writes c's canonical encoding into dst.
//
// Validation occurs before destination-size checking. Failures writes zero
// bytes and leaves dst unchanged. Success changes only dst[:n]
//
// dst must not overlap c.Key, c.Expected, or c.Value.
// The function allocates no replacement payload buffer and retains no inputs.
func EncodeCommand(dst []byte, c Command) (int, Rejection, error) {
	size, rejection := CommandEncodedSize(c)
	if rejection.Code != "" {
		return 0, rejection, nil
	}

	if len(dst) < size {
		return 0, Rejection{}, io.ErrShortBuffer
	}

	out := dst[:size]
	out[0] = commandVersion
	out[1] = byte(c.Operation)
	out[2] = 0
	out[3] = 0

	copy(out[4:20], c.SessionID[:])

	binary.LittleEndian.PutUint64(out[20:28], c.RequestNumber)
	binary.LittleEndian.PutUint32(out[28:32], uint32(len(c.Key)))
	binary.LittleEndian.PutUint32(out[32:36], uint32(len(c.Expected)))
	binary.LittleEndian.PutUint32(out[36:40], uint32(len(c.Value)))

	offset := CommandPrefixSize
	offset += copy(out[offset:], c.Key)
	offset += copy(out[offset:], c.Expected)
	copy(out[offset:], c.Value)

	return size, Rejection{}, nil
}

// DecodeCommandView validates src and returns a borrowed command view.
//
// Key, Expected, and Value alias src with capacity restricted to field length.
// They remain valid only while src remains unchanged. SessionID is copied.
//
// Failure returns a zero Command and a deterministic rejection.
func DecodeCommandView(src []byte) (Command, Rejection) {
	if len(src) > MaxCommandSize {
		return Command{}, Rejection{Code: CodeCommandTooLarge}
	}

	if len(src) < CommandPrefixSize {
		return Command{}, Rejection{Code: CodeInvalidArgument}
	}

	if src[0] != commandVersion || src[2] != 0 || src[3] != 0 {
		return Command{}, Rejection{Code: CodeInvalidArgument}
	}

	keySize := uint64(binary.LittleEndian.Uint32(src[28:32]))
	expectedSize := uint64(binary.LittleEndian.Uint32(src[32:36]))
	valueSize := uint64(binary.LittleEndian.Uint32(src[36:40]))

	if keySize == 0 || keySize > MaxKeySize ||
		expectedSize > MaxValueSize || valueSize > MaxValueSize {
		return Command{}, Rejection{Code: CodeInvalidArgument}
	}

	// The individual bounds above make this sum safely representable.
	totalSize := uint64(CommandPrefixSize) + keySize + expectedSize + valueSize
	if totalSize != uint64(len(src)) {
		return Command{}, Rejection{Code: CodeInvalidArgument}
	}

	var command Command
	command.Operation = Operation(src[1])
	copy(command.SessionID[:], src[4:20])
	command.RequestNumber = binary.LittleEndian.Uint64(src[20:28])

	// All lengths are bounded and their sum matches src before conversion.
	keyEnd := CommandPrefixSize + int(keySize)
	expectedEnd := keyEnd + int(expectedSize)
	valueEnd := expectedEnd + int(valueSize)

	command.Key = src[CommandPrefixSize:keyEnd:keyEnd]
	command.Expected = src[keyEnd:expectedEnd:expectedEnd]
	command.Value = src[expectedEnd:valueEnd:valueEnd]

	if rejection := validateCommandFields(command); rejection.Code != "" {
		return Command{}, rejection
	}

	return command, Rejection{}
}

func validateCommandFields(c Command) Rejection {
	if c.SessionID == (SessionID{}) || c.RequestNumber == 0 {
		return Rejection{Code: CodeInvalidArgument}
	}

	if len(c.Key) == 0 || len(c.Key) > MaxKeySize ||
		len(c.Expected) > MaxValueSize || len(c.Value) > MaxValueSize {
		return Rejection{Code: CodeInvalidArgument}
	}

	switch c.Operation {
	case OpPut:
		if len(c.Expected) != 0 {
			return Rejection{Code: CodeInvalidArgument}
		}
	case OpGet, OpDelete:
		if len(c.Expected) != 0 || len(c.Value) != 0 {
			return Rejection{Code: CodeInvalidArgument}
		}
	case OpCAS:
		// Empty expected and replacement values are both valid.
	default:
		return Rejection{Code: CodeInvalidArgument}
	}

	return Rejection{}
}
