package kv

import (
	"encoding/binary"
	"errors"
	"io"
)

const (
	// ResultPrefixSize is the fixed completed-result header length.
	ResultPrefixSize = 8

	resultVersion byte = 1
)

const (
	resultFlagFound byte = 1 << iota
	resultFlagSwapped
	resultFlagDeleted
)

// ErrInvalidResult identifies an invalid completed-result value or encoding.
// It is a local codex error, not a deterministic command rejection.
var ErrInvalidResult = errors.New("kv: invalid completed result")

// Result describes a completed operation.
//
// Codecs borrow Value. Callers must not modify it during a codex call.
type Result struct {
	Operation Operation
	Found     bool
	Swapped   bool
	Deleted   bool
	Value     []byte
}

// ResultEncodedSize validates r and returns its canonical encoded length.
// Failure returns size zero.
func ResultEncodedSize(r Result) (int, error) {
	if err := validateResult(r); err != nil {
		return 0, err
	}

	// Value length is bounded by MaxValueSize before addition.
	size := ResultPrefixSize + len(r.Value)
	if size > MaxResultSize {
		return 0, ErrInvalidResult
	}

	return size, nil
}

// EncodeResult writes r's canonical encoding into dst.
//
// Validation occurs before destination-size checking. Failure writes zero
// bytes and leaves dst unchanged. Success changes only dst[:n].
//
// dst must not overlap r.Value. The function allocates no replacement
// payload buffer and retains no input references.
func EncodeResult(dst []byte, r Result) (int, error) {
	size, err := ResultEncodedSize(r)
	if err != nil {
		return 0, err
	}

	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}

	var flags byte
	if r.Found {
		flags |= resultFlagFound
	}
	if r.Swapped {
		flags |= resultFlagSwapped
	}
	if r.Deleted {
		flags |= resultFlagDeleted
	}

	out := dst[:size]
	out[0] = resultVersion
	out[1] = byte(r.Operation)
	out[2] = flags
	out[3] = 0

	binary.LittleEndian.PutUint32(out[4:8], uint32(len(r.Value)))
	copy(out[ResultPrefixSize:], r.Value)

	return size, nil
}

// DecodeResultView validates src and returns a borrowed result view.
//
// Value aliases src with capacity restricted to its length. It remains valid
// only while src remains unchanged. Other returned fields are copied.
//
// Failure returns a zero Result and ErrInvalidResult.
func DecodeResultView(src []byte) (Result, error) {
	if len(src) < ResultPrefixSize || len(src) > MaxResultSize {
		return Result{}, ErrInvalidResult
	}

	if src[0] != resultVersion || src[3] != 0 {
		return Result{}, ErrInvalidResult
	}

	flags := src[2]
	allowedFlags := resultFlagFound | resultFlagSwapped | resultFlagDeleted
	if flags & ^allowedFlags != 0 {
		return Result{}, ErrInvalidResult
	}

	valueSize := uint64(binary.LittleEndian.Uint32(src[4:8]))
	if valueSize > MaxValueSize {
		return Result{}, ErrInvalidResult
	}

	// The bound above makes addition and subsequent slicing safe.
	if uint64(ResultPrefixSize)+valueSize != uint64(len(src)) {
		return Result{}, ErrInvalidResult
	}

	result := Result{
		Operation: Operation(src[1]),
		Found:     flags&resultFlagFound != 0,
		Swapped:   flags&resultFlagSwapped != 0,
		Deleted:   flags&resultFlagDeleted != 0,
		Value:     src[ResultPrefixSize:len(src):len(src)],
	}

	if err := validateResult(result); err != nil {
		return Result{}, err
	}

	return result, nil
}

func validateResult(r Result) error {
	if len(r.Value) > MaxValueSize {
		return ErrInvalidResult
	}

	switch r.Operation {
	case OpPut:
		if r.Found || r.Swapped || r.Deleted || len(r.Value) != 0 {
			return ErrInvalidResult
		}

	case OpGet:
		if r.Swapped || r.Deleted || (!r.Found && len(r.Value) != 0) {
			return ErrInvalidResult
		}

	case OpDelete:
		if r.Found || r.Swapped || len(r.Value) != 0 {
			return ErrInvalidResult
		}

	case OpCAS:
		if r.Deleted || len(r.Value) != 0 || (r.Swapped && !r.Found) {
			return ErrInvalidResult
		}

	default:
		return ErrInvalidResult
	}

	return nil
}
