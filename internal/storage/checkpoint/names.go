package checkpoint

import (
	"fmt"
	"strconv"
	"strings"
)

func parseDigits(s string) (uint64, error) {
	if len(s) != 20 {
		return 0, ErrInvalidEncoding
	}
	for _, b := range []byte(s) {
		if b < '0' || b > '9' {
			return 0, ErrInvalidEncoding
		}
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil || n == 0 {
		return 0, ErrInvalidEncoding
	}
	return n, nil
}

// Name returns a canonical immutable checkpoint filename.
func Name(generation uint64) (string, error) {
	if generation == 0 {
		return "", ErrInvalidEncoding
	}
	return fmt.Sprintf("checkpoint-%020d.meta", generation), nil
}

// TemporaryName returns the exclusive publication filename.
func TemporaryName(generation uint64) (string, error) {
	n, err := Name(generation)
	if err != nil {
		return "", err
	}
	return "." + n + ".tmp", nil
}

// ParseName accepts only positive, exactly twenty-digit checkpoint names.
func ParseName(name string) (uint64, error) {
	if len(name) != 36 || !strings.HasPrefix(name, "checkpoint-") || !strings.HasSuffix(name, ".meta") {
		return 0, ErrInvalidEncoding
	}
	return parseDigits(name[11:31])
}

// ParseTemporaryName accepts only canonical checkpoint temporary names.
func ParseTemporaryName(name string) (uint64, error) {
	if len(name) != 41 || name[0] != '.' || !strings.HasSuffix(name, ".tmp") {
		return 0, ErrInvalidEncoding
	}
	return ParseName(name[1:37])
}

// JournalName returns a generation-qualified journal segment name.
func JournalName(generation, segment uint64) (string, error) {
	if generation == 0 || segment == 0 {
		return "", ErrInvalidEncoding
	}
	return fmt.Sprintf("raftlog-%020d-%020d.wal", generation, segment), nil
}

// ParseJournalName returns positive generation and segment numbers.
func ParseJournalName(name string) (uint64, uint64, error) {
	if len(name) != 53 || !strings.HasPrefix(name, "raftlog-") || name[28] != '-' || !strings.HasSuffix(name, ".wal") {
		return 0, 0, ErrInvalidEncoding
	}
	generation, err := parseDigits(name[8:28])
	if err != nil {
		return 0, 0, err
	}
	segment, err := parseDigits(name[29:49])
	if err != nil {
		return 0, 0, err
	}
	return generation, segment, nil
}
