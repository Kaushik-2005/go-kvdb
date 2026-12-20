package wal

import (
	"io"
	"strings"
)

const (
	// RaftSegmentNameSize is the canonical published filename length,
	RaftSegmentNameSize = 32

	// RaftTemporaryNameSize is the canonical temporary filename length.
	RaftTemporaryNameSize = 37

	raftSegmentPrefix   = "raftlog-"
	raftSegmentSuffix   = ".wal"
	raftTemporaryPrefix = ".raftlog-"
	raftTemporarySuffix = ".wal.tmp"
)

// FormatRaftSegmentName writes a canonical published segment name.
// Failure writes nothing. Success preserves the unused destination suffix.
// Destination length, not capacity, determines available space.
func FormatRaftSegmentName(dst []byte, number uint64) (int, error) {
	return formatRaftName(dst, number, false)
}

// FormatRaftTemporaryName writes a canonical temporary segment name.
// Failure writes nothing. Success preserves the unused destination suffix.
// A valid name does not authorize creating, promoting or removing a file.
func FormatRaftTemporaryName(dst []byte, number uint64) (int, error) {
	return formatRaftName(dst, number, true)
}

// ParseRaftSegmentName validates an exact published segment filename.
// Failure returns zero. Success established syntax only.
func ParseRaftSegmentName(name string) (uint64, error) {
	return parseRaftName(name, false)
}

// ParseRaftTemporaryName validates an exact temporary segment filename.
// Failure returns zero. Success established syntax only.
func ParseRaftTemporaryName(name string) (uint64, error) {
	return parseRaftName(name, true)
}

func formatRaftName(
	dst []byte,
	number uint64,
	temporary bool,
) (int, error) {
	if number == 0 {
		return 0, ErrInvalidSegmentName
	}

	prefix, suffix := raftSegmentPrefix, raftSegmentSuffix
	size := RaftSegmentNameSize
	if temporary {
		prefix, suffix = raftTemporaryPrefix, raftTemporarySuffix
		size = RaftTemporaryNameSize
	}
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}

	copy(dst[:len(prefix)], prefix)
	start := len(prefix)
	for position := start + 19; position >= start; position-- {
		dst[position] = byte('0' + number%10)
		number /= 10
	}
	copy(dst[start+20:size], suffix)
	return size, nil
}

func parseRaftName(name string, temporary bool) (uint64, error) {
	prefix, suffix := raftSegmentPrefix, raftSegmentSuffix
	size := RaftSegmentNameSize
	if temporary {
		prefix, suffix = raftTemporaryPrefix, raftTemporarySuffix
		size = RaftTemporaryNameSize
	}

	if len(name) != size ||
		!strings.HasPrefix(name, prefix) ||
		!strings.HasSuffix(name, suffix) {
		return 0, ErrInvalidSegmentName
	}

	const maximum = ^uint64(0)
	start := len(prefix)
	var number uint64

	for position := start; position < start+20; position++ {
		character := name[position]
		if character < '0' || character > '9' {
			return 0, ErrInvalidSegmentName
		}

		digit := uint64(character - '0')
		if number > (maximum-digit)/10 {
			return 0, ErrInvalidSegmentName
		}
		number = number*10 + digit
	}

	if number == 0 {
		return 0, ErrInvalidSegmentName
	}
	return number, nil
}
