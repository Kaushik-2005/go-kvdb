package snapshot

import (
	"errors"
	"io"
	"strings"
)

const (
	snapshotPublishedPrefix = "snapshot-"
	snapshotPublishedSuffix = ".snap"
	snapshotTemporaryPrefix = ".snapshot-"
	snapshotTemporarySuffix = ".snap.tmp"

	snapshotIndexDigits = 20

	snapshotPublishedNameSize = len(snapshotPublishedPrefix) + snapshotIndexDigits + len(snapshotPublishedSuffix)
	snapshotTemporaryNameSize = len(snapshotTemporaryPrefix) + snapshotIndexDigits + len(snapshotTemporarySuffix)
)

// ErrInvalidName identifies a noncanonical snapshot filename.
var ErrInvalidName = errors.New("snapshot: invalid artifact name")

// ParsePublishedName returns the positive last-included index of one exact
// canonical published name. Failure returns zero and ErrInvalidName.
func ParsePublishedName(name string) (uint64, error) {
	return parseSnapshotName(name, false)
}

// ParseTemporaryName returns the positive last-included index of one exact
// canonical temporary name. Failure returns zero and ErrInvalidName.
func ParseTemporaryName(name string) (uint64, error) {
	return parseSnapshotName(name, true)
}

type snapshotArtifactKind uint8

const (
	snapshotArtifactUnrelated snapshotArtifactKind = iota
	snapshotArtifactPublished
	snapshotArtifactTemporary
)

// formatSnapshotName writes a canonical name into caller-owned storage.
// Validation precedes writing. Failure preserves dst; success preserves
// its unused suffix. Destination length, rather than capacity, is required.
func formatSnapshotName(
	dst []byte,
	index uint64,
	temporary bool,
) (int, error) {
	if index == 0 {
		return 0, ErrInvalidName
	}

	prefix := snapshotPublishedPrefix
	suffix := snapshotPublishedSuffix
	size := snapshotPublishedNameSize

	if temporary {
		prefix = snapshotTemporaryPrefix
		suffix = snapshotTemporarySuffix
		size = snapshotTemporaryNameSize
	}

	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}

	copy(dst, prefix)

	start := len(prefix)
	for position := start + snapshotIndexDigits - 1; position >= start; position-- {
		dst[position] = byte('0' + index%10)
		index /= 10
	}

	copy(dst[start+snapshotIndexDigits:size], suffix)
	return size, nil
}

// parseSnapshotName accepts exactly one canonical published or temporary name.
// Every failure returns index zero.
func parseSnapshotName(name string, temporary bool) (uint64, error) {
	prefix := snapshotPublishedPrefix
	suffix := snapshotPublishedSuffix
	size := snapshotPublishedNameSize

	if temporary {
		prefix = snapshotTemporaryPrefix
		suffix = snapshotTemporarySuffix
		size = snapshotTemporaryNameSize
	}

	if len(name) != size ||
		!strings.HasPrefix(name, prefix) ||
		!strings.HasSuffix(name, suffix) {
		return 0, ErrInvalidName
	}

	const maximum = ^uint64(0)

	start := len(prefix)
	var index uint64

	for position := start; position < start+snapshotIndexDigits; position++ {
		character := name[position]
		if character < '0' || character > '9' {
			return 0, ErrInvalidName
		}

		digit := uint64(character - '0')
		if index > (maximum-digit)/10 {
			return 0, ErrInvalidName
		}

		index = index*10 + digit
	}

	if index == 0 {
		return 0, ErrInvalidName
	}

	return index, nil
}

// classifySnapshotArtifact rejects malformed names under the reserved,
// case-sensitive snapshot prefixes. Unrelated directory entries remain
// the coordinator's responsibility.
func classifySnapshotArtifact(
	name string,
) (snapshotArtifactKind, uint64, error) {
	kind := snapshotArtifactUnrelated
	temporary := false

	switch {
	case strings.HasPrefix(name, snapshotTemporaryPrefix):
		kind = snapshotArtifactTemporary
		temporary = true
	case strings.HasPrefix(name, snapshotPublishedPrefix):
		kind = snapshotArtifactPublished
	default:
		return snapshotArtifactUnrelated, 0, nil
	}

	index, err := parseSnapshotName(name, temporary)
	if err != nil {
		return snapshotArtifactUnrelated, 0, err
	}

	return kind, index, nil
}
