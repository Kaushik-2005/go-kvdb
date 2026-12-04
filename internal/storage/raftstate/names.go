package raftstate

import (
	"errors"
	"io"
	"strings"
)

const (
	publishedNameSize = 35
	temporaryNameSize = 40

	publishedPrefix = "hardstate-"
	publishedSuffix = ".meta"
	temporaryPrefix = ".hardstate-"
	temporarySuffix = ".meta.tmp"
)

// ErrInvalidName identifies a non-canonical hard-state artifact name.
var ErrInvalidName = errors.New("raftstate: invalid artifact name")

type artifactKind uint8

const (
	artifactUnrelated artifactKind = iota
	artifactPublished
	artifactTemporary
)

// formatGenerationName validates before writing and preserves the unused
// destination suffix. Destination length, rather than capacity is required.
func formatGenerationName(
	dst []byte,
	generation uint64,
	temporary bool,
) (int, error) {
	if generation == 0 {
		return 0, ErrInvalidName
	}

	prefix, suffix := publishedPrefix, publishedSuffix
	size := publishedNameSize
	if temporary {
		prefix, suffix = temporaryPrefix, temporarySuffix
		size = temporaryNameSize
	}
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}

	copy(dst, prefix)
	start := len(prefix)
	for position := start + 19; position >= start; position-- {
		dst[position] = byte('0' + generation%10)
		generation /= 10
	}
	copy(dst[start+20:size], suffix)
	return size, nil
}

// parseGenerationName accepts one exact canonical name.
func parseGenerationName(
	name string,
	temporary bool,
) (uint64, error) {
	prefix, suffix := publishedPrefix, publishedSuffix
	size := publishedNameSize
	if temporary {
		prefix, suffix = temporaryPrefix, temporarySuffix
		size = temporaryNameSize
	}
	if len(name) != size ||
		!strings.HasPrefix(name, prefix) ||
		!strings.HasSuffix(name, suffix) {
		return 0, ErrInvalidName
	}

	const maximum = ^uint64(0)
	start := len(prefix)
	var generation uint64

	for position := start; position < start+20; position++ {
		character := name[position]
		if character < '0' || character > '9' {
			return 0, ErrInvalidName
		}
		digit := uint64(character - '0')
		if generation > (maximum-digit)/10 {
			return 0, ErrInvalidName
		}
		generation = generation*10 + digit
	}
	if generation == 0 {
		return 0, ErrInvalidName
	}
	return generation, nil
}

// classifyArtifact rejects malformed names within the reserved namespace/
// Unrelated names remain the directory coordinator's responsibility.
func classifyArtifact(
	name string,
) (artifactKind, uint64, error) {
	kind := artifactUnrelated
	temporary := false

	switch {
	case strings.HasPrefix(name, temporaryPrefix):
		kind = artifactTemporary
		temporary = true
	case strings.HasPrefix(name, publishedPrefix):
		kind = artifactPublished
	default:
		return artifactUnrelated, 0, nil
	}

	generation, err := parseGenerationName(name, temporary)
	if err != nil {
		return artifactUnrelated, 0, err
	}
	return kind, generation, nil
}
