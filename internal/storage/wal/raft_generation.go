package wal

import (
	"strings"

	"go-kvdb/internal/storage/checkpoint"
)

func raftScopedName(generation, segment uint64, temporary bool) (string, error) {
	if generation == 0 {
		var name [RaftTemporaryNameSize]byte
		var n int
		var err error
		if temporary {
			n, err = FormatRaftTemporaryName(name[:], segment)
		} else {
			n, err = FormatRaftSegmentName(name[:], segment)
		}
		return string(name[:n]), err
	}
	name, err := checkpoint.JournalName(generation, segment)
	if err != nil {
		return "", err
	}
	if temporary {
		name = "." + name + ".tmp"
	}
	return name, nil
}

func parseRaftScopedName(name string, generation uint64, temporary bool) (uint64, error) {
	if generation == 0 {
		if temporary {
			return ParseRaftTemporaryName(name)
		}
		return ParseRaftSegmentName(name)
	}
	if temporary {
		if !strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".tmp") {
			return 0, ErrInvalidSegmentName
		}
		name = name[1 : len(name)-4]
	}
	g, number, err := checkpoint.ParseJournalName(name)
	if err != nil || g != generation {
		return 0, ErrInvalidSegmentName
	}
	return number, nil
}

func scopedFirstSequence(sequence uint64) uint64 {
	if sequence == 0 {
		return 1
	}
	return sequence
}

func raftArtifactScope(name string) (uint64, bool, error) {
	temporary := strings.HasPrefix(name, ".")
	plain := name
	if temporary {
		if !strings.HasSuffix(name, ".tmp") {
			return 0, temporary, ErrInvalidSegmentName
		}
		plain = name[1 : len(name)-4]
	}
	if _, err := ParseRaftSegmentName(plain); err == nil {
		return 0, temporary, nil
	}
	generation, _, err := checkpoint.ParseJournalName(plain)
	if err != nil {
		return 0, temporary, ErrInvalidSegmentName
	}
	return generation, temporary, nil
}

// RaftJournalPosition contains confirmed scalar counters, not replay authority.
type RaftJournalPosition struct {
	Generation    uint64
	FirstSequence uint64
	LastSequence  uint64
	BaseIndex     uint64
	BaseTerm      uint64
}

// Position returns confirmed counters without exposing mutable writer tables.
func (l *RaftLog) Position() (RaftJournalPosition, error) {
	if l == nil || l.closed || l.buffers == nil {
		return RaftJournalPosition{}, ErrLogClosed
	}
	if l.failed {
		return RaftJournalPosition{}, ErrLogFailed
	}
	return RaftJournalPosition{Generation: l.generation, FirstSequence: l.firstSequence, LastSequence: l.lastSequence, BaseIndex: l.baseIndex, BaseTerm: l.baseTerm}, nil
}
