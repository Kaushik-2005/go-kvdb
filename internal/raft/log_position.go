package raft

import "fmt"

type logPositionKind uint8

const (
	logPositionZero logPositionKind = iota + 1
	logPositionCompacted
	logPositionBoundary
	logPositionEntry
	logPositionBeyondEnd
)

// logPosition contains copied metadata, never borrowed command bytes.
type logPosition struct {
	kind logPositionKind
	term Term
}

// lookupLogPosition classifies an index against independently captured log
// metadata and snapshot boundary.
//
// Missing retained entries, invalid terms and unexpected provider changes are
// invariant failures. Compacted indexes and indexes beyond the end are normal
// classifications.
//
// Index zero remains a virtual sentinel. Callers must not treat it as proof of
// prefix consistency when acceptedBoundary is positive.
//
// This helper performs bounded in-memory lookups and retains no references.
func lookupLogPosition(
	view LogView,
	expected LogMetadata,
	acceptedBoundary LogMetadata,
	index LogIndex,
) (logPosition, error) {
	if nilLogView(view) || !validLogMetadata(expected) ||
		!validLogMetadata(acceptedBoundary) {
		return logPosition{}, fmt.Errorf(
			"%w: invalid log position input", ErrInvariantViolation,
		)
	}

	actualBoundary, err := inspectLogBoundary(view, expected)
	if err != nil {
		return logPosition{}, fmt.Errorf(
			"%w: log position provider: %w",
			ErrInvariantViolation, err,
		)
	}
	if actualBoundary != acceptedBoundary {
		return logPosition{}, fmt.Errorf(
			"%w: snapshot boundary changed", ErrInvariantViolation,
		)
	}

	zeroTerm, found := view.TermAt(0)
	if !found || zeroTerm != 0 {
		return logPosition{}, fmt.Errorf(
			"%w: invalid virtual zero sentinel", ErrInvariantViolation,
		)
	}
	if index == 0 {
		return logPosition{kind: logPositionZero}, nil
	}

	if index < acceptedBoundary.LastIndex {
		if _, found := view.TermAt(index); found {
			return logPosition{}, fmt.Errorf(
				"%w: compacted term remains exposed",
				ErrInvariantViolation,
			)
		}
		if provider, ok := view.(SnapshotLogView); ok {
			if _, found := provider.EntryAt(index); found {
				return logPosition{}, fmt.Errorf(
					"%w: compacted entry remains exposed",
					ErrInvariantViolation,
				)
			}
		}
		return logPosition{kind: logPositionCompacted}, nil
	}
	if index == acceptedBoundary.LastIndex {
		return logPosition{
			kind: logPositionBoundary,
			term: acceptedBoundary.LastTerm,
		}, nil
	}
	if index > expected.LastIndex {
		return logPosition{kind: logPositionBeyondEnd}, nil
	}

	term, found := view.TermAt(index)
	if !found {
		return logPosition{}, fmt.Errorf(
			"%w: missing retained index %d", ErrInvariantViolation, index,
		)
	}
	if term == 0 || term < acceptedBoundary.LastTerm ||
		term > expected.LastTerm {
		return logPosition{}, fmt.Errorf(
			"%w: invalid retained term at index %d",
			ErrInvariantViolation, index,
		)
	}
	if index == expected.LastIndex && term != expected.LastTerm {
		return logPosition{}, fmt.Errorf(
			"%w: final retained term disagrees with metadata",
			ErrInvariantViolation,
		)
	}
	return logPosition{kind: logPositionEntry, term: term}, nil
}

// lookupTerm is the core-owned lookup path. Unlike a provider's current
// boundary, n.boundary cannot silently move underneath an active instance.
func (n *Node) lookupTerm(index LogIndex) (Term, bool, error) {
	position, err := lookupLogPosition(n.log, n.state.Log, n.boundary, index)
	if err != nil {
		return 0, false, err
	}
	switch position.kind {
	case logPositionZero, logPositionBoundary, logPositionEntry:
		return position.term, true, nil
	case logPositionCompacted, logPositionBeyondEnd:
		return 0, false, nil
	default:
		return 0, false, ErrInvariantViolation
	}
}

// verifyConfirmedLog also works during persistence completion, when the
// provider has installed the requested new end but state.Log still names the
// previously confirmed end. Boundary movement is never permitted here.
func (n *Node) verifyConfirmedLog(expected LogMetadata) error {
	if n.state.LogBoundary != n.boundary {
		return ErrInvariantViolation
	}
	position, err := lookupLogPosition(n.log, expected, n.boundary, expected.LastIndex)
	if err != nil {
		return err
	}
	if position.term != expected.LastTerm ||
		(position.kind != logPositionZero && position.kind != logPositionBoundary &&
			position.kind != logPositionEntry) {
		return ErrInvariantViolation
	}
	return nil
}

// inspectConstructionLog validates complete or boundary-backed providers.
// It does not authorize operational activation of a compacted provider.
func inspectConstructionLog(view LogView) (LogMetadata, LogMetadata, error) {
	if nilLogView(view) {
		return LogMetadata{}, LogMetadata{}, fmt.Errorf("%w: nil provider", ErrInvalidLog)
	}
	metadata := view.Metadata()
	boundary, err := inspectLogBoundary(view, metadata)
	if err != nil {
		return LogMetadata{}, LogMetadata{}, err
	}
	position, err := lookupLogPosition(view, metadata, boundary, metadata.LastIndex)
	if err != nil || position.term != metadata.LastTerm {
		return LogMetadata{}, LogMetadata{}, fmt.Errorf("%w: final position: %v", ErrInvalidLog, err)
	}
	return metadata, boundary, nil
}
