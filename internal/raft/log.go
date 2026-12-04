package raft

import (
	"fmt"
	"reflect"
)

// LogView provides immutable, deterministic access to a validated log.
//
// The caller retains ownership and keeps the view unchanged for the node's
// lifetime. Methods must perform bounded in-memory lookups without I/O.
//
// TermAt(0) returns (0, true). Every positive index through Metadata's
// LastIndex exists and has a positive term. Terms are nondecreasing.
// An index beyond LastIndex returns (0, false).
//
// The provider owns and accounts for its backing allocations.
// A nil interface or typed-nil provider is invalid.
type LogView interface {
	Metadata() LogMetadata
	TermAt(index LogIndex) (Term, bool)
}

// validateLogView checks construction-time boundaries without scanning
// the complete log. Success does not prove provider immutability or validate
// every interior entry.
func validateLogView(view LogView) (LogMetadata, error) {
	if nilLogView(view) {
		return LogMetadata{}, fmt.Errorf("%w: nil provider", ErrInvalidLog)
	}

	metadata := view.Metadata()
	if !validLogMetadata(metadata) {
		return LogMetadata{}, fmt.Errorf(
			"%w: inconsistent final index and term", ErrInvalidLog,
		)
	}

	if _, found, err := lookupLogTerm(view, metadata, 0); err != nil || !found {
		return LogMetadata{}, fmt.Errorf(
			"%w: invalid zero boundary", ErrInvalidLog,
		)
	}

	if metadata.LastIndex != 0 {
		if _, found, err := lookupLogTerm(
			view, metadata, metadata.LastIndex,
		); err != nil || !found {
			return LogMetadata{}, fmt.Errorf(
				"%w: invalid final entry", ErrInvalidLog,
			)
		}
	}
	return metadata, nil
}

// lookupLogTerm reads against the metadata captured during construction.
//
// Missing indexes beyond the end are normal. A changed view, missing
// interior entry or invalid term is a provider invariant violation.
//
// The caller must fail the node on an invariant error once this helper is
// integrated into heartbeat processing.
func lookupLogTerm(
	view LogView,
	expected LogMetadata,
	index LogIndex,
) (Term, bool, error) {
	if nilLogView(view) || !validLogMetadata(expected) {
		return 0, false, fmt.Errorf(
			"%w: invalid log lookup input", ErrInvariantViolation,
		)
	}
	if view.Metadata() != expected {
		return 0, false, fmt.Errorf(
			"%w: log metadata changed", ErrInvariantViolation,
		)
	}

	// No arithmetic or conversion to int is needed for this boundary.
	if index > expected.LastIndex {
		return 0, false, nil
	}

	term, found := view.TermAt(index)
	if !found {
		return 0, false, fmt.Errorf(
			"%w: missing log index %d", ErrInvariantViolation, index,
		)
	}

	if index == 0 {
		if term != 0 {
			return 0, false, fmt.Errorf(
				"%w: nonzero term at index zero", ErrInvariantViolation,
			)
		}
		return 0, true, nil
	}

	if term == 0 || term > expected.LastTerm {
		return 0, false, fmt.Errorf(
			"%w: invalid term at log index %d", ErrInvariantViolation, index,
		)
	}
	if index == expected.LastIndex && term != expected.LastTerm {
		return 0, false, fmt.Errorf(
			"%w: final log term disagrees with metadata",
			ErrInvariantViolation,
		)
	}
	return term, true, nil
}

func nilLogView(view LogView) bool {
	if view == nil {
		return true
	}

	value := reflect.ValueOf(view)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface,
		reflect.Map, reflect.Ptr, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}
