package raft

import (
	"fmt"
	"reflect"
)

// LogView provides deterministic access to a validated, confirmed log.
//
// The caller retains ownership and serializes access with the node. Methods
// must perform bounded in-memory lookups without I/O.
//
// The view must remain unchanged except when installing the exact log mutation
// requested by an outstanding persistence effect. Installation is permitted
// only after successful durability, immediately before delivering the matching
// success completion. No ordinary event or concurrent lookup may run between
// installation and completion. Hard-state-only persistence leaves it unchanged.
//
// TermAt(0) returns (0, true). Every positive index through Metadata's
// LastIndex exists and has a positive term. Terms are non-decreasing.
// An index beyond LastIndex returns (0, false).
//
// The provider owns and accounts for its backing allocations.
// A nil interface or typed-nil provider is invalid.
type LogView interface {
	Metadata() LogMetadata
	TermAt(index LogIndex) (Term, bool)
}

// ReplicationLogView provides confirmed entries to the deterministic core.
//
// Methods perform bounded in-memory lookups without I/O or allocation.
// The provider owns and accounts for all retained backing storage.
//
// EntryAt returns false for index zero or an index beyond the log.
// Every positive index through Metadata().LastIndex must exist.
// Returned entries must agree with TermAt.
//
// Command bytes are read-only borrowed views with capacity equal to length.
// The core must not retain them across Step calls. Asynchronous consumers
// must obtain independently owned storage before retaining command bytes.
type ReplicationLogView interface {
	LogView

	EntryAt(index LogIndex) (Entry, bool)
}

// validateLogView checks construction-time boundaries without scanning
// the complete log. Success does not prove provider lifecycle compliance or validate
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

	boundary, err := inspectLogBoundary(view, metadata)
	if err != nil {
		return LogMetadata{}, err
	}
	if boundary.LastIndex != 0 {
		return LogMetadata{}, fmt.Errorf(
			"%w: compacted log activation is not supported yet",
			ErrInvalidLog,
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

// EntryKind identifies a logical log entry.
type EntryKind uint8

const (
	// EntryCommand carries an opaque state-machine command.
	EntryCommand EntryKind = iota + 1

	// EntryNoop carries no command.
	EntryNoop
)

// Entry describes one logical Raft log entry.
// Command ownership is defined by the containing interface.
type Entry struct {
	Index   LogIndex
	Term    Term
	Kind    EntryKind
	Command []byte
}

// LogMutation replaces the log suffix beginning at From.
//
// Entries must be nonempty, begin at From, and have consecutive indexes.
// The prefix before From remains unchanged. The resulting log ends at
// the last supplied entry. A committed entry must never be replaced.
type LogMutation struct {
	From    LogIndex
	Entries []Entry
}

// MaxEntryCommandSize bounds opaque command bytes in a Raft entry.
// It matches the existing standalone command-envelope limit.
const MaxEntryCommandSize = 135168

// MaxMutationEntries bounds one persistence mutation.
// Initial replication processes one entry at a time.
const MaxMutationEntries = 1

// validateEntry checks representation, not command semantics
func validateEntry(entry Entry, currentTerm Term) error {
	if currentTerm == 0 || entry.Index == 0 ||
		entry.Term == 0 || entry.Term > currentTerm {
		return fmt.Errorf(
			"%w: invalid entry index or term", ErrInvalidEvent,
		)
	}

	switch entry.Kind {
	case EntryCommand:
		if len(entry.Command) == 0 ||
			len(entry.Command) > MaxEntryCommandSize {
			return fmt.Errorf(
				"%w: invalid command entry size",
				ErrInvalidEvent,
			)
		}

	case EntryNoop:
		if len(entry.Command) != 0 {
			return fmt.Errorf(
				"%w: no-op entry contains command bytes",
				ErrInvalidEvent,
			)
		}

	default:
		return fmt.Errorf(
			"%w: unknown entry kind", ErrInvalidEvent,
		)
	}

	return nil
}

// ValidateLogMutation checks a proposed suffix replacement against the
// confirmed log. Success returns the resulting log metadata.
//
// committed and expected are trusted local bookkeeping. Invalid local
// bookkeeping or replacement of committed history is an invariant failure.
//
// This helper does not decide whether an incoming entry conflicts with an
// existing entry. Transition processing must establish that first. Matching
// entries must not cause needless suffix replacement.
//
// The function borrows all inputs for the call and retains no references.
func ValidateLogMutation(
	view LogView,
	expected LogMetadata,
	committed LogIndex,
	currentTerm Term,
	mutation LogMutation,
) (LogMetadata, error) {
	boundary, boundaryErr := inspectLogBoundary(view, expected)
	if boundaryErr != nil {
		return LogMetadata{}, fmt.Errorf(
			"%w: invalid mutation boundary: %w", ErrInvariantViolation, boundaryErr,
		)
	}
	if committed < boundary.LastIndex {
		return LogMetadata{}, fmt.Errorf("%w: commitment below snapshot boundary", ErrInvariantViolation)
	}
	if !validLogMetadata(expected) ||
		expected.LastTerm > currentTerm ||
		committed > expected.LastIndex {
		return LogMetadata{}, fmt.Errorf(
			"%w: inconsistent confirmed log state",
			ErrInvariantViolation,
		)
	}

	if mutation.From == 0 ||
		len(mutation.Entries) == 0 ||
		len(mutation.Entries) > MaxMutationEntries {
		return LogMetadata{}, fmt.Errorf(
			"%w: invalid log mutation bounds", ErrInvalidEvent,
		)
	}

	if mutation.From <= committed {
		return LogMetadata{}, fmt.Errorf(
			"%w: replacement begins at committed index: %d",
			ErrInvariantViolation, mutation.From,
		)
	}

	// From is positive. Subtraction avoids overflowing LastIndex + 1
	// when the confirmed log already ends at the maximum index.
	prefixIndex := mutation.From - 1
	if prefixIndex > expected.LastIndex {
		return LogMetadata{}, fmt.Errorf(
			"%w: mutation leaves a log gap", ErrInvalidEvent,
		)
	}

	prefixTerm, found, err := lookupLogTerm(
		view, expected, prefixIndex,
	)
	if err != nil {
		return LogMetadata{}, err
	}
	if !found {
		return LogMetadata{}, fmt.Errorf(
			"%w: missing mutation prefix",
			ErrInvariantViolation,
		)
	}

	entry := mutation.Entries[0]
	if err := validateEntry(entry, currentTerm); err != nil {
		return LogMetadata{}, err
	}
	if entry.Index != mutation.From {
		return LogMetadata{}, fmt.Errorf(
			"%w: entry index differs from mutation start",
			ErrInvalidEvent,
		)
	}
	if entry.Term < prefixTerm {
		return LogMetadata{}, fmt.Errorf(
			"%w: entry term precedes retained prefix term",
			ErrInvalidEvent,
		)
	}

	return LogMetadata{
		LastIndex: entry.Index,
		LastTerm:  entry.Term,
	}, nil
}
