package raft

import "fmt"

// SnapshotLogView describes a snapshot boundary and its retained log suffix.
//
// A zero SnapshotBoundary preserves the complete-log contract.
//
// For a nonzero boundary B:
//   - Metadata describes the last retained entry, or B for an empty suffix.
//   - TermAt(B.LastIndex) returns B.LastTerm.
//   - EntryAt(B.LastIndex) returns false: the snapshot is not a command entry.
//   - Positive indexes below B are unavailable.
//   - Entries above B through Metadata().LastIndex are consecutive.
//   - TermAt(0) still returns (0, true), as a virtual sentinel only.
//
// The provider remains single-owner. Changing the boundary requires an
// explicitly coordinated core transition; this interface does not authorize
// compaction, publication or deletion.
type SnapshotLogView interface {
	ReplicationLogView

	SnapshotBoundary() LogMetadata
}

// inspectLogBoundary validates bounded metadata and boundary lookups.
// Provides without SnapshotLogView retain the complete-log contract.
// Success does not validate every retained entry or establish durability.
func inspectLogBoundary(
	view LogView,
	expected LogMetadata,
) (LogMetadata, error) {
	if nilLogView(view) || !validLogMetadata(expected) ||
		view.Metadata() != expected {
		return LogMetadata{}, fmt.Errorf(
			"%w: invalid boundary inspection input", ErrInvalidLog,
		)
	}

	provider, ok := view.(SnapshotLogView)
	if !ok {
		return LogMetadata{}, nil
	}
	boundary := provider.SnapshotBoundary()
	if !validLogMetadata(boundary) ||
		boundary.LastIndex > expected.LastIndex ||
		boundary.LastTerm > expected.LastTerm {
		return LogMetadata{}, fmt.Errorf(
			"%w: inconsistent snapshot boundary", ErrInvalidLog,
		)
	}
	if boundary.LastIndex == 0 {
		return boundary, nil
	}
	if boundary.LastIndex == expected.LastIndex &&
		boundary.LastTerm != expected.LastTerm {
		return LogMetadata{}, fmt.Errorf(
			"%w: empty suffix disagrees with snapshot boundary",
			ErrInvalidLog,
		)
	}

	term, found := provider.TermAt(boundary.LastIndex)
	if !found || term != boundary.LastTerm {
		return LogMetadata{}, fmt.Errorf(
			"%w: snapshot boundary term unavailable or incorrect",
			ErrInvalidLog,
		)
	}
	if _, found := provider.EntryAt(boundary.LastIndex); found {
		return LogMetadata{}, fmt.Errorf(
			"%w: snapshot boundary exposed as a retained entry",
			ErrInvalidLog,
		)
	}
	if boundary.LastIndex > 1 {
		previous := boundary.LastIndex - 1
		if _, found := provider.TermAt(previous); found {
			return LogMetadata{}, fmt.Errorf(
				"%w: compacted term remains exposed", ErrInvalidLog,
			)
		}
		if _, found := provider.EntryAt(previous); found {
			return LogMetadata{}, fmt.Errorf(
				"%w: compacted entry remains exposed", ErrInvalidLog,
			)
		}
	}
	return boundary, nil
}
