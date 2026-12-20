package server

import (
	"go-kvdb/internal/raft"
	"go-kvdb/internal/resource"
)

// ownedRaftAppendEntries owns an independent request descriptor and command.
// Transfer its pointer rather than copying it. Methods are not concurrent-safe.
type ownedRaftAppendEntries struct {
	noCopy serverNoCopy

	request     raft.AppendEntries
	reservation *resource.Reservation
}

// copyRaftAppendEntries copies data retained across an asynchronous boundary.
// The caller supplies an initialized budget and keeps the source unchanged
// until this function returns.
//
// This validates command representation only. Consensus validation belongs
// to the core. Empty requests and no-ops require no command reservation.
func copyRaftAppendEntries(
	request raft.AppendEntries,
	budget *resource.Budget,
) (*ownedRaftAppendEntries, error) {
	if budget == nil {
		return nil, resource.ErrInvalidLimits
	}

	if request.Entry == nil {
		return &ownedRaftAppendEntries{request: request}, nil
	}

	entry := *request.Entry
	switch entry.Kind {
	case raft.EntryCommand:
		if len(entry.Command) == 0 ||
			len(entry.Command) > raft.MaxEntryCommandSize {
			return nil, raft.ErrInvalidEvent
		}
	case raft.EntryNoop:
		if len(entry.Command) != 0 {
			return nil, raft.ErrInvalidEvent
		}
	default:
		return nil, raft.ErrInvalidEvent
	}

	var reservation *resource.Reservation
	if len(entry.Command) != 0 {
		var err error
		reservation, err = budget.Acquire(uint64(len(entry.Command)))
		if err != nil {
			return nil, err
		}

		command := make([]byte, len(entry.Command))
		copy(command, entry.Command)
		entry.Command = command[:len(command):len(command)]
	} else {
		entry.Command = nil
	}

	request.Entry = &entry
	return &ownedRaftAppendEntries{
		request:     request,
		reservation: reservation,
	}, nil
}

// Close ends ownership. Previously borrowed request views become invalid.
// It does not revoke slices already returned to consumers.
func (o *ownedRaftAppendEntries) Close() {
	if o == nil {
		return
	}

	if o.request.Entry != nil {
		o.request.Entry.Command = nil
	}
	o.request = raft.AppendEntries{}
	o.reservation.Release()
	o.reservation = nil
}
