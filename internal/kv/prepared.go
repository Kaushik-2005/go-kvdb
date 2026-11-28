package kv

import "io"

// DecisionKind identifies the original evaluation outcome.
type DecisionKind uint8

const (
	// DecisionRejected has a deterministic rejection and no completed result.
	DecisionRejected DecisionKind = iota + 1

	// DecisionDuplicate contains an independently owned original result.
	DecisionDuplicate

	// DecisionPrepared contains an operation awaiting application.
	DecisionPrepared
)

// Decision owns evaluation output and its independent response buffer.
//
// Decision is single-owner and must not be copied.
type Decision struct {
	noCopy kvNoCopy

	kind      DecisionKind
	rejection Rejection
	prepared  *Prepared
	response  ownedBytes
	ready     bool
	closed    bool
}

// Kind returns the original outcome, or zero for an uninitialized decision.
func (d *Decision) Kind() DecisionKind {
	if d == nil {
		return 0
	}
	return d.kind
}

// Rejection returns a live deterministic rejection when present.
func (d *Decision) Rejection() (Rejection, bool) {
	if d == nil || d.closed || d.kind != DecisionRejected {
		return Rejection{}, false
	}
	return d.rejection, true
}

// Prepared returns the live applicable plan when present.
func (d *Decision) Prepared() (*Prepared, bool) {
	if d == nil || d.closed || d.kind != DecisionPrepared ||
		!d.prepared.live() {
		return nil, false
	}
	return d.prepared, true
}

// ResultSize returns the canonical result size.
//
// A live unapplied plan exposes its size but not its result bytes.
func (d *Decision) ResultSize() (int, error) {
	if d == nil || d.closed {
		return 0, ErrInvalidDecision
	}

	switch d.kind {
	case DecisionRejected:
		return 0, ErrNoResult

	case DecisionDuplicate:
		if !d.ready {
			return 0, ErrInvalidDecision
		}

	case DecisionPrepared:
		if d.prepared == nil {
			return 0, ErrInvalidDecision
		}
		switch d.prepared.status {
		case preparedLive:
			if !d.prepared.live() {
				return 0, ErrInvalidDecision
			}
		case preparedApplied:
			if !d.ready {
				return 0, ErrInvalidDecision
			}
		default:
			return 0, ErrInvalidDecision
		}

	default:
		return 0, ErrInvalidDecision
	}

	if len(d.response.data) < ResultPrefixSize {
		return 0, ErrInvalidDecision
	}
	return len(d.response.data), nil
}

// CopyResult copies a ready result without exposing retained storage.
//
// Failure writes zero bytes and leaves dst unchanged.
func (d *Decision) CopyResult(dst []byte) (int, error) {
	size, err := d.ResultSize()
	if err != nil {
		return 0, err
	}
	if !d.ready {
		return 0, ErrResultNotReady
	}
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}

	copy(dst[:size], d.response.data)
	return size, nil
}

// Close discards unapplied work and releases the decision response.
//
// Closing an applied decision does not undo state. Repeated close is harmless.
func (d *Decision) Close() {
	if d == nil || d.closed {
		return
	}

	d.prepared.Discard()
	d.response.release()
	d.prepared = nil
	d.ready = false
	d.closed = true
}

type preparedStatus uint8

const (
	preparedLive preparedStatus = iota + 1
	preparedApplied
	preparedDiscarded
)

// Prepared owns one immutable transition awaiting application.
//
// Prepared is single-owner, belongs to one State, and must not be copied.
type Prepared struct {
	noCopy kvNoCopy

	owner            *State
	decision         *Decision
	expectedRevision uint64
	status           preparedStatus

	sessionID   SessionID
	nextSession *sessionRecord

	mutation    mutationKind
	entry       *stateEntry
	created     *stateEntry
	replacement ownedBytes
	nextBytes   uint64
}

func (p *Prepared) live() bool {
	return p != nil && p.status == preparedLive &&
		p.owner.valid() && p.owner.pending == p &&
		p.owner.revision == p.expectedRevision
}

// CommandSize returns the owned canonical command size while the plan is live.
func (p *Prepared) CommandSize() (int, error) {
	if !p.live() || p.nextSession == nil {
		return 0, ErrInvalidPrepared
	}
	return len(p.nextSession.command.data), nil
}

// CopyCommand copies the live canonical command into caller-owned storage.
//
// Failure writes zero bytes and leaves dst unchanged.
func (p *Prepared) CopyCommand(dst []byte) (int, error) {
	size, err := p.CommandSize()
	if err != nil {
		return 0, err
	}
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}

	copy(dst[:size], p.nextSession.command.data)
	return size, nil
}

// Discard releases untransferred ownership and the associated unready response.
//
// It clears the state's outstanding-plan reference. Repeated discard and
// discard after successful application are harmless.
func (p *Prepared) Discard() {
	if p == nil || p.status != preparedLive {
		return
	}

	p.status = preparedDiscarded

	if p.owner != nil && p.owner.pending == p {
		p.owner.pending = nil
	}

	p.nextSession.release()
	p.nextSession = nil
	p.created.release()
	p.created = nil
	p.replacement.release()

	if p.decision != nil {
		p.decision.response.release()
		p.decision.ready = false
	}

	p.decision = nil
	p.owner = nil
	p.entry = nil
}
