package server

import (
	"errors"
	"fmt"
	"io"

	"go-kvdb/internal/kv"
	"go-kvdb/internal/resource"
)

var (
	// ErrResponseClosed identifies an invalidated or unavailable response.
	ErrResponseClosed = errors.New("server: response closed")

	// ErrNoResult identifies a rejected response without completed bytes.
	ErrNoResult = errors.New("server: no completed result")

	// ErrResponseCapacity identifies exhausted response registration.
	ErrResponseCapacity = errors.New("server: response capacity exhausted")
)

// ResponseKind identifies a live response. Zero is invalid.
type ResponseKind uint8

const (
	ResponseCompleted ResponseKind = iota + 1
	ResponseRejected
)

// Response owns an independent completed-result buffer or rejection.
//
// Response must not be copied. Its immutable owner pointer identifies the
// execution mutex protecting all mutable response fields. Shutdown invalidates
// registered responses. Keeping a response does not keep its result usable
// after server shutdown.
type Response struct {
	noCopy serverNoCopy

	owner *Standalone
	slot  int

	kind      ResponseKind
	rejection kv.Rejection
	data      []byte
	lease     *resource.Reservation

	ready  bool
	closed bool
}

// Kind returns zero after closure or invalidation.
func (r *Response) Kind() ResponseKind {
	if r == nil || r.owner == nil {
		return 0
	}
	s := r.owner
	s.executionMu.Lock()
	defer s.executionMu.Unlock()
	if !r.registeredLocked() || !r.ready {
		return 0
	}
	return r.kind
}

// Rejection returns the live deterministic rejection when present.
func (r *Response) Rejection() (kv.Rejection, bool) {
	if r == nil || r.owner == nil {
		return kv.Rejection{}, false
	}
	s := r.owner
	s.executionMu.Lock()
	defer s.executionMu.Unlock()
	if !r.registeredLocked() || !r.ready || r.kind != ResponseRejected {
		return kv.Rejection{}, false
	}
	return r.rejection, true
}

// ResultSize reports the live completed-result size.
func (r *Response) ResultSize() (int, error) {
	if r == nil || r.owner == nil {
		return 0, ErrResponseClosed
	}
	s := r.owner
	s.executionMu.Lock()
	defer s.executionMu.Unlock()
	return r.resultSizeLocked()
}

// CopyResult copies completed bytes without exposing retained storage.
//
// Insufficient destination length returns io.ErrShortBuffer, writes zero
// bytes, and leaves dst unchanged. The unused destination suffix is preserved.
func (r *Response) CopyResult(dst []byte) (int, error) {
	if r == nil || r.owner == nil {
		return 0, ErrResponseClosed
	}
	s := r.owner
	s.executionMu.Lock()
	defer s.executionMu.Unlock()
	size, err := r.resultSizeLocked()
	if err != nil {
		return 0, err
	}
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}
	copy(dst[:size], r.data)
	return size, nil
}

// Close releases payload ownership and registration exactly once.
func (r *Response) Close() {
	if r == nil || r.owner == nil {
		return
	}
	s := r.owner
	s.executionMu.Lock()
	defer s.executionMu.Unlock()
	s.releaseResponseLocked(r)
}

func (r *Response) registeredLocked() bool {
	return r != nil && r.owner != nil && !r.closed &&
		r.slot >= 0 && r.slot < len(r.owner.responses) &&
		r.owner.responses[r.slot] == r
}

func (r *Response) resultSizeLocked() (int, error) {
	if !r.registeredLocked() || !r.ready {
		return 0, ErrResponseClosed
	}
	if r.kind == ResponseRejected {
		return 0, ErrNoResult
	}
	if r.kind != ResponseCompleted {
		return 0, ErrStandaloneInvariant
	}
	return len(r.data), nil
}

// allocateResponseLocked prepares an unpublished response and registration.
//
// Caller owns executionMu. It must release unpublished responses on failure.
// No response-registry growth or payload allocation is needed after this call.
func (s *Standalone) allocateResponseLocked(
	kind ResponseKind,
	rejection kv.Rejection,
	size int,
) (*Response, error) {
	if s == nil || s.budget == nil || s.responses == nil {
		return nil, ErrStandaloneInvariant
	}
	switch kind {
	case ResponseCompleted:
		if rejection.Code != "" || size < kv.ResultPrefixSize ||
			size > kv.ResultPrefixSize+kv.MaxValueSize {
			return nil, ErrStandaloneInvariant
		}
	case ResponseRejected:
		if rejection.Code == "" || size != 0 {
			return nil, ErrStandaloneInvariant
		}
	default:
		return nil, ErrStandaloneInvariant
	}

	slot := -1
	for index, response := range s.responses {
		if response == nil {
			slot = index
			break
		}
	}
	if slot < 0 {
		return nil, ErrResponseCapacity
	}
	var lease *resource.Reservation
	var data []byte
	if size != 0 {
		var err error
		lease, err = s.budget.Acquire(uint64(size))
		if err != nil {
			return nil, err
		}
		data = make([]byte, size)
	}

	response := &Response{
		owner:     s,
		slot:      slot,
		kind:      kind,
		rejection: rejection,
		data:      data,
		lease:     lease,
	}
	s.responses[slot] = response
	return response, nil
}

// publishResponseLocked makes a fully populated response accessible.
// Caller owns executionMu.
func (s *Standalone) publishResponseLocked(response *Response) error {
	if response == nil || response.owner != s ||
		!response.registeredLocked() || response.ready {
		return ErrStandaloneInvariant
	}
	if response.kind == ResponseCompleted {
		if _, err := kv.DecodeResultView(response.data); err != nil {
			return fmt.Errorf("%w: response encoding: %w", ErrStandaloneInvariant, err)
		}
	}
	response.ready = true
	return nil
}

// Caller owns executionMu, or owns the unpublished server exclusively.
// This helper must not acquire executionMu again.
func (s *Standalone) releaseResponseLocked(response *Response) {
	if response == nil || response.owner != s || !response.registeredLocked() {
		return
	}
	lease := response.lease
	response.data = nil
	response.lease = nil
	response.rejection = kv.Rejection{}
	response.ready = false
	response.closed = true
	s.responses[response.slot] = nil
	lease.Release()
}
