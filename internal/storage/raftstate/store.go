package raftstate

import (
	"context"
	"errors"
	"fmt"
	"io"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
)

var (
	// ErrInvalidHistory identifies a record or generation relationship
	// that the store cannot produce.
	ErrInvalidHistory = errors.New("raftstate: invalid history")

	// ErrIdentityMismatch identifies disagreement between record identities.
	ErrIdentityMismatch = errors.New("raftstate: identity mismatch")

	// ErrInvalidTransition identifies a term decrease or illegal vote change.
	ErrInvalidTransition = errors.New("raftstate: invalid transition")

	// ErrGenerationExhausted identifies an unavailable successor generation.
	ErrGenerationExhausted = errors.New("raftstate: generation exhausted")
)

// validateHistoricalRecord adds store invariants to codec validation.
// It does not claim that all preceding generations have been inspected.
func validateHistoricalRecord(v Record) error {
	if err := validateRecord(v); err != nil {
		return errors.Join(ErrInvalidHistory, err)
	}
	if v.Generation == 1 {
		if v.Term != 0 || v.VotedFor != 0 {
			return ErrInvalidHistory
		}
	} else if v.Term == 0 {
		return ErrInvalidHistory
	}
	return nil
}

// prepareSuccessor returns the proposed record and whether replacement is
// required. Identical state succeeds without consuming a generation.
//
// Store.Persist must check its lifecycle before calling this.
func prepareSuccessor(
	current Record,
	term uint64,
	votedFor uint64,
) (Record, bool, error) {
	if err := validateHistoricalRecord(current); err != nil {
		return Record{}, false, err
	}

	if term == current.Term && votedFor == current.VotedFor {
		return current, false, nil
	}

	if term < current.Term ||
		(term == 0 && votedFor != 0) ||
		(term == current.Term && current.VotedFor != 0) {
		return Record{}, false, ErrInvalidTransition
	}

	if current.Generation == ^uint64(0) {
		return Record{}, false, ErrGenerationExhausted
	}

	next := current
	next.Generation++
	next.Term = term
	next.VotedFor = votedFor
	return next, true, nil
}

// validateSuccessor validates two published consecutive generations.
// Identical hard state cannot form a published successor.
func validateSuccessor(previous, next Record) error {
	if err := validateHistoricalRecord(previous); err != nil {
		return err
	}
	if err := validateHistoricalRecord(next); err != nil {
		return err
	}
	if previous.DatabaseID != next.DatabaseID ||
		previous.NodeID != next.NodeID {
		return ErrIdentityMismatch
	}

	expected, changed, err := prepareSuccessor(
		previous, next.Term, next.VotedFor,
	)
	if err != nil {
		return err
	}
	if !changed || expected != next {
		return ErrInvalidHistory
	}
	return nil
}

var (
	// ErrInvalidOptions identifies invalid component configuration.
	ErrInvalidOptions = errors.New("raftstate: invalid options")

	// ErrAlreadyInitialized identifies existing hard-state artifacts.
	ErrAlreadyInitialized = errors.New("raftstate: already initialized")

	// ErrUnexpectedArtifact identifies an unexpected hard-state artifact.
	ErrUnexpectedArtifact = errors.New("raftstate: unexpected artifact")

	// ErrDirectoryEntryLimitExceeded identifies insufficient namespace capacity.
	ErrDirectoryEntryLimitExceeded = errors.New(
		"raftstate: directory entry limit exceeded",
	)

	// ErrRecordChanged identifies disagreement with confirmed persistent state.
	ErrRecordChanged = errors.New("raftstate: confirmed record changed")

	// ErrStoreFailed identifies a permanently unusable store.
	ErrStoreFailed = errors.New("raftstate: store failed")

	// ErrStoreClosed identifies a nil, uninitialized, or closed store.
	ErrStoreClosed = errors.New("raftstate: store closed")

	// ErrStoreInvariant identifies an internal consistency failure.
	ErrStoreInvariant = errors.New("raftstate: store invariant violation")
)

// Options contains expected identities, a namespace limit, and a borrowed
// shared accounting budget. The caller must supply an initialized budget.
type Options struct {
	DatabaseID          [16]byte
	NodeID              uint64
	MaxDirectoryEntries uint64
	Budget              *resource.Budget
}

// PersistError describes the proposed state's recovery uncertainty and
// whether this store remains usable. Err must be nonnil.
//
// MayHavePersisted concerns the proposed published generation, not temporary
// bytes. MayHavePersisted=true with StoreUsable=true is prohibited.
type PersistError struct {
	MayHavePersisted bool
	StoreUsable      bool
	Err              error
}

// Error describes the persistence failure.
func (e *PersistError) Error() string {
	if e == nil {
		return "raftstate: nil persistence error"
	}
	return fmt.Sprintf(
		"raftstate: persist may-have-persisted=%t usable=%t: %v",
		e.MayHavePersisted, e.StoreUsable, e.Err,
	)
}

// Unwrap preserves inspection of the underlying cause.
func (e *PersistError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

type storePhase uint8

const (
	storeReady storePhase = iota + 1
	storeFailed
	storeClosed
)

// Store owns a reusable scratch allocation and confirmed hard-state metadata.
// It borrows exclusive directory ownership and the shared budget.
//
// Store is single-owner, must not be copied, and must not be used concurrently.
// Every operation closes its temporary file handles before returning.
// Close never releases directory ownership or removes artifacts.
type Store struct {
	noCopy storeNoCopy

	directory *filesystem.Directory
	options   Options
	phase     storePhase

	record   Record
	name     string
	identity filesystem.FileIdentity

	scratch     []byte
	reservation *resource.Reservation
	mutations   storeMutations
}

type storeNoCopy struct{}

func (*storeNoCopy) Lock()   {}
func (*storeNoCopy) Unlock() {}

// These hooks cover only the mutation boundary used by this component.
// Read-only verification still uses the concrete directory primitives.
type storeMutations struct {
	create  func(string) (*filesystem.File, error)
	write   func(*filesystem.File, []byte) (int, error)
	publish func(*filesystem.File, string) error
	close   func(*filesystem.File) error
	remove  func(string, filesystem.FileIdentity) error
	sync    func() error
}

func nativeStoreMutations(dir *filesystem.Directory) storeMutations {
	return storeMutations{
		create: dir.CreateExclusive,
		write: func(f *filesystem.File, src []byte) (int, error) {
			return f.WriteAt(src, 0)
		},
		publish: dir.PublishNew,
		close: func(f *filesystem.File) error {
			return f.Close()
		},
		remove: dir.RemoveRegular,
		sync:   dir.Sync,
	}
}

func validateStoreOptions(opts Options) error {
	if opts.DatabaseID == ([16]byte{}) ||
		opts.NodeID == 0 ||
		opts.MaxDirectoryEntries == 0 ||
		opts.MaxDirectoryEntries > uint64(^uint(0)>>1) ||
		opts.Budget == nil {
		return ErrInvalidOptions
	}
	return nil
}

func validStoreMutations(m storeMutations) bool {
	return m.create != nil &&
		m.write != nil &&
		m.publish != nil &&
		m.close != nil &&
		m.remove != nil &&
		m.sync != nil
}

// Initialize creates generation 1 with term zero and no vote.
//
// The caller must own dir exclusively and validate the surrounding database.
// Only this component's namespace is required to be empty. Other names are
// counted but remain the coordinator's validation responsibility.
//
// Scratch is reserved before publication. Cancellation is checked before the
// first mutation. Once creation begins, durability processing is synchronous
// and is not interrupted by context cancellation.
//
// Failure preserves artifacts and releases component-owned resources.
// Directory ownership always remains with the caller.
func Initialize(
	ctx context.Context,
	dir *filesystem.Directory,
	opts Options,
) (*Store, error) {
	return initializeWithMutations(
		ctx, dir, opts, nativeStoreMutations(dir),
	)
}

func initializeWithMutations(
	ctx context.Context,
	dir *filesystem.Directory,
	opts Options,
	mutations storeMutations,
) (_ *Store, resultErr error) {
	if ctx == nil || dir == nil || !validStoreMutations(mutations) {
		return nil, ErrInvalidOptions
	}
	if err := validateStoreOptions(opts); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	names, err := dir.ReadEntries(opts.MaxDirectoryEntries)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		kind, _, err := classifyArtifact(name)
		if err != nil {
			return nil, errors.Join(ErrUnexpectedArtifact, err)
		}
		if kind != artifactUnrelated {
			return nil, ErrAlreadyInitialized
		}
	}
	if err := checkPublicationCapacity(
		uint64(len(names)), opts.MaxDirectoryEntries,
	); err != nil {
		return nil, err
	}

	reservation, err := opts.Budget.Acquire(RecordSize)
	if err != nil {
		return nil, fmt.Errorf("reserve hard-state scratch: %w", err)
	}

	s := &Store{
		directory:   dir,
		options:     opts,
		scratch:     make([]byte, RecordSize),
		reservation: reservation,
		mutations:   mutations,
	}
	transferred := false
	defer func() {
		if !transferred {
			resultErr = errors.Join(resultErr, s.Close())
		}
	}()

	initial := Record{
		DatabaseID: opts.DatabaseID,
		NodeID:     opts.NodeID,
		Generation: 1,
	}
	name, err := generationName(initial.Generation, false)
	if err != nil {
		return nil, errors.Join(ErrStoreInvariant, err)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	identity, _, err := s.publishRecord(initial)
	if err != nil {
		return nil, err
	}

	s.record = initial
	s.name = name
	s.identity = identity
	s.phase = storeReady
	transferred = true
	return s, nil
}

// Current returns the last confirmed durable record by value.
func (s *Store) Current() (Record, error) {
	if err := s.checkReady(); err != nil {
		return Record{}, err
	}
	return s.record, nil
}

// Persist durably replaces term and vote, or returns an identical-state no-op.
//
// Every failure returns a zero Record and a PersistError. Predictable local
// rejection can leave the store usable. Mutation and consistency failures
// permanently fail the store. The Raft driver must report every persistence
// error to the core, even when StoreUsable is true.
func (s *Store) Persist(
	term uint64,
	votedFor uint64,
) (Record, error) {
	if err := s.checkReady(); err != nil {
		return Record{}, &PersistError{Err: err}
	}

	next, changed, err := prepareSuccessor(s.record, term, votedFor)
	if err != nil {
		usable := errors.Is(err, ErrInvalidTransition) ||
			errors.Is(err, ErrGenerationExhausted)
		return s.persistFailure(false, usable, err)
	}
	if !changed {
		return s.record, nil
	}

	entryCount, err := s.verifyCurrent()
	if err != nil {
		return s.persistFailure(false, false, err)
	}
	if err := checkPublicationCapacity(
		entryCount, s.options.MaxDirectoryEntries,
	); err != nil {
		return s.persistFailure(false, true, err)
	}

	nextName, err := generationName(next.Generation, false)
	if err != nil {
		return s.persistFailure(
			false, false, errors.Join(ErrStoreInvariant, err),
		)
	}

	identity, mayHavePersisted, err := s.publishRecord(next)
	if err != nil {
		return s.persistFailure(mayHavePersisted, false, err)
	}

	if err := s.mutations.remove(s.name, s.identity); err != nil {
		return s.persistFailure(
			true, false,
			fmt.Errorf("remove predecessor %q: %w", s.name, err),
		)
	}
	if err := s.mutations.sync(); err != nil {
		return s.persistFailure(
			true, false,
			fmt.Errorf("sync predecessor removal: %w", err),
		)
	}

	s.record = next
	s.name = nextName
	s.identity = identity
	return next, nil
}

func (s *Store) checkReady() error {
	if s == nil || s.phase == 0 || s.phase == storeClosed {
		return ErrStoreClosed
	}
	if s.phase != storeReady {
		return ErrStoreFailed
	}
	return nil
}

func (s *Store) persistFailure(
	mayHavePersisted bool,
	usable bool,
	cause error,
) (Record, error) {
	if cause == nil || (mayHavePersisted && usable) {
		cause = errors.Join(ErrStoreInvariant, cause)
		mayHavePersisted = true
		usable = false
	}
	if !usable {
		s.phase = storeFailed
	}
	return Record{}, &PersistError{
		MayHavePersisted: mayHavePersisted,
		StoreUsable:      usable,
		Err:              cause,
	}
}

// Close releases scratch ownership exactly once. It never closes the borrowed
// directory, synchronizes files, removes artifacts, or repairs failed writes.
func (s *Store) Close() error {
	if s == nil || s.phase == storeClosed {
		return nil
	}
	s.phase = storeClosed
	s.scratch = nil
	s.reservation.Release()
	s.reservation = nil
	s.directory = nil
	s.options = Options{}
	s.record = Record{}
	s.name = ""
	s.identity = filesystem.FileIdentity{}
	s.mutations = storeMutations{}
	return nil
}

func checkPublicationCapacity(entries, limit uint64) error {
	if entries > limit || limit-entries < 2 {
		return ErrDirectoryEntryLimitExceeded
	}
	return nil
}

func generationName(generation uint64, temporary bool) (string, error) {
	var dst [temporaryNameSize]byte
	n, err := formatGenerationName(dst[:], generation, temporary)
	if err != nil {
		return "", err
	}
	return string(dst[:n]), nil
}

// verifyCurrent requires exactly one published hard-state name and no
// temporary artifacts, then checks the predecessor's contents and identity.
func (s *Store) verifyCurrent() (uint64, error) {
	names, err := s.directory.ReadEntries(s.options.MaxDirectoryEntries)
	if err != nil {
		return 0, fmt.Errorf("inspect current namespace: %w", err)
	}

	found := false
	for _, name := range names {
		kind, generation, err := classifyArtifact(name)
		if err != nil {
			return 0, errors.Join(ErrUnexpectedArtifact, err)
		}
		if kind == artifactUnrelated {
			continue
		}
		if kind != artifactPublished || name != s.name ||
			generation != s.record.Generation || found {
			return 0, ErrUnexpectedArtifact
		}
		found = true
	}
	if !found {
		return 0, ErrRecordChanged
	}

	record, info, err := readPublishedRecord(
		s.directory, s.name, s.scratch,
	)
	if err != nil {
		return 0, errors.Join(ErrRecordChanged, err)
	}
	if record != s.record || !info.Identity.Same(s.identity) {
		return 0, ErrRecordChanged
	}
	return uint64(len(names)), nil
}

// readPublishedRecord performs bounded, descriptor-and-name verification.
// It owns and closes only the file it opens. Close failures prevent success.
func readPublishedRecord(
	dir *filesystem.Directory,
	name string,
	scratch []byte,
) (record Record, info filesystem.FileInfo, resultErr error) {
	if len(scratch) != RecordSize {
		return Record{}, filesystem.FileInfo{}, ErrStoreInvariant
	}

	before, err := dir.StatRegular(name)
	if err != nil {
		return Record{}, filesystem.FileInfo{}, err
	}
	if before.Size != RecordSize ||
		!before.Identity.Same(before.Identity) {
		return Record{}, filesystem.FileInfo{}, ErrInvalidHistory
	}

	file, err := dir.OpenRegular(name, filesystem.AccessReadOnly)
	if err != nil {
		return Record{}, filesystem.FileInfo{}, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, file.Close())
		if resultErr != nil {
			record = Record{}
			info = filesystem.FileInfo{}
		}
	}()

	opened, err := file.Info()
	if err != nil {
		return Record{}, filesystem.FileInfo{}, err
	}
	if !sameFileInfo(before, opened) {
		return Record{}, filesystem.FileInfo{}, ErrRecordChanged
	}

	n, err := file.ReadAt(scratch, 0)
	if err != nil {
		return Record{}, filesystem.FileInfo{}, err
	}
	if n != RecordSize {
		return Record{}, filesystem.FileInfo{}, io.ErrUnexpectedEOF
	}

	record, err = DecodeRecord(scratch)
	if err != nil {
		return Record{}, filesystem.FileInfo{}, err
	}
	if err := validateHistoricalRecord(record); err != nil {
		return Record{}, filesystem.FileInfo{}, err
	}
	generation, err := parseGenerationName(name, false)
	if err != nil {
		return Record{}, filesystem.FileInfo{}, err
	}
	if generation != record.Generation {
		return Record{}, filesystem.FileInfo{}, ErrInvalidHistory
	}

	after, err := file.Info()
	if err != nil {
		return Record{}, filesystem.FileInfo{}, err
	}
	named, err := dir.StatRegular(name)
	if err != nil {
		return Record{}, filesystem.FileInfo{}, err
	}
	if !sameFileInfo(before, after) || !sameFileInfo(before, named) {
		return Record{}, filesystem.FileInfo{}, ErrRecordChanged
	}
	return record, after, nil
}

func sameFileInfo(a, b filesystem.FileInfo) bool {
	return a.Size == b.Size && a.Identity.Same(b.Identity)
}

// publishRecord encodes before mutation and retains no open handles.
// It never removes the predecessor or advances confirmed store metadata.
func (s *Store) publishRecord(
	record Record,
) (
	identity filesystem.FileIdentity,
	mayHavePersisted bool,
	resultErr error,
) {
	if len(s.scratch) != RecordSize {
		return identity, false, ErrStoreInvariant
	}
	n, err := EncodeRecord(s.scratch, record)
	if err != nil || n != RecordSize {
		return identity, false, errors.Join(ErrStoreInvariant, err)
	}

	temporaryName, err := generationName(record.Generation, true)
	if err != nil {
		return identity, false, errors.Join(ErrStoreInvariant, err)
	}
	finalName, err := generationName(record.Generation, false)
	if err != nil {
		return identity, false, errors.Join(ErrStoreInvariant, err)
	}

	file, err := s.mutations.create(temporaryName)
	if err != nil {
		if file != nil {
			err = errors.Join(err, s.mutations.close(file))
		}
		return identity, false, err
	}
	if file == nil {
		return identity, false, ErrStoreInvariant
	}
	defer func() {
		if file != nil {
			resultErr = errors.Join(resultErr, s.mutations.close(file))
		}
		if resultErr != nil {
			identity = filesystem.FileIdentity{}
		}
	}()

	initial, err := file.Info()
	if err != nil {
		return identity, false, err
	}
	if initial.Size != 0 ||
		!initial.Identity.Same(initial.Identity) {
		return identity, false, ErrStoreInvariant
	}
	if s.identity.Same(initial.Identity) {
		return identity, false, ErrStoreInvariant
	}
	named, err := s.directory.StatRegular(temporaryName)
	if err != nil {
		return identity, false, err
	}
	if !sameFileInfo(initial, named) {
		return identity, false, ErrRecordChanged
	}

	n, err = s.mutations.write(file, s.scratch)
	if err != nil {
		return identity, false, err
	}
	if n != RecordSize {
		return identity, false, io.ErrShortWrite
	}

	written, err := file.Info()
	if err != nil {
		return identity, false, err
	}
	named, err = s.directory.StatRegular(temporaryName)
	if err != nil {
		return identity, false, err
	}
	if written.Size != RecordSize ||
		!written.Identity.Same(initial.Identity) ||
		!sameFileInfo(written, named) {
		return identity, false, ErrRecordChanged
	}

	// Conservatively classify every publication failure as uncertain.
	mayHavePersisted = true
	if err := s.mutations.publish(file, finalName); err != nil {
		return identity, mayHavePersisted, err
	}

	finalInfo, err := s.directory.StatRegular(finalName)
	if err != nil {
		return identity, mayHavePersisted, err
	}
	opened, err := file.Info()
	if err != nil {
		return identity, mayHavePersisted, err
	}
	if !sameFileInfo(written, finalInfo) ||
		!sameFileInfo(written, opened) {
		return identity, mayHavePersisted, ErrRecordChanged
	}

	// Invalidate our ownership reference before the one close attempt.
	closing := file
	file = nil
	if err := s.mutations.close(closing); err != nil {
		return identity, mayHavePersisted, err
	}

	return written.Identity, mayHavePersisted, nil
}
