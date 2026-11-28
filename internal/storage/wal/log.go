package wal

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"

	"go-kvdb/internal/storage/filesystem"
)

// Log owns its active file and encoding buffers, but borrows directory ownership.
//
// Log in single-owner and must not be copied.
type Log struct {
	noCopy writerNoCopy

	directory *filesystem.Directory
	access    writerAccess
	options   WriterOptions
	buffers   *writerBuffers

	active         writerFile
	databaseID     [16]byte
	activeName     string
	activeNumber   uint64
	activeIdentity filesystem.FileIdentity
	activeSize     uint64
	activeCommands uint64

	segmentCount     uint64
	walBytes         uint64
	directoryEntries uint64
	lastIndex        uint64
	indexExhausted   bool
	closed           bool

	prepared *appendPlan
	failed   bool

	rotationFile writerFile
	predecessor  writerFile
}

// OpenStandaloneWriter reserves resources and opens a completed handoff.
//
// Callers that must reserve resources before publication or repairs should
// instead use PrepareStandaloneWriter followed by WriterPreparation.Open.
//
// This function does not repair, replay, synchronize, append, or rotate.
func OpenStandaloneWriter(
	dir *filesystem.Directory,
	state WriterState,
	opts WriterOptions,
) (*Log, error) {
	preparation, err := PrepareStandaloneWriter(opts)
	if err != nil {
		return nil, err
	}
	defer preparation.Close()

	return preparation.Open(dir, state)
}

// Close closes writer-owned files and releases buffer ownership.
//
// It does not synchronize, rotate, remove files, or release directory ownership.
// Repeated close, nil receivers, and zero values are harmless.
func (l *Log) Close() error {
	if l == nil || l.closed {
		return nil
	}
	l.closed = true
	l.clearPreparedAppend()

	owned := []struct {
		label string
		file  writerFile
	}{
		{"rotation WAL", l.rotationFile},
		{"predecessor WAL", l.predecessor},
		{"active WAL", l.active},
	}
	l.rotationFile = nil
	l.predecessor = nil
	l.active = nil

	var result error
	for _, entry := range owned {
		if entry.file == nil {
			continue
		}
		if err := entry.file.Close(); err != nil {
			result = errors.Join(
				result, fmt.Errorf("close %s: %w", entry.label, err),
			)
		}
	}

	l.buffers.release()
	l.buffers = nil
	l.directory = nil
	l.access = writerAccess{}
	l.options = WriterOptions{}

	return result
}

// writerFile supplies operations used by the standalone writer.
type writerFile interface {
	ReadAt([]byte, int64) (int, error)
	WriteAt([]byte, int64) (int, error)
	Info() (filesystem.FileInfo, error)
	Sync() error
	Close() error

	nativeFile() *filesystem.File
}

type nativeWriterFile struct {
	*filesystem.File
}

func (file *nativeWriterFile) nativeFile() *filesystem.File {
	if file == nil {
		return nil
	}
	return file.File
}

type writerAccess struct {
	list    func(uint64) ([]string, error)
	stat    func(string) (filesystem.FileInfo, error)
	open    func(string) (writerFile, error)
	create  func(string) (writerFile, error)
	publish func(writerFile, string) error
	random  func([]byte) (int, error)
}

func writerDirectoryAccess(dir *filesystem.Directory) writerAccess {
	return writerAccess{
		list: dir.ReadEntries,
		stat: dir.StatRegular,
		open: func(name string) (writerFile, error) {
			file, err := dir.OpenRegular(name, filesystem.AccessReadWrite)
			if file == nil {
				return nil, err
			}
			return &nativeWriterFile{File: file}, err
		},
		create: func(name string) (writerFile, error) {
			file, err := dir.CreateExclusive(name)
			if file == nil {
				return nil, err
			}
			return &nativeWriterFile{File: file}, err
		},
		publish: func(temp writerFile, finalName string) error {
			if temp == nil {
				return ErrWriterInvariant
			}
			return dir.PublishNew(temp.nativeFile(), finalName)
		},
		random: rand.Read,
	}
}

func (p *WriterPreparation) open(
	dir *filesystem.Directory,
	state WriterState,
	access writerAccess,
) (log *Log, err error) {
	if p == nil || p.ended || p.buffers == nil {
		return nil, ErrWriterInvariant
	}

	options, buffers := p.options, p.buffers
	p.ended = true
	p.options = WriterOptions{}
	p.buffers = nil

	defer func() {
		if log == nil {
			buffers.release()
		}
	}()

	if dir == nil {
		return nil, ErrInvalidWriterState
	}
	if access.list == nil || access.stat == nil || access.open == nil {
		return nil, ErrWriterInvariant
	}

	return openPreparedWriter(dir, state, options, buffers, access)
}

func openPreparedWriter(
	dir *filesystem.Directory,
	state WriterState,
	opts WriterOptions,
	buffers *writerBuffers,
	access writerAccess,
) (log *Log, err error) {
	activeInfo, totalBytes, err := validateWriterState(state, opts)
	if err != nil {
		return nil, err
	}
	if err := validateWriterNamespace(access, state, opts); err != nil {
		return nil, err
	}

	for _, segment := range state.Segments {
		current, err := access.stat(segment.Name)
		if err != nil {
			return nil, fmt.Errorf(
				"%w: inspect segment %q: %w",
				ErrInvalidWriterState, segment.Name, err,
			)
		}
		if current.Size != segment.ValidatedEnd ||
			!current.Identity.Same(segment.Identity) {
			return nil, fmt.Errorf(
				"verify segment %q: %w", segment.Name, ErrSegmentChanged,
			)
		}
	}

	active, openErr := access.open(activeInfo.Name)
	if active != nil {
		defer func() {
			if log == nil {
				if closeErr := active.Close(); closeErr != nil {
					err = errors.Join(
						err,
						fmt.Errorf("close unsuccessful writer open: %w", closeErr),
					)
				}
			}
		}()
	}
	if openErr != nil {
		return nil, openErr
	}
	if active == nil {
		return nil, ErrWriterInvariant
	}

	if err := verifyWriterActive(access, active, activeInfo); err != nil {
		return nil, err
	}

	// Reuse the bounded prefix decoder. It interprets storage bytes only.
	descriptor, err := readScanPrefix(
		context.Background(), active, activeInfo.ValidatedEnd,
		buffers.record, state.DatabaseID,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"%w: active segment prefix: %w", ErrInvalidWriterState, err,
		)
	}
	if descriptor.SegmentNumber != activeInfo.Number ||
		descriptor.FirstCommandIndex != activeInfo.FirstCommandIndex {
		return nil, ErrInvalidWriterState
	}

	if err := verifyWriterActive(access, active, activeInfo); err != nil {
		return nil, err
	}
	if err := validateWriterNamespace(access, state, opts); err != nil {
		return nil, err
	}

	return &Log{
		directory:        dir,
		access:           access,
		options:          opts,
		buffers:          buffers,
		active:           active,
		databaseID:       state.DatabaseID,
		activeName:       activeInfo.Name,
		activeNumber:     activeInfo.Number,
		activeIdentity:   activeInfo.Identity,
		activeSize:       uint64(activeInfo.ValidatedEnd),
		activeCommands:   activeInfo.CommandCount,
		segmentCount:     uint64(len(state.Segments)),
		walBytes:         totalBytes,
		directoryEntries: state.DirectoryEntries,
		lastIndex:        state.LastIndex,
		indexExhausted:   state.LastIndex == ^uint64(0),
	}, nil
}

func validateWriterState(
	state WriterState,
	opts WriterOptions,
) (SegmentInfo, uint64, error) {
	if state.DatabaseID == ([16]byte{}) || len(state.Segments) == 0 {
		return SegmentInfo{}, 0, ErrInvalidWriterState
	}
	if uint64(len(state.Segments)) > opts.MaxSegments {
		return SegmentInfo{}, 0, ErrSegmentLimitExceeded
	}
	if state.DirectoryEntries != uint64(len(state.Segments))+3 {
		return SegmentInfo{}, 0, ErrInvalidWriterState
	}
	if state.DirectoryEntries > opts.MaxDirectoryEntries {
		return SegmentInfo{}, 0, ErrDirectoryEntryLimitExceeded
	}

	seen := make(map[filesystem.FileIdentity]bool, len(state.Segments))
	nextIndex := uint64(1)
	var lastIndex, totalBytes uint64
	exhausted := false

	for position, segment := range state.Segments {
		number, err := ParseSegmentName(segment.Name)
		if err != nil {
			return SegmentInfo{}, 0, fmt.Errorf(
				"%w: %w", ErrInvalidWriterState, err,
			)
		}
		if segment.Number != uint64(position)+1 || number != segment.Number ||
			!segment.Identity.Same(segment.Identity) ||
			seen[segment.Identity] ||
			segment.ValidatedEnd < SegmentPrefixSize ||
			segment.ObservedSize < segment.ValidatedEnd ||
			exhausted || segment.FirstCommandIndex != nextIndex {
			return SegmentInfo{}, 0, ErrInvalidWriterState
		}
		seen[segment.Identity] = true

		if segment.CommandCount == 0 {
			if position != len(state.Segments)-1 ||
				segment.LastCommandIndex != 0 ||
				segment.ValidatedEnd != SegmentPrefixSize {
				return SegmentInfo{}, 0, ErrInvalidWriterState
			}
		} else {
			if segment.LastCommandIndex < segment.FirstCommandIndex {
				return SegmentInfo{}, 0, ErrInvalidWriterState
			}

			// FirstCommandIndex is positive, so difference+1 cannot wrap.
			count := segment.LastCommandIndex - segment.FirstCommandIndex + 1
			commandBytes := uint64(segment.ValidatedEnd - SegmentPrefixSize)
			if segment.CommandCount != count ||
				segment.CommandCount > commandBytes/MinCommandRecordSize {
				return SegmentInfo{}, 0, ErrInvalidWriterState
			}

			// Compute the minimum possible record count without multiplication.
			minimumCount := commandBytes / MaxCommandRecordSize
			if commandBytes%MaxCommandRecordSize != 0 {
				minimumCount++
			}
			if segment.CommandCount < minimumCount {
				return SegmentInfo{}, 0, ErrInvalidWriterState
			}

			lastIndex = segment.LastCommandIndex
			if lastIndex == ^uint64(0) {
				exhausted = true
			} else {
				nextIndex = lastIndex + 1
			}
		}

		size := uint64(segment.ValidatedEnd)
		if size > opts.MaxWALBytes-totalBytes {
			return SegmentInfo{}, 0, ErrWALSizeLimitExceeded
		}
		totalBytes += size
	}

	if state.LastIndex != lastIndex {
		return SegmentInfo{}, 0, ErrInvalidWriterState
	}
	return state.Segments[len(state.Segments)-1], totalBytes, nil
}

func validateWriterNamespace(
	access writerAccess,
	state WriterState,
	opts WriterOptions,
) error {
	names, err := access.list(opts.MaxDirectoryEntries)
	if err != nil {
		if errors.Is(err, filesystem.ErrEntryLimitExceeded) {
			return fmt.Errorf(
				"%w: %w", ErrDirectoryEntryLimitExceeded, err,
			)
		}
		return err
	}
	if uint64(len(names)) != state.DirectoryEntries {
		return ErrInvalidWriterState
	}

	allowed := map[string]bool{
		"LOCK":      true,
		"IDENTITY":  true,
		"SEMANTICS": true,
	}
	for _, segment := range state.Segments {
		allowed[segment.Name] = true
	}
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if !allowed[name] || seen[name] {
			// This also rejects every remaining temporary artifact.
			return ErrInvalidWriterState
		}
		seen[name] = true
	}

	// Metadata contents and agreement were validated by the coordinator.
	// Here we require their continued presence as regular files.
	for _, name := range []string{"IDENTITY", "SEMANTICS"} {
		info, err := access.stat(name)
		if err != nil {
			return fmt.Errorf(
				"%w: inspect metadata %q: %w", ErrInvalidWriterState, name, err,
			)
		}
		if info.Size < 0 || !info.Identity.Same(info.Identity) {
			return ErrInvalidWriterState
		}
	}
	return nil
}

func verifyWriterActive(
	access writerAccess,
	active writerFile,
	expected SegmentInfo,
) error {
	opened, err := active.Info()
	if err != nil {
		return err
	}
	named, err := access.stat(expected.Name)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrSegmentChanged, err)
	}
	if opened.Size != expected.ValidatedEnd ||
		named.Size != expected.ValidatedEnd ||
		!opened.Identity.Same(expected.Identity) ||
		!named.Identity.Same(expected.Identity) {
		return ErrSegmentChanged
	}
	return nil
}
