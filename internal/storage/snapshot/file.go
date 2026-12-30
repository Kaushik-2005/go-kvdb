package snapshot

import (
	"context"
	"errors"
	"io"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/filesystem"
)

// ErrIdentityMismatch identifies unexpected snapshot ownership metadata
// or a changed descriptor identity.
var ErrIdentityMismatch = errors.New("snapshot: identity mismatch")

// FileIdentity contains independently established ownership expectations.
type FileIdentity struct {
	DatabaseID [16]byte
	ProfileID  uint32
	Members    [3]uint64
}

// FileInfo describes a successfully written or validated complete file.
// It does not establish durability or authorize activation or compaction.
type FileInfo struct {
	Header   Header
	Metadata StateMetadata
	Identity filesystem.FileIdentity
	Size     int64
}

// snapshotFileIO is the internal positioned-I/O fault-injection boundary.
// Closing, synchronization and publication deliberately remain absent.
type snapshotFileIO interface {
	io.ReaderAt
	io.WriterAt
	Info() (filesystem.FileInfo, error)
}

// cachedFileSource preserves the metadata captured before the first write.
// The caller must still keep all source records immutable.
type cachedFileSource struct {
	BodySource
	metadata StateMetadata
}

func (s cachedFileSource) Metadata() (StateMetadata, error) {
	return s.metadata, nil
}

// WriteFile writes a complete snapshot into an empty file.
//
// The caller must supply an exclusively created, unpublished temporary file.
// This function checks emptiness but cannot prove how the handle was acquired.
// Header.BodyLength and Header.BodyChecksum must initially be zero.
//
// Success establishes representation and final descriptor metadata only.
// ReadFile must independently validate the file before publication.
// No sync, close, publication, activation or log deletion occurs.
//
// Every failure returns zero FileInfo. Partial output must not be reused.
func WriteFile(
	ctx context.Context,
	file *filesystem.File,
	budget *resource.Budget,
	header Header,
	source BodySource,
) (FileInfo, error) {
	return writeSnapshotFile(ctx, file, budget, header, source)
}

func writeSnapshotFile(
	ctx context.Context,
	file snapshotFileIO,
	budget *resource.Budget,
	header Header,
	source BodySource,
) (FileInfo, error) {
	if nilBodyArgument(ctx) || nilBodyArgument(file) ||
		budget == nil || nilBodyArgument(source) {
		return FileInfo{}, ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}
	if header.BodyLength != 0 || header.BodyChecksum != 0 {
		return FileInfo{}, ErrInvalidEncoding
	}

	// Validate the fixed fields using a minimally sized body.
	probe := header
	probe.BodyLength = StateMetadataSize
	if err := validateHeader(probe); err != nil {
		return FileInfo{}, err
	}

	metadata, err := source.Metadata()
	if err != nil {
		return FileInfo{}, err
	}
	if err := validateStateMetadata(metadata); err != nil {
		return FileInfo{}, err
	}
	if metadata.Revision > header.LastIncludedIndex {
		return FileInfo{}, ErrInvalidEncoding
	}
	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}

	lease, err := budget.Acquire(HeaderSize)
	if err != nil {
		return FileInfo{}, err
	}
	defer lease.Release()
	headerBytes := make([]byte, HeaderSize)

	before, err := file.Info()
	if err != nil {
		return FileInfo{}, err
	}
	if before.Size != 0 {
		return FileInfo{}, ErrInvalidEncoding
	}
	if !before.Identity.Same(before.Identity) {
		return FileInfo{}, ErrIdentityMismatch
	}

	// The placeholder deliberately has no valid header magic/checksum.
	if err := writeSnapshotAt(ctx, file, headerBytes, 0); err != nil {
		return FileInfo{}, err
	}

	writer := snapshotBodyWriter{
		file:   file,
		offset: HeaderSize,
	}
	body, err := WriteBody(
		ctx,
		&writer,
		budget,
		cachedFileSource{BodySource: source, metadata: metadata},
	)
	if err != nil {
		return FileInfo{}, err
	}

	header.BodyLength = body.Length
	header.BodyChecksum = body.Checksum
	if _, err := EncodeHeader(headerBytes, header); err != nil {
		return FileInfo{}, err
	}
	if err := writeSnapshotAt(ctx, file, headerBytes, 0); err != nil {
		return FileInfo{}, err
	}

	// WriteBody bounds Length before this addition and int64 conversion.
	size := int64(HeaderSize + body.Length)
	after, err := file.Info()
	if err != nil {
		return FileInfo{}, err
	}
	if !before.Identity.Same(after.Identity) {
		return FileInfo{}, ErrIdentityMismatch
	}
	if after.Size != size || writer.offset != size {
		return FileInfo{}, ErrInvalidEncoding
	}
	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}

	return FileInfo{
		Header:   header,
		Metadata: body.Metadata,
		Identity: after.Identity,
		Size:     size,
	}, nil
}

// ReadFile validates a complete snapshot through private reconstruction
// callbacks. Expected ownership metadata must come from the coordinator.
//
// The caller separately validates filename index, recovered Raft boundary,
// directory-name identity and durability before finishing restoration.
// Any error requires discarding the entire private reconstruction.
//
// File, sink and budget remain borrowed. No synchronization, closure,
// mutation, restoration finishing or activation occurs.
func ReadFile(
	ctx context.Context,
	file *filesystem.File,
	budget *resource.Budget,
	expected FileIdentity,
	sink BodySink,
) (FileInfo, error) {
	return readSnapshotFile(ctx, file, budget, expected, sink)
}

func readSnapshotFile(
	ctx context.Context,
	file snapshotFileIO,
	budget *resource.Budget,
	expected FileIdentity,
	sink BodySink,
) (FileInfo, error) {
	if nilBodyArgument(ctx) || nilBodyArgument(file) ||
		budget == nil || nilBodyArgument(sink) {
		return FileInfo{}, ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}

	probe := Header{
		DatabaseID:        expected.DatabaseID,
		ProfileID:         expected.ProfileID,
		Members:           expected.Members,
		LastIncludedIndex: 1,
		LastIncludedTerm:  1,
		BodyLength:        StateMetadataSize,
	}
	if err := validateHeader(probe); err != nil {
		return FileInfo{}, errors.Join(ErrInvalidArgument, err)
	}

	lease, err := budget.Acquire(HeaderSize)
	if err != nil {
		return FileInfo{}, err
	}
	defer lease.Release()
	headerBytes := make([]byte, HeaderSize)

	before, err := file.Info()
	if err != nil {
		return FileInfo{}, err
	}
	if before.Size < 0 {
		return FileInfo{}, ErrInvalidEncoding
	}
	if before.Size < HeaderSize {
		return FileInfo{}, io.ErrUnexpectedEOF
	}
	if uint64(before.Size) > MaxSnapshotSize {
		return FileInfo{}, ErrInvalidEncoding
	}
	if !before.Identity.Same(before.Identity) {
		return FileInfo{}, ErrIdentityMismatch
	}

	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}
	headerReader := io.NewSectionReader(file, 0, HeaderSize)
	if _, err := io.ReadFull(headerReader, headerBytes); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return FileInfo{}, err
	}

	header, err := DecodeHeader(headerBytes)
	if err != nil {
		return FileInfo{}, err
	}
	if header.DatabaseID != expected.DatabaseID ||
		header.ProfileID != expected.ProfileID ||
		header.Members != expected.Members {
		return FileInfo{}, ErrIdentityMismatch
	}

	// DecodeHeader already bounded BodyLength.
	size := int64(HeaderSize + header.BodyLength)
	if before.Size < size {
		return FileInfo{}, io.ErrUnexpectedEOF
	}
	if before.Size != size {
		return FileInfo{}, ErrInvalidEncoding
	}

	bodyReader := io.NewSectionReader(
		file,
		HeaderSize,
		int64(header.BodyLength),
	)
	metadata, err := ReadBody(ctx, bodyReader, budget, header, sink)
	if err != nil {
		return FileInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}

	// Reading EOF from bodyReader alone would only prove its artificial
	// section boundary. Probe the underlying file at the declared end.
	n, eofErr := file.ReadAt(headerBytes[:1], size)
	if n < 0 || n > 1 {
		return FileInfo{}, errors.Join(ErrInvalidEncoding, eofErr)
	}
	if n != 0 {
		return FileInfo{}, errors.Join(ErrInvalidEncoding, eofErr)
	}
	if !errors.Is(eofErr, io.EOF) {
		if eofErr == nil {
			eofErr = io.ErrNoProgress
		}
		return FileInfo{}, eofErr
	}

	after, err := file.Info()
	if err != nil {
		return FileInfo{}, err
	}
	if !before.Identity.Same(after.Identity) {
		return FileInfo{}, ErrIdentityMismatch
	}
	if after.Size != size {
		return FileInfo{}, ErrInvalidEncoding
	}
	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}

	return FileInfo{
		Header:   header,
		Metadata: metadata,
		Identity: after.Identity,
		Size:     size,
	}, nil
}

type snapshotBodyWriter struct {
	file   snapshotFileIO
	offset int64
}

func (w *snapshotBodyWriter) Write(src []byte) (int, error) {
	if w.offset < HeaderSize ||
		uint64(w.offset) > MaxSnapshotSize ||
		uint64(len(src)) > MaxSnapshotSize-uint64(w.offset) {
		return 0, ErrSnapshotTooLarge
	}

	n, err := w.file.WriteAt(src, w.offset)
	if n < 0 || n > len(src) {
		return 0, errors.Join(ErrInvalidWriteCount, err)
	}
	w.offset += int64(n)

	if err != nil {
		return n, err
	}
	if n != len(src) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

func writeSnapshotAt(
	ctx context.Context,
	file snapshotFileIO,
	src []byte,
	offset int64,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	n, err := file.WriteAt(src, offset)
	if n < 0 || n > len(src) {
		return errors.Join(ErrInvalidWriteCount, err)
	}
	if err != nil {
		return err
	}
	if n != len(src) {
		return io.ErrShortWrite
	}
	return nil
}
