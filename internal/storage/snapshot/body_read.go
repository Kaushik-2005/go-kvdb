package snapshot

import (
	"bytes"
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"

	"go-kvdb/internal/resource"
)

// BodySink accepts a private reconstruction. Record slices are read-only,
// borrowed views valid only until their callback returns. Copy retained bytes.
// Callbacks perform bounded in-memory work, without I/O or reader reentry.
//
// The caller owns cleanup. Any ReadBody error requires discarding the ENTIRE
// reconstruction, including records accepted before a final checksum failure.
// No callback may expose, finish or activate the private state. ReadBody never
// closes the sink and deliberately has no interface for finishing restoration.
type BodySink interface {
	Begin(StateMetadata) error
	AddEntry(KVRecord) error
	AddSession(SessionRecord) error
}

// ReadBody validates exactly the body described by an already decoded Header.
// It revalidates header fields but cannot verify header CRC from a Go value.
// Header checksum/expected identity and complete-file EOF checks belong to the
// outer reader. Bytes beyond BodyLength are never consumed by this function.
//
// Success verifies structure, ordering, aggregate counters and body CRC, not
// canonical KV contents or durability. The sink's KV restorer checks semantics;
// the caller finishes it only after all external file/boundary checks succeed.
// Failure returns zero metadata. Underlying I/O/resource/sink errors survive.
//
// It borrows and closes neither reader, sink nor budget. Owned scratch is
// released on every exit. Cancellation is cooperative between exact reads and
// callbacks and cannot interrupt an already blocked Reader. io.ReadFull's
// standard behavior applies when a read obtains all requested bytes with an
// accompanying error. Missing declared bytes always return io.ErrUnexpectedEOF.
func ReadBody(ctx context.Context, r io.Reader, budget *resource.Budget, header Header, sink BodySink) (StateMetadata, error) {
	if nilBodyArgument(ctx) || nilBodyArgument(r) || budget == nil || nilBodyArgument(sink) {
		return StateMetadata{}, ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return StateMetadata{}, err
	}
	if err := validateHeader(header); err != nil {
		if err == ErrSnapshotTooLarge {
			err = ErrInvalidEncoding
		}
		return StateMetadata{}, err
	}
	if header.BodyLength < StateMetadataSize {
		return StateMetadata{}, ErrInvalidEncoding
	}
	capacity := StateMetadataSize
	if header.BodyLength > StateMetadataSize {
		capacity = SessionRecordPrefixSize + stateMaxCommandSize + stateMaxResultSize
	}
	recordLease, err := budget.Acquire(uint64(capacity))
	if err != nil {
		return StateMetadata{}, err
	}
	defer recordLease.Release()
	scratch := make([]byte, capacity)
	remaining := header.BodyLength
	read := func(dst []byte) error {
		if uint64(len(dst)) > remaining {
			return ErrInvalidEncoding
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := io.ReadFull(r, dst)
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		if err != nil {
			return err
		}
		remaining -= uint64(len(dst))
		return nil
	}
	if err := read(scratch[:StateMetadataSize]); err != nil {
		return StateMetadata{}, err
	}
	metadata, err := DecodeStateMetadata(scratch[:StateMetadataSize])
	if err != nil {
		return StateMetadata{}, err
	}
	if metadata.Revision > header.LastIncludedIndex {
		return StateMetadata{}, ErrInvalidEncoding
	}
	minimum, maximum, err := bodySizeBounds(metadata)
	if err != nil {
		return StateMetadata{}, err
	}
	if header.BodyLength < minimum || header.BodyLength > maximum {
		return StateMetadata{}, ErrInvalidEncoding
	}
	checksum := crc32.Checksum(scratch[:StateMetadataSize], headerCRCTable)
	var previousKey []byte
	if metadata.EntryCount != 0 {
		lease, err := budget.Acquire(stateMaxKeySize)
		if err != nil {
			return StateMetadata{}, err
		}
		defer lease.Release()
		previousKey = make([]byte, stateMaxKeySize)
	}
	if err := ctx.Err(); err != nil {
		return StateMetadata{}, err
	}
	if err := sink.Begin(metadata); err != nil {
		return StateMetadata{}, err
	}
	var logicalBytes uint64
	previousKeyLength := 0
	for index := uint64(0); index < metadata.EntryCount; index++ {
		if err := read(scratch[:KVRecordPrefixSize]); err != nil {
			return StateMetadata{}, err
		}
		size, err := kvRecordSize(uint64(binary.LittleEndian.Uint32(scratch[:4])), uint64(binary.LittleEndian.Uint32(scratch[4:8])))
		if err != nil {
			return StateMetadata{}, err
		}
		if err := read(scratch[KVRecordPrefixSize:size]); err != nil {
			return StateMetadata{}, err
		}
		entry, err := DecodeKVRecordView(scratch[:size])
		if err != nil {
			return StateMetadata{}, err
		}
		if index != 0 && bytes.Compare(entry.Key, previousKey[:previousKeyLength]) <= 0 {
			return StateMetadata{}, ErrInvalidEncoding
		}
		logicalSize := uint64(len(entry.Key)) + uint64(len(entry.Value))
		if logicalSize > metadata.KVBytes-logicalBytes {
			return StateMetadata{}, ErrInvalidEncoding
		}
		checksum = crc32.Update(checksum, headerCRCTable, scratch[:size])
		previousKeyLength = copy(previousKey, entry.Key)
		if err := ctx.Err(); err != nil {
			return StateMetadata{}, err
		}
		if err := sink.AddEntry(entry); err != nil {
			return StateMetadata{}, err
		}
		logicalBytes += logicalSize
	}
	if logicalBytes != metadata.KVBytes {
		return StateMetadata{}, ErrInvalidEncoding
	}
	var revision uint64
	var previousID [16]byte
	for index := uint64(0); index < metadata.SessionCount; index++ {
		if err := read(scratch[:SessionRecordPrefixSize]); err != nil {
			return StateMetadata{}, err
		}
		var id [16]byte
		copy(id[:], scratch[:16])
		number := binary.LittleEndian.Uint64(scratch[16:24])
		if id == ([16]byte{}) || number == 0 {
			return StateMetadata{}, ErrInvalidEncoding
		}
		size, err := sessionRecordSize(uint64(binary.LittleEndian.Uint32(scratch[24:28])), uint64(binary.LittleEndian.Uint32(scratch[28:32])))
		if err != nil {
			return StateMetadata{}, err
		}
		// All available historical fields are checked before reading payload.
		if (index != 0 && bytes.Compare(id[:], previousID[:]) <= 0) || number > metadata.Revision-revision {
			return StateMetadata{}, ErrInvalidEncoding
		}
		if err := read(scratch[SessionRecordPrefixSize:size]); err != nil {
			return StateMetadata{}, err
		}
		session, err := DecodeSessionRecordView(scratch[:size])
		if err != nil {
			return StateMetadata{}, err
		}
		checksum = crc32.Update(checksum, headerCRCTable, scratch[:size])
		if err := ctx.Err(); err != nil {
			return StateMetadata{}, err
		}
		if err := sink.AddSession(session); err != nil {
			return StateMetadata{}, err
		}
		revision += number
		previousID = id
	}
	if remaining != 0 || revision != metadata.Revision {
		return StateMetadata{}, ErrInvalidEncoding
	}
	if err := ctx.Err(); err != nil {
		return StateMetadata{}, err
	}
	if checksum != header.BodyChecksum {
		return StateMetadata{}, ErrChecksumMismatch
	}
	return metadata, nil
}

func bodySizeBounds(metadata StateMetadata) (uint64, uint64, error) {
	// Metadata bounds precede every multiplication/conversion. Also cap each
	// checked addition at the complete-file ceiling minus its fixed header.
	if err := validateStateMetadata(metadata); err != nil {
		return 0, 0, err
	}
	add := func(base, count, unit uint64) (uint64, error) {
		limit := MaxSnapshotSize - HeaderSize
		if base > limit || (unit != 0 && count > (limit-base)/unit) {
			return 0, ErrInvalidEncoding
		}
		return base + count*unit, nil
	}
	base, err := add(StateMetadataSize, metadata.EntryCount, KVRecordPrefixSize)
	if err != nil {
		return 0, 0, err
	}
	base, err = add(base, 1, metadata.KVBytes)
	if err != nil {
		return 0, 0, err
	}
	minimum, err := add(base, metadata.SessionCount, SessionRecordPrefixSize+stateMinCommandSize+stateMinResultSize)
	if err != nil {
		return 0, 0, err
	}
	maximum, err := add(base, metadata.SessionCount, SessionRecordPrefixSize+stateMaxCommandSize+stateMaxResultSize)
	if err != nil {
		return 0, 0, err
	}
	return minimum, maximum, nil
}
