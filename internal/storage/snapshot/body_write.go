package snapshot

import (
	"bytes"
	"context"
	"errors"
	"hash/crc32"
	"io"
	"reflect"

	"go-kvdb/internal/resource"
)

var (
	// ErrInvalidArgument identifies a missing stream, context, budget or
	// body source/sink.
	ErrInvalidArgument = errors.New("snapshot: invalid argument")
	// ErrInvalidWriteCount identifies a writer violating its count contract.
	ErrInvalidWriteCount = errors.New("snapshot: invalid write count")
)

// SourceEntry borrows an immutable string key and read-only value. The source
// keeps both stable for the complete WriteBody call. No ownership transfers.
type SourceEntry struct {
	Key   string
	Value []byte
}

// BodySource exposes one stable, complete state in deterministic record order.
// Getters perform bounded in-memory work, without I/O, mutation or reentry.
// Metadata truthfully describes all records. Caller serialization/pinning must
// keep records and metadata unchanged until WriteBody returns.
type BodySource interface {
	Metadata() (StateMetadata, error)
	Entry(index int) (SourceEntry, error)
	Session(index int) (SessionRecord, error)
}

// BodyInfo describes successfully written body bytes only. Length excludes the
// snapshot header; Checksum is CRC-32C of metadata and every encoded record.
// Success establishes neither file durability nor a valid Raft snapshot cut.
type BodyInfo struct {
	Metadata StateMetadata
	Length   uint64
	Checksum uint32
}

// WriteBody streams metadata, KV records and retained sessions without copying
// the complete source. It validates structure, order and aggregate counters,
// not canonical KV command/result contents. The production KV export source
// must provide those semantic guarantees independently.
//
// It borrows w, source and budget, closes none of them, and retains nothing.
// All scratch reservations precede backing allocations and are released on
// every return. Source and write errors are preserved for errors.Is/As.
//
// Every error returns a zero BodyInfo EVEN IF OUTPUT WAS ALREADY WRITTEN.
// Discard unsuccessful unpublished output; do not infer absence of writes or
// replay into it. No sync, publication, header writing or log deletion occurs.
// Cancellation is cooperative and cannot interrupt an already blocked Writer.
func WriteBody(ctx context.Context, w io.Writer, budget *resource.Budget, source BodySource) (BodyInfo, error) {
	if nilBodyArgument(ctx) || nilBodyArgument(w) || budget == nil || nilBodyArgument(source) {
		return BodyInfo{}, ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return BodyInfo{}, err
	}
	metadata, err := source.Metadata()
	if err != nil {
		return BodyInfo{}, err
	}
	if err := validateStateMetadata(metadata); err != nil {
		return BodyInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return BodyInfo{}, err
	}

	recordCapacity := StateMetadataSize
	if metadata.EntryCount != 0 {
		recordCapacity = KVRecordPrefixSize + stateMaxKeySize + stateMaxValueSize
	}
	if metadata.SessionCount != 0 {
		recordCapacity = SessionRecordPrefixSize + stateMaxCommandSize + stateMaxResultSize
	}
	recordLease, err := budget.Acquire(uint64(recordCapacity))
	if err != nil {
		return BodyInfo{}, err
	}
	defer recordLease.Release()
	var keyLease *resource.Reservation
	if metadata.EntryCount != 0 {
		keyLease, err = budget.Acquire(stateMaxKeySize)
		if err != nil {
			return BodyInfo{}, err
		}
		defer keyLease.Release()
	}
	// No backing array is allocated until both required acquisitions succeed.
	scratch := make([]byte, recordCapacity)
	var keyScratch []byte
	if keyLease != nil {
		keyScratch = make([]byte, stateMaxKeySize)
	}
	info := BodyInfo{Metadata: metadata}
	emit := func(encoded []byte) error {
		if uint64(len(encoded)) > MaxSnapshotSize-HeaderSize-info.Length {
			return ErrSnapshotTooLarge
		}
		if err := writeBodyPart(ctx, w, encoded); err != nil {
			return err
		}
		info.Length += uint64(len(encoded))
		info.Checksum = crc32.Update(info.Checksum, headerCRCTable, encoded)
		return nil
	}
	n, err := EncodeStateMetadata(scratch, metadata)
	if err != nil {
		return BodyInfo{}, err
	}
	if err := emit(scratch[:n]); err != nil {
		return BodyInfo{}, err
	}
	var logicalBytes uint64
	var lastKey string
	for index := uint64(0); index < metadata.EntryCount; index++ {
		if err := ctx.Err(); err != nil {
			return BodyInfo{}, err
		}
		entry, err := source.Entry(int(index)) // Count already bounded by profile.
		if err != nil {
			return BodyInfo{}, err
		}
		if _, err := kvRecordSize(uint64(len(entry.Key)), uint64(len(entry.Value))); err != nil {
			return BodyInfo{}, err
		}
		if index != 0 && entry.Key <= lastKey {
			return BodyInfo{}, ErrInvalidEncoding
		}
		size := uint64(len(entry.Key)) + uint64(len(entry.Value))
		if size > metadata.KVBytes-logicalBytes {
			return BodyInfo{}, ErrInvalidEncoding
		}
		key := keyScratch[:len(entry.Key)]
		copy(key, entry.Key)
		n, err := EncodeKVRecord(scratch, KVRecord{Key: key, Value: entry.Value})
		if err != nil {
			return BodyInfo{}, err
		}
		if err := emit(scratch[:n]); err != nil {
			return BodyInfo{}, err
		}
		logicalBytes += size
		lastKey = entry.Key
	}
	if logicalBytes != metadata.KVBytes {
		return BodyInfo{}, ErrInvalidEncoding
	}
	var revision uint64
	var lastID [16]byte
	for index := uint64(0); index < metadata.SessionCount; index++ {
		if err := ctx.Err(); err != nil {
			return BodyInfo{}, err
		}
		session, err := source.Session(int(index))
		if err != nil {
			return BodyInfo{}, err
		}
		if _, err := SessionRecordEncodedSize(session); err != nil {
			return BodyInfo{}, err
		}
		if index != 0 && bytes.Compare(session.SessionID[:], lastID[:]) <= 0 {
			return BodyInfo{}, ErrInvalidEncoding
		}
		if session.RequestNumber > metadata.Revision-revision {
			return BodyInfo{}, ErrInvalidEncoding
		}
		n, err := EncodeSessionRecord(scratch, session)
		if err != nil {
			return BodyInfo{}, err
		}
		if err := emit(scratch[:n]); err != nil {
			return BodyInfo{}, err
		}
		revision += session.RequestNumber
		lastID = session.SessionID
	}
	if revision != metadata.Revision {
		return BodyInfo{}, ErrInvalidEncoding
	}
	if err := ctx.Err(); err != nil {
		return BodyInfo{}, err
	}
	return info, nil
}

func writeBodyPart(ctx context.Context, w io.Writer, remaining []byte) error {
	for len(remaining) != 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := w.Write(remaining)
		if n < 0 || n > len(remaining) {
			return errors.Join(ErrInvalidWriteCount, err)
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		remaining = remaining[n:]
	}
	return nil
}

func nilBodyArgument(v any) bool {
	if v == nil {
		return true
	}
	value := reflect.ValueOf(v)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}
