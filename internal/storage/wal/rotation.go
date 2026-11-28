package wal

import (
	"context"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
)

// AppendAndSync durably appends one opaque standalone command.
//
// It rotates before appending when required. Success returns the assigned
// positive index only after synchronization. Every failure returns index zero.
//
// command must remain unchanged during this call. The writer retains no
// caller-owned command buffer. Failures are classified through AppendError.
func (l *Log) AppendAndSync(command []byte) (uint64, error) {
	plan, err := l.prepareAppend(command)
	if err != nil {
		return 0, err
	}
	if plan.rotation {
		if err := l.rotatePrepared(plan); err != nil {
			return 0, err
		}
	}
	return l.appendPrepared(plan)
}

func (l *Log) rotatePrepared(plan *appendPlan) error {
	if err := l.appendStateError(); err != nil {
		return err
	}
	fail := func(cause error) error {
		return l.appendFailure(AppendNotStarted, LogFailed, cause)
	}

	const maximum = ^uint64(0)
	if plan == nil || plan.owner != l || l.prepared != plan ||
		!plan.rotation || plan.index == 0 ||
		l.lastIndex != plan.index-1 ||
		l.activeNumber != plan.baseNumber ||
		l.activeSize != plan.baseSize ||
		l.activeCommands != plan.baseCommands ||
		l.segmentCount != plan.baseSegments ||
		l.walBytes != plan.baseWALBytes ||
		l.directoryEntries != plan.baseEntries ||
		l.activeCommands == 0 ||
		l.rotationFile != nil || l.predecessor != nil ||
		plan.baseNumber == maximum ||
		plan.baseSegments == maximum ||
		plan.baseEntries == maximum ||
		plan.baseWALBytes > maximum-SegmentPrefixSize ||
		l.access.create == nil || l.access.publish == nil ||
		l.access.random == nil {
		return fail(ErrWriterInvariant)
	}
	if err := l.verifyCurrentActive(); err != nil {
		return fail(err)
	}

	nextNumber := plan.baseNumber + 1
	descriptor := SegmentDescriptor{
		DatabaseID:        l.databaseID,
		SegmentNumber:     nextNumber,
		FirstCommandIndex: plan.index,
	}
	if err := encodeSegmentPrefix(l.buffers.prefix, descriptor); err != nil {
		return fail(errors.Join(ErrWriterInvariant, err))
	}

	var finalBuffer [SegmentNameSize]byte
	if _, err := FormatSegmentName(finalBuffer[:], nextNumber); err != nil {
		return fail(errors.Join(ErrWriterInvariant, err))
	}
	finalName := string(finalBuffer[:])

	// Explicit sealing invariant, even though prior commands were synchronized.
	if err := l.active.Sync(); err != nil {
		return fail(err)
	}

	var token [16]byte
	n, err := l.access.random(token[:])
	if err != nil {
		return fail(err)
	}
	if n < 0 || n > len(token) {
		return fail(ErrWriterInvariant)
	}
	if n != len(token) {
		return fail(io.ErrUnexpectedEOF)
	}

	var tokenHex [32]byte
	hex.Encode(tokenHex[:], token[:])
	tempName := ".segment-" + finalName[:20] + "-" +
		string(tokenHex[:]) + ".tmp"

	successor, createErr := l.access.create(tempName)
	if successor != nil {
		// Retain ownership even if creation reports an error with a handle.
		l.rotationFile = successor
	}
	if createErr != nil {
		return fail(createErr)
	}
	if successor == nil {
		return fail(ErrWriterInvariant)
	}

	created, err := successor.Info()
	if err != nil {
		return fail(err)
	}
	if created.Size != 0 || !created.Identity.Same(created.Identity) {
		return fail(ErrSegmentChanged)
	}

	n, err = successor.WriteAt(l.buffers.prefix, 0)
	if n < 0 || n > SegmentPrefixSize {
		return fail(errors.Join(ErrWriterInvariant, err))
	}
	if err != nil {
		return fail(err)
	}
	if n != SegmentPrefixSize {
		return fail(io.ErrShortWrite)
	}

	expected := SegmentInfo{
		Name:         tempName,
		Identity:     created.Identity,
		ValidatedEnd: SegmentPrefixSize,
	}
	if err := verifyWriterActive(l.access, successor, expected); err != nil {
		return fail(err)
	}

	// Validate the written prefix using only the separate prefix buffer.
	// The waiting command remains intact in the record scratch buffer.
	written, err := readScanPrefix(
		context.Background(), successor, SegmentPrefixSize,
		l.buffers.prefix, l.databaseID,
	)
	if err != nil {
		return fail(err)
	}
	if written != descriptor {
		return fail(ErrSegmentChanged)
	}

	if err := l.access.publish(successor, finalName); err != nil {
		return fail(err)
	}

	// Publication succeeded. The successor remains published even if later
	// verification or predecessor closure fails.
	l.predecessor = l.active
	l.active = successor
	l.rotationFile = nil

	l.activeName = finalName
	l.activeNumber = nextNumber
	l.activeIdentity = created.Identity
	l.activeSize = SegmentPrefixSize
	l.activeCommands = 0
	l.segmentCount++
	l.walBytes += SegmentPrefixSize
	l.directoryEntries++

	if err := l.verifyCurrentActive(); err != nil {
		return fail(err)
	}

	// Clear ownership before the one close attempt; do not retry raw closure.
	predecessor := l.predecessor
	l.predecessor = nil
	if err := predecessor.Close(); err != nil {
		return fail(err)
	}

	return nil
}

func encodeSegmentPrefix(dst []byte, descriptor SegmentDescriptor) error {
	if err := validateDescriptor(descriptor); err != nil {
		return err
	}
	if len(dst) < SegmentPrefixSize {
		return io.ErrShortBuffer
	}
	out := dst[:SegmentPrefixSize]

	if _, err := EncodeFileHeader(
		out[:FileHeaderSize], FileHeader{Mode: StandaloneMode},
	); err != nil {
		return err
	}

	payloadOffset := FileHeaderSize + RecordHeaderSize
	payload := out[payloadOffset:SegmentPrefixSize]
	if _, err := EncodeSegmentDescriptorPayload(payload, descriptor); err != nil {
		return err
	}

	encodeRecordHeaderInto(
		out[FileHeaderSize:payloadOffset],
		RecordHeader{
			TotalLength: SegmentDescriptorRecordSize,
			Type:        RecordSegmentDescriptor,
			PayloadCRC:  crc32.Checksum(payload, walCRCTable),
		},
	)
	return nil
}
