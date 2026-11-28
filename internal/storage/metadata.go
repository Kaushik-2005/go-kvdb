package storage

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

// Mode identifies the database's persistent operating mode.
type Mode uint8

const (
	// ModeStandalone identifies standalone storage.
	ModeStandalone Mode = 1

	// ModeRaft is reserved for future replicated storage.
	// V1 metadata codecs reject this mode.
	ModeRaft Mode = 2
)

const (
	// IdentitySize is the exact IDENTITY encoding length.
	IdentitySize = 32

	// SemanticsSize is the exact SEMANTICS encoding length.
	SemanticsSize = 48

	identityMagic  = "GOKVDBID"
	semanticsMagic = "GOKVDBSM"

	metadataVersion  uint16 = 1
	supportedProfile uint32 = 1
)

var (
	// ErrInvalidEncoding identifies malformed metadata.
	ErrInvalidEncoding = errors.New("storage: invalid encoding")

	// ErrUnsupportedVersion identifies an unsupported metadata version.
	ErrUnsupportedVersion = errors.New("storage: unsupported version")

	// ErrUnsupportedMode identifies an unsupported storage mode.
	ErrUnsupportedMode = errors.New("storage: unsupported mode")

	// ErrUnsupportedProfile identifies unsupported execution semantics.
	ErrUnsupportedProfile = errors.New("storage: unsupported semantics profile")

	// ErrChecksumMismatch identifies a failed metadata checksum.
	ErrChecksumMismatch = errors.New("storage: checksum mismatch")
)

// Reuse this table. Package code must never modify its contents.
var metadataCRCTable = crc32.MakeTable(crc32.Castagnoli)

// Identity binds a database ID to its operating mode.
type Identity struct {
	Mode       Mode
	DatabaseID [16]byte
}

// Semantics binds an execution profile to a database ID.
type Semantics struct {
	ProfileID  uint32
	DatabaseID [16]byte
}

// EncodeIdentity writes the canonical IDENTITY encoding.
//
// Validation precedes destination-length checking. Failure writes nothing.
// Success changes only dst[:IdentitySize]. No input is retained.
func EncodeIdentity(dst []byte, v Identity) (int, error) {
	if err := validateIdentity(v); err != nil {
		return 0, err
	}
	if len(dst) < IdentitySize {
		return 0, io.ErrShortBuffer
	}

	out := dst[:IdentitySize]
	clear(out)
	copy(out[:8], identityMagic)
	binary.LittleEndian.PutUint16(out[8:10], metadataVersion)
	out[10] = byte(v.Mode)
	copy(out[12:28], v.DatabaseID[:])
	writeMetadataChecksum(out)

	return IdentitySize, nil
}

// DecodeIdentity validates an exact IDENTITY encoding.
//
// Its returned ID owns its bytes. Failure returns a zero Identity.
func DecodeIdentity(src []byte) (Identity, error) {
	if err := validateMetadataFrame(src, IdentitySize); err != nil {
		return Identity{}, err
	}
	if string(src[:8]) != identityMagic {
		return Identity{}, ErrInvalidEncoding
	}
	if binary.LittleEndian.Uint16(src[8:10]) != metadataVersion {
		return Identity{}, ErrUnsupportedVersion
	}
	if src[11] != 0 {
		return Identity{}, ErrInvalidEncoding
	}

	v := Identity{Mode: Mode(src[10])}
	copy(v.DatabaseID[:], src[12:28])
	if err := validateIdentity(v); err != nil {
		return Identity{}, err
	}

	return v, nil
}

// EncodeSemantics writes the canonical SEMANTICS encoding.
//
// Validation precedes destination-length checking. Failure writes nothing.
// Success changes only dst[:SemanticsSize]. No input is retained.
func EncodeSemantics(dst []byte, v Semantics) (int, error) {
	if err := validateSemantics(v); err != nil {
		return 0, err
	}
	if len(dst) < SemanticsSize {
		return 0, io.ErrShortBuffer
	}

	out := dst[:SemanticsSize]
	clear(out)
	copy(out[:8], semanticsMagic)
	binary.LittleEndian.PutUint16(out[8:10], metadataVersion)
	binary.LittleEndian.PutUint32(out[12:16], v.ProfileID)
	copy(out[16:32], v.DatabaseID[:])
	writeMetadataChecksum(out)

	return SemanticsSize, nil
}

// DecodeSemantics validates an exact SEMANTICS encoding.
//
// Its returned ID owns its bytes. Cross-file identity agreement is checked
// by the storage coordinator. Failure returns a zero Semantics.
func DecodeSemantics(src []byte) (Semantics, error) {
	if err := validateMetadataFrame(src, SemanticsSize); err != nil {
		return Semantics{}, err
	}
	if string(src[:8]) != semanticsMagic {
		return Semantics{}, ErrInvalidEncoding
	}
	if binary.LittleEndian.Uint16(src[8:10]) != metadataVersion {
		return Semantics{}, ErrUnsupportedVersion
	}
	if src[10] != 0 || src[11] != 0 {
		return Semantics{}, ErrInvalidEncoding
	}
	for _, value := range src[32:44] {
		if value != 0 {
			return Semantics{}, ErrInvalidEncoding
		}
	}

	v := Semantics{
		ProfileID: binary.LittleEndian.Uint32(src[12:16]),
	}
	copy(v.DatabaseID[:], src[16:32])
	if err := validateSemantics(v); err != nil {
		return Semantics{}, err
	}

	return v, nil
}

func validateIdentity(v Identity) error {
	if v.Mode != ModeStandalone {
		return ErrUnsupportedMode
	}
	if v.DatabaseID == ([16]byte{}) {
		return ErrInvalidEncoding
	}
	return nil
}

func validateSemantics(v Semantics) error {
	if v.ProfileID != supportedProfile {
		return ErrUnsupportedProfile
	}
	if v.DatabaseID == ([16]byte{}) {
		return ErrInvalidEncoding
	}
	return nil
}

func validateMetadataFrame(src []byte, size int) error {
	if len(src) < size {
		return io.ErrUnexpectedEOF
	}
	if len(src) != size {
		return ErrInvalidEncoding
	}

	checksumOffset := size - 4
	stored := binary.LittleEndian.Uint32(src[checksumOffset:])
	actual := crc32.Checksum(src[:checksumOffset], metadataCRCTable)
	if stored != actual {
		return ErrChecksumMismatch
	}
	return nil
}

func writeMetadataChecksum(dst []byte) {
	checksumOffset := len(dst) - 4
	checksum := crc32.Checksum(dst[:checksumOffset], metadataCRCTable)
	binary.LittleEndian.PutUint32(dst[checksumOffset:], checksum)
}
