package storage

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
	"testing"
)

func TestMetadataCRC32CKnownVector(t *testing.T) {
	const want uint32 = 0xE3069283

	if got := referenceCRC32C([]byte("123456789")); got != want {
		t.Fatalf("reference checksum = %#x, want %#x", got, want)
	}
	if got := crc32.Checksum(
		[]byte("123456789"), metadataCRCTable,
	); got != want {
		t.Fatalf("library checksum = %#x, want %#x", got, want)
	}
}

func TestMetadataGoldenLayouts(t *testing.T) {
	tests := []struct {
		name   string
		prefix string
		encode func([]byte) (int, error)
	}{
		{
			name: "identity",
			prefix: "474f4b5644424944" +
				"01000100" +
				"0102030405060708090a0b0c0d0e0f10",
			encode: func(dst []byte) (int, error) {
				return EncodeIdentity(dst, Identity{
					Mode:       ModeStandalone,
					DatabaseID: metadataIDForTest(),
				})
			},
		},
		{
			name: "semantics",
			prefix: "474f4b564442534d" +
				"01000000" +
				"01000000" +
				"0102030405060708090a0b0c0d0e0f10" +
				"000000000000000000000000",
			encode: func(dst []byte) (int, error) {
				return EncodeSemantics(dst, Semantics{
					ProfileID:  1,
					DatabaseID: metadataIDForTest(),
				})
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			prefix, err := hex.DecodeString(test.prefix)
			if err != nil {
				t.Fatal(err)
			}

			want := make([]byte, len(prefix)+4)
			copy(want, prefix)
			binary.LittleEndian.PutUint32(
				want[len(prefix):], referenceCRC32C(prefix),
			)

			dst := bytes.Repeat([]byte{0xA5}, len(want)+7)
			n, err := test.encode(dst)
			if err != nil {
				t.Fatal(err)
			}
			if n != len(want) || !bytes.Equal(dst[:n], want) {
				t.Fatalf("encoding = %x, want %x", dst[:n], want)
			}
			if !bytes.Equal(dst[n:], bytes.Repeat([]byte{0xA5}, 7)) {
				t.Fatal("encoder modified destination suffix")
			}
		})
	}
}

func TestMetadataLengths(t *testing.T) {
	tests := []struct {
		name   string
		src    []byte
		decode func([]byte) error
	}{
		{
			name: "identity",
			src:  identityBytesForTest(t),
			decode: func(src []byte) error {
				_, err := DecodeIdentity(src)
				return err
			},
		},
		{
			name: "semantics",
			src:  semanticsBytesForTest(t),
			decode: func(src []byte) error {
				_, err := DecodeSemantics(src)
				return err
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for length := 0; length < len(test.src); length++ {
				err := test.decode(test.src[:length])
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("length %d: error = %v", length, err)
				}
			}

			extra := append(bytes.Clone(test.src), 0)
			if err := test.decode(extra); !errors.Is(err, ErrInvalidEncoding) {
				t.Fatalf("trailing byte: error = %v", err)
			}
		})
	}
}

func TestMetadataInvalidFields(t *testing.T) {
	tests := []struct {
		name   string
		kind   string
		mutate func([]byte)
		want   error
	}{
		{"identity magic", "identity", func(b []byte) {
			b[0] ^= 1
		}, ErrInvalidEncoding},
		{"identity version", "identity", func(b []byte) {
			binary.LittleEndian.PutUint16(b[8:10], 2)
		}, ErrUnsupportedVersion},
		{"identity reserved", "identity", func(b []byte) {
			b[11] = 1
		}, ErrInvalidEncoding},
		{"identity zero mode", "identity", func(b []byte) {
			b[10] = 0
		}, ErrUnsupportedMode},
		{"identity raft mode", "identity", func(b []byte) {
			b[10] = byte(ModeRaft)
		}, ErrUnsupportedMode},
		{"identity unknown mode", "identity", func(b []byte) {
			b[10] = 255
		}, ErrUnsupportedMode},
		{"identity zero ID", "identity", func(b []byte) {
			clear(b[12:28])
		}, ErrInvalidEncoding},
		{"semantics magic", "semantics", func(b []byte) {
			b[0] ^= 1
		}, ErrInvalidEncoding},
		{"semantics version", "semantics", func(b []byte) {
			binary.LittleEndian.PutUint16(b[8:10], 2)
		}, ErrUnsupportedVersion},
		{"semantics zero profile", "semantics", func(b []byte) {
			binary.LittleEndian.PutUint32(b[12:16], 0)
		}, ErrUnsupportedProfile},
		{"semantics unknown profile", "semantics", func(b []byte) {
			binary.LittleEndian.PutUint32(b[12:16], 2)
		}, ErrUnsupportedProfile},
		{"semantics zero ID", "semantics", func(b []byte) {
			clear(b[16:32])
		}, ErrInvalidEncoding},
	}

	for _, offset := range []int{
		10, 11, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43,
	} {
		tests = append(tests, struct {
			name   string
			kind   string
			mutate func([]byte)
			want   error
		}{
			name: "semantics reserved",
			kind: "semantics",
			mutate: func(b []byte) {
				b[offset] = 1
			},
			want: ErrInvalidEncoding,
		})
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var src []byte
			if test.kind == "identity" {
				src = identityBytesForTest(t)
			} else {
				src = semanticsBytesForTest(t)
			}

			test.mutate(src)
			setReferenceChecksum(src)
			before := bytes.Clone(src)

			if test.kind == "identity" {
				value, err := DecodeIdentity(src)
				if !errors.Is(err, test.want) || value != (Identity{}) {
					t.Fatalf("value = %+v, error = %v", value, err)
				}
			} else {
				value, err := DecodeSemantics(src)
				if !errors.Is(err, test.want) || value != (Semantics{}) {
					t.Fatalf("value = %+v, error = %v", value, err)
				}
			}

			if !bytes.Equal(src, before) {
				t.Fatal("decoder modified source")
			}
		})
	}
}

func TestMetadataChecksumFailures(t *testing.T) {
	for _, kind := range []string{"identity", "semantics"} {
		t.Run(kind, func(t *testing.T) {
			var original []byte
			var decode func([]byte) error

			if kind == "identity" {
				original = identityBytesForTest(t)
				decode = func(src []byte) error {
					_, err := DecodeIdentity(src)
					return err
				}
			} else {
				original = semanticsBytesForTest(t)
				decode = func(src []byte) error {
					_, err := DecodeSemantics(src)
					return err
				}
			}

			for offset := range original {
				src := bytes.Clone(original)
				src[offset] ^= 1
				if err := decode(src); !errors.Is(err, ErrChecksumMismatch) {
					t.Fatalf("offset %d: error = %v", offset, err)
				}
			}

			src := bytes.Clone(original)
			offset := len(src) - 4
			checksum := referenceCRC32C(src[:offset])
			binary.BigEndian.PutUint32(src[offset:], checksum)

			if bytes.Equal(src, original) {
				t.Fatal("fixture does not distinguish checksum byte order")
			}
			if err := decode(src); !errors.Is(err, ErrChecksumMismatch) {
				t.Fatalf("big-endian checksum: error = %v", err)
			}
		})
	}
}

func TestMetadataEncoderFailures(t *testing.T) {
	id := metadataIDForTest()
	tests := []struct {
		name   string
		size   int
		encode func([]byte) (int, error)
		want   error
	}{
		{"identity short", IdentitySize, func(dst []byte) (int, error) {
			return EncodeIdentity(dst, Identity{ModeStandalone, id})
		}, io.ErrShortBuffer},
		{"identity raft", IdentitySize, func(dst []byte) (int, error) {
			return EncodeIdentity(dst, Identity{ModeRaft, id})
		}, ErrUnsupportedMode},
		{"identity zero ID", IdentitySize, func(dst []byte) (int, error) {
			return EncodeIdentity(dst, Identity{Mode: ModeStandalone})
		}, ErrInvalidEncoding},
		{"semantics short", SemanticsSize, func(dst []byte) (int, error) {
			return EncodeSemantics(dst, Semantics{1, id})
		}, io.ErrShortBuffer},
		{"semantics profile", SemanticsSize, func(dst []byte) (int, error) {
			return EncodeSemantics(dst, Semantics{2, id})
		}, ErrUnsupportedProfile},
		{"semantics zero ID", SemanticsSize, func(dst []byte) (int, error) {
			return EncodeSemantics(dst, Semantics{ProfileID: 1})
		}, ErrInvalidEncoding},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			backing := bytes.Repeat([]byte{0xA5}, test.size+5)
			before := bytes.Clone(backing)

			// Spare capacity must not compensate for insufficient length.
			n, err := test.encode(backing[:test.size-1])
			if n != 0 || !errors.Is(err, test.want) {
				t.Fatalf("n = %d, error = %v", n, err)
			}
			if !bytes.Equal(backing, before) {
				t.Fatal("failed encoder modified destination")
			}
		})
	}
}

func TestMetadataDecodedOwnership(t *testing.T) {
	// An ID may contain zero bytes, provided it is not entirely zero.
	id := [16]byte{15: 1}

	var identityBuffer [IdentitySize]byte
	if _, err := EncodeIdentity(identityBuffer[:], Identity{
		Mode: ModeStandalone, DatabaseID: id,
	}); err != nil {
		t.Fatal(err)
	}
	identity, err := DecodeIdentity(identityBuffer[:])
	if err != nil {
		t.Fatal(err)
	}
	clear(identityBuffer[:])
	if identity.DatabaseID != id {
		t.Fatal("decoded identity aliases source")
	}

	var semanticsBuffer [SemanticsSize]byte
	if _, err := EncodeSemantics(semanticsBuffer[:], Semantics{
		ProfileID: 1, DatabaseID: id,
	}); err != nil {
		t.Fatal(err)
	}
	semantics, err := DecodeSemantics(semanticsBuffer[:])
	if err != nil {
		t.Fatal(err)
	}
	clear(semanticsBuffer[:])
	if semantics.DatabaseID != id {
		t.Fatal("decoded semantics aliases source")
	}
}

func TestMetadataCodecAllocations(t *testing.T) {
	identity := Identity{
		Mode: ModeStandalone, DatabaseID: metadataIDForTest(),
	}
	semantics := Semantics{
		ProfileID: 1, DatabaseID: metadataIDForTest(),
	}
	var identityBuffer [IdentitySize]byte
	var semanticsBuffer [SemanticsSize]byte

	allocations := testing.AllocsPerRun(100, func() {
		if _, err := EncodeIdentity(identityBuffer[:], identity); err != nil {
			panic(err)
		}
		if _, err := DecodeIdentity(identityBuffer[:]); err != nil {
			panic(err)
		}
		if _, err := EncodeSemantics(semanticsBuffer[:], semantics); err != nil {
			panic(err)
		}
		if _, err := DecodeSemantics(semanticsBuffer[:]); err != nil {
			panic(err)
		}
	})
	if allocations != 0 {
		t.Fatalf("allocations per codec sequence = %v, want 0", allocations)
	}
}

func FuzzDecodeIdentity(f *testing.F) {
	f.Add([]byte{})
	f.Add(identityBytesForTest(f))
	f.Add(make([]byte, IdentitySize))

	f.Fuzz(func(t *testing.T, src []byte) {
		value, err := DecodeIdentity(src)
		if err != nil {
			if value != (Identity{}) {
				t.Fatal("failed decoding returned nonzero identity")
			}
			return
		}

		var dst [IdentitySize]byte
		n, err := EncodeIdentity(dst[:], value)
		if err != nil || n != len(src) || !bytes.Equal(dst[:], src) {
			t.Fatalf("noncanonical round trip: n = %d, error = %v", n, err)
		}
	})
}

func FuzzDecodeSemantics(f *testing.F) {
	f.Add([]byte{})
	f.Add(semanticsBytesForTest(f))
	f.Add(make([]byte, SemanticsSize))

	f.Fuzz(func(t *testing.T, src []byte) {
		value, err := DecodeSemantics(src)
		if err != nil {
			if value != (Semantics{}) {
				t.Fatal("failed decoding returned nonzero semantics")
			}
			return
		}

		var dst [SemanticsSize]byte
		n, err := EncodeSemantics(dst[:], value)
		if err != nil || n != len(src) || !bytes.Equal(dst[:], src) {
			t.Fatalf("noncanonical round trip: n = %d, error = %v", n, err)
		}
	})
}

func metadataIDForTest() [16]byte {
	return [16]byte{
		1, 2, 3, 4, 5, 6, 7, 8,
		9, 10, 11, 12, 13, 14, 15, 16,
	}
}

func identityBytesForTest(t testing.TB) []byte {
	t.Helper()
	dst := make([]byte, IdentitySize)
	_, err := EncodeIdentity(dst, Identity{
		Mode: ModeStandalone, DatabaseID: metadataIDForTest(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return dst
}

func semanticsBytesForTest(t testing.TB) []byte {
	t.Helper()
	dst := make([]byte, SemanticsSize)
	_, err := EncodeSemantics(dst, Semantics{
		ProfileID: 1, DatabaseID: metadataIDForTest(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return dst
}

func setReferenceChecksum(dst []byte) {
	offset := len(dst) - 4
	binary.LittleEndian.PutUint32(
		dst[offset:], referenceCRC32C(dst[:offset]),
	)
}

// referenceCRC32C deliberately uses no lookup table or production helper.
func referenceCRC32C(src []byte) uint32 {
	checksum := ^uint32(0)
	for _, value := range src {
		checksum ^= uint32(value)
		for bit := 0; bit < 8; bit++ {
			if checksum&1 != 0 {
				checksum = (checksum >> 1) ^ uint32(0x82F63B78)
			} else {
				checksum >>= 1
			}
		}
	}
	return ^checksum
}
