package storage

import (
	"errors"
	"strings"
	"testing"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage/wal"
)

func TestDefaultStorageOptionsHaveNoResourceEffects(t *testing.T) {
	budget := storageBudgetForTest(t, 7, 1)
	existing, err := budget.Acquire(7)
	if err != nil {
		t.Fatal(err)
	}
	defer existing.Release()

	got := DefaultOptions(budget)
	want := Options{
		SegmentTarget:         67108864,
		MaxSegments:           64,
		MaxWALBytes:           4294967296,
		MaxDirectoryEntries:   128,
		MaxTemporaryArtifacts: 16,
		Budget:                budget,
	}
	if got != want || budget.UsedBytes() != 7 || budget.Outstanding() != 1 {
		t.Fatal("defaults changed configuration or resource ownership")
	}
	if err := validateOptions(got); err != nil {
		t.Fatal(err)
	}
	if err := validateOptions(DefaultOptions(nil)); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("nil budget: %v", err)
	}
}

func TestStorageAndWriterOptionConstraintsAgree(t *testing.T) {
	budget := storageBudgetForTest(t, wal.MinSegmentTarget, 2)
	for _, mutate := range []func(*Options){
		func(o *Options) { o.SegmentTarget = wal.MinSegmentTarget - 1 },
		func(o *Options) { o.SegmentTarget = ^uint64(0) },
		func(o *Options) { o.MaxSegments = 0 },
		func(o *Options) { o.MaxSegments = ^uint64(0) },
		func(o *Options) { o.MaxWALBytes = 0 },
		func(o *Options) { o.MaxDirectoryEntries = 0 },
		func(o *Options) { o.MaxDirectoryEntries = ^uint64(0) },
		func(o *Options) { o.MaxTemporaryArtifacts = 0 },
		func(o *Options) { o.Budget = nil },
	} {
		opts := DefaultOptions(budget)
		mutate(&opts)
		if err := validateOptions(opts); !errors.Is(err, ErrInvalidOptions) {
			t.Fatalf("storage accepted invalid options: %v", err)
		}
		preparation, err := wal.PrepareStandaloneWriter(opts.writerOptions())
		if preparation != nil {
			preparation.Close()
			t.Fatal("writer accepted storage-rejected options")
		}
		if !errors.Is(err, wal.ErrInvalidWriterOptions) {
			t.Fatalf("writer validation disagreed: %v", err)
		}
	}
	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("configuration validation leaked accounting")
	}
}

func TestArtifactNameClassification(t *testing.T) {
	token := strings.Repeat("0", 32)
	tests := []struct {
		name string
		want artifactName
	}{
		{"LOCK", artifactName{kind: artifactLock}},
		{"IDENTITY", artifactName{kind: artifactIdentity}},
		{"SEMANTICS", artifactName{kind: artifactSemantics}},
		{"00000000000000000001.wal", artifactName{
			kind: artifactSegment, number: 1,
		}},
		{"18446744073709551615.wal", artifactName{
			kind: artifactSegment, number: ^uint64(0),
		}},
		{".identity-" + token + ".tmp", artifactName{
			kind: artifactIdentityTemporary, finalName: "IDENTITY",
		}},
		{".semantics-" + token + ".tmp", artifactName{
			kind: artifactSemanticsTemporary, finalName: "SEMANTICS",
		}},
		{".segment-00000000000000000001-" + token + ".tmp", artifactName{
			kind: artifactSegmentTemporary, number: 1,
			finalName: "00000000000000000001.wal",
		}},
	}
	for _, test := range tests {
		got, err := classifyArtifactName(test.name)
		if err != nil || got != test.want {
			t.Fatalf("name=%q got=%+v error=%v", test.name, got, err)
		}
	}

	for _, name := range []string{
		"", "lock", "../IDENTITY", "notes.txt", "1.wal",
		"00000000000000000000.wal",
		"18446744073709551616.wal",
		"00000000000000000001.WAL",
	} {
		got, err := classifyArtifactName(name)
		if got != (artifactName{}) || !errors.Is(err, ErrUnexpectedArtifact) {
			t.Fatalf("unknown name=%q got=%+v error=%v", name, got, err)
		}
	}

	for _, name := range []string{
		".identity-short.tmp",
		".identity-" + strings.Repeat("A", 32) + ".tmp",
		".semantics-" + strings.Repeat("0", 31) + ".tmp",
		".segment-00000000000000000000-" + token + ".tmp",
		".segment-18446744073709551616-" + token + ".tmp",
		".segment-00000000000000000001_" + token + ".tmp",
		".segment-00000000000000000001-" + token + ".TMP",
	} {
		got, err := classifyArtifactName(name)
		if got != (artifactName{}) ||
			!errors.Is(err, ErrInvalidTemporaryArtifact) {
			t.Fatalf("temporary=%q got=%+v error=%v", name, got, err)
		}
	}
}

func TestDirectoryPresencePolicy(t *testing.T) {
	for mask := 0; mask < 16; mask++ {
		inventory := &directoryInventory{
			lockPresent: true,
			entryCount:  1,
		}
		if mask&1 != 0 {
			inventory.identity = &artifactFile{name: "IDENTITY"}
			inventory.entryCount++
		}
		if mask&2 != 0 {
			inventory.semantics = &artifactFile{name: "SEMANTICS"}
			inventory.entryCount++
		}
		if mask&4 != 0 {
			inventory.segments = []segmentArtifact{{number: 1}}
			inventory.entryCount++
		}
		if mask&8 != 0 {
			inventory.temporaries = []temporaryArtifact{{finalName: "IDENTITY"}}
			inventory.entryCount++
		}

		initErr := inventory.checkInitializationEmpty()
		recoveryErr := inventory.checkRecoveryPresence()
		if mask == 0 {
			if initErr != nil || !errors.Is(recoveryErr, ErrUninitialized) {
				t.Fatalf("LOCK-only directory: init=%v recovery=%v",
					initErr, recoveryErr)
			}
			continue
		}
		if !errors.Is(initErr, ErrAlreadyInitialized) {
			t.Fatalf("mask=%d accepted initialization", mask)
		}
		if mask&7 == 7 {
			if recoveryErr != nil {
				t.Fatalf("required names present: %v", recoveryErr)
			}
		} else if !errors.Is(recoveryErr, ErrIncompleteInitialization) {
			t.Fatalf("mask=%d recovery error=%v", mask, recoveryErr)
		}
	}

	var absent *directoryInventory
	if !errors.Is(absent.checkInitializationEmpty(), ErrUnexpectedArtifact) ||
		!errors.Is(absent.checkRecoveryPresence(), ErrUnexpectedArtifact) {
		t.Fatal("nil inventory was accepted")
	}
}

func FuzzClassifyArtifactName(f *testing.F) {
	f.Add("")
	f.Add("IDENTITY")
	f.Add("00000000000000000001.wal")
	f.Add(".identity-" + strings.Repeat("0", 32) + ".tmp")
	f.Add(".segment-00000000000000000001-" + strings.Repeat("a", 32) + ".tmp")

	f.Fuzz(func(t *testing.T, name string) {
		if len(name) > 256 {
			t.Skip()
		}
		classification, err := classifyArtifactName(name)
		if err != nil {
			if classification != (artifactName{}) {
				t.Fatal("failed classification returned a partial value")
			}
			return
		}
		if classification.kind < artifactLock ||
			classification.kind > artifactSegmentTemporary {
			t.Fatal("invalid successful classification")
		}
		if classification.kind == artifactSegment {
			var dst [wal.SegmentNameSize]byte
			if _, err := wal.FormatSegmentName(dst[:], classification.number); err != nil || string(dst[:]) != name {
				t.Fatal("noncanonical segment classification")
			}
		}
		if isTemporaryKind(classification.kind) {
			final, err := classifyArtifactName(classification.finalName)
			if err != nil ||
				(final.kind != artifactIdentity &&
					final.kind != artifactSemantics &&
					final.kind != artifactSegment) {
				t.Fatal("temporary artifact has an invalid final target")
			}
		}
	})
}

func storageBudgetForTest(
	t testing.TB,
	bytes uint64,
	reservations uint64,
) *resource.Budget {
	t.Helper()
	budget, err := resource.NewBudget(bytes, reservations)
	if err != nil {
		t.Fatal(err)
	}
	return budget
}
