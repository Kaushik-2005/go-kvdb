package server

import (
	"errors"
	"testing"

	"go-kvdb/internal/resource"
	"go-kvdb/internal/storage"
)

func TestDefaultStandaloneOptions(t *testing.T) {
	got := DefaultStandaloneOptions()
	want := StandaloneOptions{
		SegmentTarget:           67108864,
		MaxSegments:             64,
		MaxWALBytes:             4294967296,
		MaxDirectoryEntries:     128,
		MaxTemporaryArtifacts:   16,
		MaxOwnedBytes:           285212672,
		MaxReservations:         262144,
		MaxOutstandingResponses: 16,
	}
	if got != want {
		t.Fatalf("defaults=%+v want=%+v", got, want)
	}
	if err := validateStandaloneOptions(got); err != nil {
		t.Fatal(err)
	}
}

func TestStandaloneOptionsRejectInvalidLimits(t *testing.T) {
	tests := []struct {
		name   string
		change func(*StandaloneOptions)
	}{
		{"small segment", func(o *StandaloneOptions) {
			o.SegmentTarget = minimumStandaloneSegmentTarget - 1
		}},
		{"overflowing segment", func(o *StandaloneOptions) {
			o.SegmentTarget = ^uint64(0)
		}},
		{"zero segments", func(o *StandaloneOptions) { o.MaxSegments = 0 }},
		{"overflowing segments", func(o *StandaloneOptions) {
			o.MaxSegments = ^uint64(0)
		}},
		{"zero WAL bytes", func(o *StandaloneOptions) { o.MaxWALBytes = 0 }},
		{"zero directory entries", func(o *StandaloneOptions) {
			o.MaxDirectoryEntries = 0
		}},
		{"overflowing directory entries", func(o *StandaloneOptions) {
			o.MaxDirectoryEntries = ^uint64(0)
		}},
		{"zero temporary artifacts", func(o *StandaloneOptions) {
			o.MaxTemporaryArtifacts = 0
		}},
		{"zero owned bytes", func(o *StandaloneOptions) { o.MaxOwnedBytes = 0 }},
		{"zero reservations", func(o *StandaloneOptions) {
			o.MaxReservations = 0
		}},
		{"zero responses", func(o *StandaloneOptions) {
			o.MaxOutstandingResponses = 0
		}},
		{"overflowing response registry", func(o *StandaloneOptions) {
			o.MaxOutstandingResponses = ^uint64(0)
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			opts := DefaultStandaloneOptions()
			test.change(&opts)
			if err := validateStandaloneOptions(opts); !errors.Is(
				err, ErrInvalidStandaloneOptions,
			) {
				t.Fatal(err)
			}
		})
	}
	if err := validateStandaloneOptions(StandaloneOptions{}); !errors.Is(
		err, ErrInvalidStandaloneOptions,
	) {
		t.Fatal(err)
	}
}

func TestStandaloneStorageOptionsBorrowSharedBudget(t *testing.T) {
	budget, err := resource.NewBudget(1024, 4)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := budget.Acquire(19)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()

	opts := DefaultStandaloneOptions()
	got := opts.storageOptions(budget)
	want := storage.DefaultOptions(budget)
	if got != want || got.Budget != budget {
		t.Fatalf("storage options=%+v want=%+v", got, want)
	}
	if budget.UsedBytes() != 19 || budget.Outstanding() != 1 {
		t.Fatal("option conversion changed shared accounting")
	}
}
