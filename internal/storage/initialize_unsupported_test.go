//go:build !linux

package storage

import (
	"context"
	"errors"
	"os"
	"testing"

	"go-kvdb/internal/storage/filesystem"
	"go-kvdb/internal/storage/wal"
)

func TestInitializationUnsupportedPlatform(t *testing.T) {
	path := t.TempDir()
	budget := storageBudgetForTest(
		t, wal.MinSegmentTarget+initializationScratchSize, 3,
	)
	storage, err := InitializeStandalone(
		context.Background(), path, DefaultOptions(budget),
	)
	if storage != nil || !errors.Is(err, filesystem.ErrUnsupportedPlatform) {
		t.Fatalf("storage=%v error=%v", storage, err)
	}
	entries, err := os.ReadDir(path)
	if err != nil || len(entries) != 0 {
		t.Fatalf("entries=%v error=%v", entries, err)
	}
	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("unsupported initialization changed accounting")
	}
}
