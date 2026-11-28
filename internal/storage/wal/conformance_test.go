package wal_test

import (
	"testing"

	"go-kvdb/internal/storage"
	"go-kvdb/internal/storage/wal"
)

func TestStandaloneModeAgreement(t *testing.T) {
	if uint8(storage.ModeStandalone) != wal.StandaloneMode {
		t.Fatal("metadata and WAL standalone mode identifiers disagree")
	}
}
