//go:build !linux

package filesystem

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestAcquireDirectoryUnsupported(t *testing.T) {
	path := t.TempDir()

	directory, err := AcquireDirectory(path)
	if directory != nil || !errors.Is(err, ErrUnsupportedPlatform) {
		t.Fatalf("directory=%v error=%v", directory, err)
	}
	if _, err := os.Lstat(filepath.Join(path, "LOCK")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unsupported acquisition modified directory: %v", err)
	}

	var zero Directory
	if err := zero.Close(); err != nil {
		t.Fatal(err)
	}
	var absent *Directory
	if err := absent.Close(); err != nil {
		t.Fatal(err)
	}
}
