//go:build !linux

package filesystem

import (
	"errors"
	"testing"
)

func TestPublishNewUnsupported(t *testing.T) {
	var directory Directory

	err := directory.PublishNew(nil, "final")
	var publicationError *PublicationError
	if !errors.As(err, &publicationError) ||
		publicationError.Stage != PublicationSourceValidation ||
		!errors.Is(err, ErrUnsupportedPlatform) {
		t.Fatalf("unexpected publication error: %v", err)
	}
}
