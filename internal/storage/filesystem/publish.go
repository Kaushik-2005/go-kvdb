package filesystem

import (
	"errors"
	"fmt"
)

// ErrInvalidPublicationSource identifies an ineligible publication source.
var ErrInvalidPublicationSource = errors.New(
	"filesystem: invalid publication source",
)

// PublicationStage identifies the operation that failed.
//
// A stage does not establish which artifacts are durable after a failure.
type PublicationStage uint8

const (
	// PublicationSourceValidation covers source and name validation.
	PublicationSourceValidation PublicationStage = iota + 1

	// PublicationFileSync covers synchronization of initial file contents.
	PublicationFileSync

	// PublicationLink covers final-name hard-link creation and verification.
	PublicationLink

	// PublicationFirstDirectorySync establishes final-name durability.
	PublicationFirstDirectorySync

	// PublicationTempRemoval covers redundant temporary-name removal.
	PublicationTempRemoval

	// PublicationFinalDirectorySync establishes cleanup durability.
	PublicationFinalDirectorySync
)

// PublicationError preserves the failed stage and underlying cause.
type PublicationError struct {
	Stage PublicationStage
	Err   error
}

// Error describes the failed publication operation.
func (e *PublicationError) Error() string {
	if e == nil {
		return "filesystem: nil publication error"
	}
	return fmt.Sprintf(
		"filesystem: publication stage %d: %v", e.Stage, e.Err,
	)
}

// Unwrap preserves inspection of the underlying cause.
func (e *PublicationError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func publicationFailure(stage PublicationStage, cause error) error {
	return &PublicationError{
		Stage: stage,
		Err:   cause,
	}
}

func publicationSourceFailure(cause error) error {
	return publicationFailure(
		PublicationSourceValidation,
		errors.Join(ErrInvalidPublicationSource, cause),
	)
}
