//go:build linux

package filesystem

import (
	"fmt"

	"golang.org/x/sys/unix"
)

type publicationSyscalls struct {
	link   func(int, string, int, string, int) error
	unlink func(int, string, int) error
}

// PublishNew durably publishes an exclusively created file without replacement.
//
// The caller must first write and validate the complete initial contents.
// Publication performs file sync, hard-link creation, directory sync,
// temporary-name removal, and directory sync in that order.
//
// Each eligible source handle permits one publication attempt. Any failure
// preserves remaining artifacts without rollback. Success leaves temp open
// and usable under finalName.
//
// Concurrent external filesystem modification is unsupported.
func (d *Directory) PublishNew(temp *File, finalName string) error {
	return d.publishNew(temp, finalName, publicationSyscalls{
		link:   unix.Linkat,
		unlink: unix.Unlinkat,
	})
}

func (d *Directory) publishNew(
	temp *File,
	finalName string,
	calls publicationSyscalls,
) error {
	if !d.live() {
		return publicationSourceFailure(ErrClosed)
	}
	if !temp.live() {
		return publicationSourceFailure(ErrClosed)
	}
	if temp.directory != d || !temp.writable || !temp.created ||
		temp.publicationAttempted {
		return publicationSourceFailure(nil)
	}

	// Even a later validation failure consumes this eligible handle's attempt.
	temp.publicationAttempted = true

	if err := validateChildName(temp.name); err != nil {
		return publicationSourceFailure(err)
	}
	if err := validateChildName(finalName); err != nil {
		return publicationSourceFailure(err)
	}
	if temp.name == finalName {
		return publicationSourceFailure(nil)
	}

	source, err := temp.Info()
	if err != nil {
		return publicationSourceFailure(err)
	}
	if err := d.verifyPublicationName(temp.name, source.Identity); err != nil {
		return publicationSourceFailure(err)
	}

	if err := temp.Sync(); err != nil {
		return publicationFailure(PublicationFileSync, err)
	}

	// Recheck the source name before creating a new link to it.
	if err := d.verifyPublicationName(temp.name, source.Identity); err != nil {
		return publicationFailure(PublicationLink, err)
	}
	if err := calls.link(d.dirFD, temp.name, d.dirFD, finalName, 0); err != nil {
		return publicationFailure(
			PublicationLink,
			fmt.Errorf("link %q to %q: %w", temp.name, finalName, err),
		)
	}
	if err := d.verifyPublicationName(finalName, source.Identity); err != nil {
		return publicationFailure(PublicationLink, err)
	}

	if err := d.Sync(); err != nil {
		return publicationFailure(PublicationFirstDirectorySync, err)
	}

	// Never remove the temporary name unless both names still identify
	// the validated source. This is defensive verification, not atomic
	// protection against concurrent external replacement.
	if err := d.verifyPublicationName(finalName, source.Identity); err != nil {
		return publicationFailure(PublicationTempRemoval, err)
	}
	if err := d.verifyPublicationName(temp.name, source.Identity); err != nil {
		return publicationFailure(PublicationTempRemoval, err)
	}
	if err := calls.unlink(d.dirFD, temp.name, 0); err != nil {
		return publicationFailure(
			PublicationTempRemoval,
			fmt.Errorf("remove publication temporary name %q: %w", temp.name, err),
		)
	}

	if err := d.Sync(); err != nil {
		return publicationFailure(PublicationFinalDirectorySync, err)
	}

	temp.name = finalName
	return nil
}

func (d *Directory) verifyPublicationName(
	name string,
	expected FileIdentity,
) error {
	current, err := d.StatRegular(name)
	if err != nil {
		return err
	}
	if !current.Identity.Same(expected) {
		return ErrIdentityMismatch
	}
	return nil
}
