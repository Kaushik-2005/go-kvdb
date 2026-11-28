//go:build !linux

package filesystem

// PublishNew reports unsupported persistence without modifying artifacts.
func (d *Directory) PublishNew(temp *File, finalName string) error {
	return publicationFailure(
		PublicationSourceValidation, ErrUnsupportedPlatform,
	)
}
