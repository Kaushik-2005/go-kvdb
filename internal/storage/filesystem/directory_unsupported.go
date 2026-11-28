//go:build !linux

package filesystem

// ReadEntries reports unsupported persistent storage without inspecting files.
func (d *Directory) ReadEntries(maxEntries uint64) ([]string, error) {
	return nil, ErrUnsupportedPlatform
}

// StatRegular reports unsupported persistent storage.
func (d *Directory) StatRegular(name string) (FileInfo, error) {
	return FileInfo{}, ErrUnsupportedPlatform
}

// OpenRegular reports unsupported persistent storage.
func (d *Directory) OpenRegular(
	name string,
	access AccessMode,
) (*File, error) {
	return nil, ErrUnsupportedPlatform
}

// CreateExclusive reports unsupported persistent storage.
func (d *Directory) CreateExclusive(name string) (*File, error) {
	return nil, ErrUnsupportedPlatform
}

// RemoveRegular reports unsupported persistent storage.
func (d *Directory) RemoveRegular(
	name string,
	expected FileIdentity,
) error {
	return ErrUnsupportedPlatform
}
