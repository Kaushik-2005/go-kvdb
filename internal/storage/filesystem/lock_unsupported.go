//go:build !linux

package filesystem

// AcquireDirectory reports that persistent storage is unavailable here.
// It does not inspect or modify path.
func AcquireDirectory(path string) (*Directory, error) {
	return nil, ErrUnsupportedPlatform
}
