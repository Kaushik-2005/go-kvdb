//go:build linux

package wal

import (
	"context"
	"errors"
	"io"
	"testing"

	"go-kvdb/internal/storage/filesystem"
)

func TestScanStandaloneCallbackFailureAndCancellation(t *testing.T) {
	for _, mode := range []string{"callback", "cancel-before", "cancel-callback"} {
		t.Run(mode, func(t *testing.T) {
			fixture := newScannerFixture(t, scanSegmentBytes(t, 1, 1, 1, 2))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			injected := errors.New("callback failure")
			if mode == "cancel-before" {
				cancel()
			}
			calls := 0
			result, err := ScanStandalone(
				ctx, fixture.dir, fixture.names, fixture.opts,
				func(CommandRecordView) error {
					calls++
					if mode == "callback" {
						return injected
					}
					cancel()
					return nil
				},
			)
			want := context.Canceled
			if mode == "callback" {
				want = injected
			}
			if result != nil || !errors.Is(err, want) {
				t.Fatalf("result=%v error=%v", result, err)
			}
			wantCalls := 1
			if mode == "cancel-before" {
				wantCalls = 0
			}
			if calls != wantCalls {
				t.Fatalf("callbacks=%d want=%d", calls, wantCalls)
			}
			fixture.assertClean(t)
		})
	}
}

func TestScanStandaloneIOFailures(t *testing.T) {
	injected := errors.New("injected non-EOF read failure")
	for _, mode := range []string{
		"early-eof", "short-nil", "non-eof", "joined-eof", "growth",
	} {
		t.Run(mode, func(t *testing.T) {
			fixture := newScannerFixture(t, scanSegmentBytes(t, 1, 1, 1))
			access := directoryScanAccess(fixture.dir)
			open := access.open
			opens := 0
			access.open = func(name string) (scanFile, error) {
				file, err := open(name)
				if err != nil {
					return nil, err
				}
				opens++
				if opens != 2 {
					return file, nil
				}
				return &scannerFaultFile{
					scanFile: file,
					read: func(dst []byte, offset int64) (int, error) {
						if mode == "growth" {
							if offset == SegmentPrefixSize+MinCommandRecordSize {
								dst[0] = 1
								return 1, nil
							}
						} else if offset == SegmentPrefixSize {
							switch mode {
							case "early-eof":
								return 0, io.EOF
							case "short-nil":
								return 1, nil
							case "non-eof":
								return 0, injected
							case "joined-eof":
								return 0, errors.Join(io.EOF, injected)
							}
						}
						return file.ReadAt(dst, offset)
					},
				}, nil
			}

			result, err := scanStandalone(
				context.Background(), access, fixture.names, fixture.opts,
				func(CommandRecordView) error { return nil },
			)
			want := ErrSegmentChanged
			if mode == "non-eof" || mode == "joined-eof" {
				want = injected
			}
			if result != nil || !errors.Is(err, want) {
				t.Fatalf("result=%v error=%v", result, err)
			}
			fixture.assertClean(t)
		})
	}
}

func TestScanStandaloneCloseFailurePreservesPrimaryCause(t *testing.T) {
	fixture := newScannerFixture(t, scanSegmentBytes(t, 1, 1, 1))
	access := directoryScanAccess(fixture.dir)
	open := access.open
	closeFailure := errors.New("injected close failure")
	callbackFailure := errors.New("injected callback failure")
	opens := 0

	access.open = func(name string) (scanFile, error) {
		file, err := open(name)
		if err != nil {
			return nil, err
		}
		opens++
		if opens != 2 {
			return file, nil
		}
		return &scannerFaultFile{
			scanFile: file,
			close: func() error {
				return errors.Join(file.Close(), closeFailure)
			},
		}, nil
	}

	result, err := scanStandalone(
		context.Background(), access, fixture.names, fixture.opts,
		func(CommandRecordView) error { return callbackFailure },
	)
	if result != nil || !errors.Is(err, closeFailure) ||
		!errors.Is(err, callbackFailure) {
		t.Fatalf("result=%v error=%v", result, err)
	}
	fixture.assertClean(t)
}

func TestScanStandaloneSuccessfulReplayStillFailsOnClose(t *testing.T) {
	fixture := newScannerFixture(t, scanSegmentBytes(t, 1, 1, 1))
	access := directoryScanAccess(fixture.dir)
	open := access.open
	injected := errors.New("stream close failure")
	opens := 0

	access.open = func(name string) (scanFile, error) {
		file, err := open(name)
		if err != nil {
			return nil, err
		}
		opens++
		if opens == 2 {
			return &scannerFaultFile{
				scanFile: file,
				close: func() error {
					return errors.Join(file.Close(), injected)
				},
			}, nil
		}
		return file, nil
	}
	calls := 0
	result, err := scanStandalone(
		context.Background(), access, fixture.names, fixture.opts,
		func(CommandRecordView) error {
			calls++
			return nil
		},
	)
	if result != nil || !errors.Is(err, injected) || calls != 1 {
		t.Fatalf("result=%v error=%v callbacks=%d", result, err, calls)
	}
	fixture.assertClean(t)
}

func TestScanStandalonePublishedNameRevalidation(t *testing.T) {
	fixture := newScannerFixture(t, scanSegmentBytes(t, 1, 1, 1))
	access := directoryScanAccess(fixture.dir)
	stat := access.stat
	changed := false
	access.stat = func(name string) (filesystem.FileInfo, error) {
		info, err := stat(name)
		if changed && err == nil {
			info.Identity = filesystem.FileIdentity{}
		}
		return info, err
	}

	result, err := scanStandalone(
		context.Background(), access, fixture.names, fixture.opts,
		func(CommandRecordView) error {
			changed = true
			return nil
		},
	)
	if result != nil || !errors.Is(err, ErrSegmentChanged) {
		t.Fatalf("result=%v error=%v", result, err)
	}
	fixture.assertClean(t)
}

func TestScanStandaloneDescriptorSizeRevalidation(t *testing.T) {
	fixture := newScannerFixture(t, scanSegmentBytes(t, 1, 1, 1))
	access := directoryScanAccess(fixture.dir)
	open := access.open
	opens := 0
	access.open = func(name string) (scanFile, error) {
		file, err := open(name)
		if err != nil {
			return nil, err
		}
		opens++
		if opens != 2 {
			return file, nil
		}
		infoCalls := 0
		return &scannerFaultFile{
			scanFile: file,
			info: func() (filesystem.FileInfo, error) {
				infoCalls++
				info, err := file.Info()
				if infoCalls == 2 && err == nil {
					info.Size--
				}
				return info, err
			},
		}, nil
	}

	result, err := scanStandalone(
		context.Background(), access, fixture.names, fixture.opts,
		func(CommandRecordView) error { return nil },
	)
	if result != nil || !errors.Is(err, ErrSegmentChanged) {
		t.Fatalf("result=%v error=%v", result, err)
	}
	fixture.assertClean(t)
}

func TestScanCommandIndexExhaustion(t *testing.T) {
	const maximum = ^uint64(0)
	for _, extra := range []bool{false, true} {
		body := scanSegmentBytes(t, 1, maximum, maximum)
		if extra {
			body = append(body, 1)
		}
		fixture := newScannerFixture(t, body)
		file, err := fixture.dir.OpenRegular(
			fixture.names[0], filesystem.AccessReadOnly,
		)
		if err != nil {
			t.Fatal(err)
		}
		info, err := file.Info()
		if err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
		segment := SegmentInfo{
			Name:              fixture.names[0],
			Number:            1,
			Identity:          info.Identity,
			ObservedSize:      info.Size,
			FirstCommandIndex: maximum,
			ValidatedEnd:      SegmentPrefixSize,
		}
		index := scanIndex{next: maximum, last: maximum - 1}
		calls := 0
		tail, err := scanCommands(
			context.Background(), file, &segment, true, &index,
			make([]byte, MaxCommandRecordSize),
			func(CommandRecordView) error {
				calls++
				return nil
			},
		)
		if extra {
			if !errors.Is(err, ErrIndexExhausted) {
				t.Fatal(err)
			}
		} else if err != nil {
			t.Fatal(err)
		}
		if tail != nil || calls != 1 || !index.exhausted ||
			index.last != maximum || index.next != maximum {
			t.Fatal("index wrapped or maximum record was not applied once")
		}
		if err := index.check(1); !errors.Is(err, ErrIndexExhausted) {
			t.Fatal("exhausted counter accepted additional history")
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		fixture.assertClean(t)
	}
}

type scannerFaultFile struct {
	scanFile
	read  func([]byte, int64) (int, error)
	info  func() (filesystem.FileInfo, error)
	close func() error
}

func (file *scannerFaultFile) ReadAt(dst []byte, offset int64) (int, error) {
	if file.read != nil {
		return file.read(dst, offset)
	}
	return file.scanFile.ReadAt(dst, offset)
}

func (file *scannerFaultFile) Info() (filesystem.FileInfo, error) {
	if file.info != nil {
		return file.info()
	}
	return file.scanFile.Info()
}

func (file *scannerFaultFile) Close() error {
	if file.close != nil {
		return file.close()
	}
	return file.scanFile.Close()
}
