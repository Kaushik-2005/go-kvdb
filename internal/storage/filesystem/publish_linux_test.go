//go:build linux

package filesystem

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const (
	publicationTempName  = ".publication-test.tmp"
	publicationFinalName = "published"
	publicationContents  = "complete initial contents"
)

func TestPublishNewSuccess(t *testing.T) {
	path := t.TempDir()
	directory := acquireForTest(t, path)
	temp := publicationFileForTest(t, directory)
	before, err := temp.Info()
	if err != nil {
		t.Fatal(err)
	}

	var trace []PublicationStage
	calls := tracePublication(
		directory, temp, &trace, 0, nil,
	)

	if err := directory.publishNew(temp, publicationFinalName, calls); err != nil {
		t.Fatal(err)
	}
	want := []PublicationStage{
		PublicationFileSync,
		PublicationLink,
		PublicationFirstDirectorySync,
		PublicationTempRemoval,
		PublicationFinalDirectorySync,
	}
	if !reflect.DeepEqual(trace, want) {
		t.Fatalf("trace=%v want=%v", trace, want)
	}

	assertPublicationArtifacts(t, path, false, true)
	if temp.name != publicationFinalName || !temp.live() ||
		!temp.publicationAttempted || directory.children != 1 {
		t.Fatal("successful publication changed handle ownership incorrectly")
	}

	final, err := directory.StatRegular(publicationFinalName)
	if err != nil || !final.Identity.Same(before.Identity) {
		t.Fatalf("final identity=%+v error=%v", final, err)
	}

	// The existing handle remains usable after publication.
	if n, err := temp.WriteAt(
		[]byte("!"), int64(len(publicationContents)),
	); n != 1 || err != nil {
		t.Fatalf("write after publication: n=%d error=%v", n, err)
	}

	traceLength := len(trace)
	assertPublicationError(
		t, directory.PublishNew(temp, "another"),
		PublicationSourceValidation, ErrInvalidPublicationSource,
	)
	if len(trace) != traceLength {
		t.Fatal("repeated publication performed persistence operations")
	}
}

func TestPublishNewPublicEntryPoint(t *testing.T) {
	path := t.TempDir()
	directory := acquireForTest(t, path)
	temp := publicationFileForTest(t, directory)

	if err := directory.PublishNew(temp, publicationFinalName); err != nil {
		t.Fatal(err)
	}
	assertPublicationArtifacts(t, path, false, true)
}

func TestPublishNewFailureStages(t *testing.T) {
	for _, stage := range []PublicationStage{
		PublicationFileSync,
		PublicationLink,
		PublicationFirstDirectorySync,
		PublicationTempRemoval,
		PublicationFinalDirectorySync,
	} {
		t.Run(strconv.Itoa(int(stage)), func(t *testing.T) {
			path := t.TempDir()
			directory := acquireForTest(t, path)
			temp := publicationFileForTest(t, directory)
			injected := errors.New("injected publication failure")

			var trace []PublicationStage
			calls := tracePublication(
				directory, temp, &trace, stage, injected,
			)

			err := directory.publishNew(temp, publicationFinalName, calls)
			assertPublicationError(t, err, stage, injected)

			wantTrace := []PublicationStage{
				PublicationFileSync,
				PublicationLink,
				PublicationFirstDirectorySync,
				PublicationTempRemoval,
				PublicationFinalDirectorySync,
			}
			// FileSync is numeric stage 2 and trace index 0.
			wantTrace = wantTrace[:int(stage-PublicationFileSync)+1]
			if !reflect.DeepEqual(trace, wantTrace) {
				t.Fatalf("trace=%v want=%v", trace, wantTrace)
			}

			tempExists := stage != PublicationFinalDirectorySync
			finalExists := stage >= PublicationFirstDirectorySync
			assertPublicationArtifacts(t, path, tempExists, finalExists)

			if !temp.live() || directory.children != 1 {
				t.Fatal("failed publication lost handle ownership")
			}
			traceLength := len(trace)
			assertPublicationError(
				t,
				directory.publishNew(temp, "retry", calls),
				PublicationSourceValidation,
				ErrInvalidPublicationSource,
			)
			if len(trace) != traceLength {
				t.Fatal("failed publication was retried")
			}
		})
	}
}

func TestPublishNewInvalidSources(t *testing.T) {
	for _, kind := range []string{
		"nil", "closed", "read-only", "reopened", "foreign",
		"missing", "replacement", "symlink", "same-name", "invalid-final",
	} {
		t.Run(kind, func(t *testing.T) {
			path := t.TempDir()
			directory := acquireForTest(t, path)
			original := publicationFileForTest(t, directory)
			source := original
			finalName := publicationFinalName

			switch kind {
			case "nil":
				source = nil
			case "closed":
				if err := source.Close(); err != nil {
					t.Fatal(err)
				}
			case "read-only", "reopened":
				access := AccessReadOnly
				if kind == "reopened" {
					access = AccessReadWrite
				}
				var err error
				source, err = directory.OpenRegular(publicationTempName, access)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := source.Close(); err != nil {
						t.Error(err)
					}
				})
			case "foreign":
				owner := acquireForTest(t, t.TempDir())
				source = publicationFileForTest(t, owner)
			case "missing":
				if err := os.Remove(filepath.Join(path, publicationTempName)); err != nil {
					t.Fatal(err)
				}
			case "replacement", "symlink":
				if err := os.Rename(
					filepath.Join(path, publicationTempName),
					filepath.Join(path, "saved-original"),
				); err != nil {
					t.Fatal(err)
				}
				if kind == "replacement" {
					if err := os.WriteFile(
						filepath.Join(path, publicationTempName),
						[]byte("replacement"), 0600,
					); err != nil {
						t.Fatal(err)
					}
				} else if err := os.Symlink(
					"saved-original", filepath.Join(path, publicationTempName),
				); err != nil {
					t.Fatal(err)
				}
			case "same-name":
				finalName = publicationTempName
			case "invalid-final":
				finalName = "../outside"
			}

			directory.syncFD = func(int) error {
				t.Fatal("invalid source caused directory synchronization")
				return nil
			}
			if source != nil {
				source.ops.sync = func(int) error {
					t.Fatal("invalid source caused file synchronization")
					return nil
				}
			}
			calls := publicationSyscalls{
				link: func(int, string, int, string, int) error {
					t.Fatal("invalid source caused linking")
					return nil
				},
				unlink: func(int, string, int) error {
					t.Fatal("invalid source caused removal")
					return nil
				},
			}

			assertPublicationError(
				t, directory.publishNew(source, finalName, calls),
				PublicationSourceValidation, ErrInvalidPublicationSource,
			)
			if _, err := os.Lstat(filepath.Join(path, publicationFinalName)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("invalid publication created final name: %v", err)
			}
			if kind == "foreign" && source.publicationAttempted {
				t.Fatal("foreign directory consumed source publication attempt")
			}
			if (kind == "same-name" || kind == "invalid-final") &&
				!source.publicationAttempted {
				t.Fatal("eligible source did not consume its failed attempt")
			}
		})
	}
}

func TestPublishNewDestinationCollision(t *testing.T) {
	path := t.TempDir()
	directory := acquireForTest(t, path)
	temp := publicationFileForTest(t, directory)
	destination := filepath.Join(path, publicationFinalName)
	marker := []byte("existing destination")

	if err := os.WriteFile(destination, marker, 0600); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(destination)
	if err != nil {
		t.Fatal(err)
	}

	assertPublicationError(
		t, directory.PublishNew(temp, publicationFinalName),
		PublicationLink, fs.ErrExist,
	)

	after, err := os.Stat(destination)
	if err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(destination)
	if err != nil || !bytes.Equal(content, marker) ||
		!os.SameFile(before, after) {
		t.Fatalf("destination changed: content=%q error=%v", content, err)
	}
	if _, err := os.Stat(filepath.Join(path, publicationTempName)); err != nil {
		t.Fatal("collision removed temporary name")
	}
}

func TestPublishNewUnsupportedHardLinks(t *testing.T) {
	path := t.TempDir()
	directory := acquireForTest(t, path)
	temp := publicationFileForTest(t, directory)

	calls := publicationSyscalls{
		link: func(int, string, int, string, int) error {
			return unix.EOPNOTSUPP
		},
		unlink: func(int, string, int) error {
			t.Fatal("unsupported link triggered removal")
			return nil
		},
	}

	assertPublicationError(
		t, directory.publishNew(temp, publicationFinalName, calls),
		PublicationLink, unix.EOPNOTSUPP,
	)
	assertPublicationArtifacts(t, path, true, false)
}

func TestPublishNewNamespaceErrorAfterMutation(t *testing.T) {
	for _, operation := range []string{"link", "unlink"} {
		t.Run(operation, func(t *testing.T) {
			path := t.TempDir()
			directory := acquireForTest(t, path)
			temp := publicationFileForTest(t, directory)
			injected := errors.New("error after namespace mutation")

			calls := publicationSyscalls{
				link:   unix.Linkat,
				unlink: unix.Unlinkat,
			}
			stage := PublicationLink
			if operation == "link" {
				calls.link = func(
					oldFD int, oldName string,
					newFD int, newName string, flags int,
				) error {
					if err := unix.Linkat(oldFD, oldName, newFD, newName, flags); err != nil {
						return err
					}
					return injected
				}
			} else {
				stage = PublicationTempRemoval
				calls.unlink = func(fd int, name string, flags int) error {
					if err := unix.Unlinkat(fd, name, flags); err != nil {
						return err
					}
					return injected
				}
			}

			assertPublicationError(
				t, directory.publishNew(temp, publicationFinalName, calls),
				stage, injected,
			)
			assertPublicationArtifacts(t, path, operation == "link", true)
		})
	}
}

func TestPublicationInterruptedProcesses(t *testing.T) {
	for _, stage := range []PublicationStage{
		PublicationFileSync,
		PublicationLink,
		PublicationFirstDirectorySync,
		PublicationTempRemoval,
		PublicationFinalDirectorySync,
	} {
		t.Run(strconv.Itoa(int(stage)), func(t *testing.T) {
			path := t.TempDir()
			ctx, cancel := context.WithTimeout(
				context.Background(), 20*time.Second,
			)
			defer cancel()

			command := exec.CommandContext(
				ctx, os.Args[0],
				"-test.run=^TestPublicationCrashHelper$",
				"--", path,
			)
			command.Env = append(
				os.Environ(),
				"GOKVDB_PUBLICATION_CRASH_STAGE="+strconv.Itoa(int(stage)),
			)
			output, err := command.CombinedOutput()

			var exitError *exec.ExitError
			if !errors.As(err, &exitError) || exitError.ExitCode() != 77 {
				t.Fatalf("helper error=%v output=%s", err, output)
			}

			tempExists := stage < PublicationTempRemoval
			finalExists := stage >= PublicationLink
			assertPublicationArtifacts(t, path, tempExists, finalExists)

			// Process termination must release ownership independently
			// of whether publication completed.
			acquireForTest(t, path)
		})
	}
}

// TestPublicationCrashHelper terminates without executing deferred cleanup.
func TestPublicationCrashHelper(t *testing.T) {
	text := os.Getenv("GOKVDB_PUBLICATION_CRASH_STAGE")
	if text == "" {
		t.Skip("subprocess helper")
	}
	number, err := strconv.Atoi(text)
	if err != nil {
		t.Fatal(err)
	}
	target := PublicationStage(number)
	path := os.Args[len(os.Args)-1]

	directory, err := AcquireDirectory(path)
	if err != nil {
		t.Fatal(err)
	}
	temp, err := directory.CreateExclusive(publicationTempName)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := temp.WriteAt([]byte(publicationContents), 0); err != nil || n != len(publicationContents) {
		t.Fatalf("prepare source: n=%d error=%v", n, err)
	}

	temp.ops.sync = func(fd int) error {
		err := unix.Fsync(fd)
		if err == nil && target == PublicationFileSync {
			os.Exit(77)
		}
		return err
	}

	directorySyncs := 0
	directory.syncFD = func(fd int) error {
		directorySyncs++
		stage := PublicationFirstDirectorySync
		if directorySyncs == 2 {
			stage = PublicationFinalDirectorySync
		}
		err := unix.Fsync(fd)
		if err == nil && target == stage {
			os.Exit(77)
		}
		return err
	}

	calls := publicationSyscalls{
		link: func(
			oldFD int, oldName string,
			newFD int, newName string, flags int,
		) error {
			err := unix.Linkat(oldFD, oldName, newFD, newName, flags)
			if err == nil && target == PublicationLink {
				os.Exit(77)
			}
			return err
		},
		unlink: func(fd int, name string, flags int) error {
			err := unix.Unlinkat(fd, name, flags)
			if err == nil && target == PublicationTempRemoval {
				os.Exit(77)
			}
			return err
		},
	}

	err = directory.publishNew(temp, publicationFinalName, calls)
	t.Fatalf("helper did not exit at stage %d: %v", target, err)
}

func publicationFileForTest(t *testing.T, directory *Directory) *File {
	t.Helper()
	temp := createFileForTest(t, directory, publicationTempName)
	n, err := temp.WriteAt([]byte(publicationContents), 0)
	if err != nil || n != len(publicationContents) {
		t.Fatalf("prepare source: n=%d error=%v", n, err)
	}
	return temp
}

func assertPublicationError(
	t *testing.T,
	err error,
	stage PublicationStage,
	cause error,
) {
	t.Helper()
	var publicationError *PublicationError
	if !errors.As(err, &publicationError) ||
		publicationError.Stage != stage ||
		publicationError.Err == nil ||
		!errors.Is(err, cause) {
		t.Fatalf("publication error=%v want stage=%d cause=%v",
			err, stage, cause)
	}
}

func assertPublicationArtifacts(
	t *testing.T,
	path string,
	tempExists bool,
	finalExists bool,
) {
	t.Helper()
	want := []string{"LOCK"}
	if tempExists {
		want = append(want, publicationTempName)
	}
	if finalExists {
		want = append(want, publicationFinalName)
	}
	sort.Strings(want)

	entries, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("artifacts=%v want=%v", names, want)
	}

	for _, name := range want {
		if name == "LOCK" {
			continue
		}
		content, err := os.ReadFile(filepath.Join(path, name))
		if err != nil || string(content) != publicationContents {
			t.Fatalf("artifact %q content=%q error=%v", name, content, err)
		}
	}
	if tempExists && finalExists {
		temp, err := os.Stat(filepath.Join(path, publicationTempName))
		if err != nil {
			t.Fatal(err)
		}
		final, err := os.Stat(filepath.Join(path, publicationFinalName))
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(temp, final) {
			t.Fatal("temporary and final names identify different files")
		}
	}
}

func tracePublication(
	directory *Directory,
	temp *File,
	trace *[]PublicationStage,
	failStage PublicationStage,
	failure error,
) publicationSyscalls {
	temp.ops.sync = func(fd int) error {
		*trace = append(*trace, PublicationFileSync)
		if failStage == PublicationFileSync {
			return failure
		}
		return unix.Fsync(fd)
	}

	directorySyncs := 0
	directory.syncFD = func(fd int) error {
		directorySyncs++
		stage := PublicationFirstDirectorySync
		if directorySyncs == 2 {
			stage = PublicationFinalDirectorySync
		}
		*trace = append(*trace, stage)
		if failStage == stage {
			return failure
		}
		return unix.Fsync(fd)
	}

	return publicationSyscalls{
		link: func(
			oldFD int, oldName string,
			newFD int, newName string, flags int,
		) error {
			*trace = append(*trace, PublicationLink)
			if failStage == PublicationLink {
				return failure
			}
			return unix.Linkat(oldFD, oldName, newFD, newName, flags)
		},
		unlink: func(fd int, name string, flags int) error {
			*trace = append(*trace, PublicationTempRemoval)
			if failStage == PublicationTempRemoval {
				return failure
			}
			return unix.Unlinkat(fd, name, flags)
		},
	}
}
