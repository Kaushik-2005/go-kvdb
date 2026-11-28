//go:build linux

package filesystem

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestDirectoryOwnershipLifecycle(t *testing.T) {
	path := t.TempDir()

	first := acquireForTest(t, path)
	if second, err := AcquireDirectory(path); second != nil || !errors.Is(err, ErrLockContended) {
		if second != nil {
			_ = second.Close()
		}
		t.Fatalf("second acquisition: directory=%v error=%v", second, err)
	}

	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second := acquireForTest(t, path)
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Lstat(filepath.Join(path, "LOCK")); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("LOCK did not remain a regular file: info=%v error=%v",
			info, err)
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

func TestExistingLockIsPreserved(t *testing.T) {
	path := t.TempDir()
	lockPath := filepath.Join(path, "LOCK")
	marker := []byte("persistent lock marker")

	if err := os.WriteFile(lockPath, marker, 0600); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(lockPath)
	if err != nil {
		t.Fatal(err)
	}

	directory := acquireForTest(t, path)
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}

	after, err := os.Stat(lockPath)
	if err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(lockPath)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) || !bytes.Equal(content, marker) {
		t.Fatal("acquisition replaced or modified LOCK")
	}
}

func TestNewLockPermissionsAndDescriptorFlags(t *testing.T) {
	path := t.TempDir()
	directory := acquireForTest(t, path)

	info, err := os.Stat(filepath.Join(path, "LOCK"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0077 != 0 {
		t.Fatalf("LOCK has group or other permissions: %v", info.Mode())
	}

	for _, fd := range []int{directory.dirFD, directory.lockFD} {
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		if err != nil {
			t.Fatal(err)
		}
		if flags&unix.FD_CLOEXEC == 0 {
			t.Fatalf("descriptor %d lacks close-on-exec", fd)
		}
	}

	status, err := unix.FcntlInt(
		uintptr(directory.lockFD), unix.F_GETFL, 0,
	)
	if err != nil {
		t.Fatal(err)
	}
	if status&unix.O_APPEND != 0 || status&unix.O_NONBLOCK == 0 {
		t.Fatalf("unexpected LOCK status flags: %#x", status)
	}
}

func TestInvalidDirectoryPaths(t *testing.T) {
	root := t.TempDir()
	regular := filepath.Join(root, "file")
	if err := os.WriteFile(regular, nil, 0600); err != nil {
		t.Fatal(err)
	}

	target := filepath.Join(root, "target")
	if err := os.Mkdir(target, 0700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	for _, path := range []string{
		"",
		filepath.Join(root, "missing"),
		regular,
		link,
		link + "/",
	} {
		directory, err := AcquireDirectory(path)
		if directory != nil || err == nil {
			if directory != nil {
				_ = directory.Close()
			}
			t.Fatalf("accepted invalid path %q: %v", path, err)
		}
	}

	if _, err := os.Lstat(filepath.Join(target, "LOCK")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("symlink target modified: %v", err)
	}
}

func TestRejectNonRegularLock(t *testing.T) {
	for _, kind := range []string{"symlink", "fifo", "directory"} {
		t.Run(kind, func(t *testing.T) {
			path := t.TempDir()
			lockPath := filepath.Join(path, "LOCK")

			switch kind {
			case "symlink":
				target := filepath.Join(path, "target")
				if err := os.WriteFile(target, []byte("unchanged"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, lockPath); err != nil {
					t.Fatal(err)
				}
			case "fifo":
				if err := unix.Mkfifo(lockPath, 0600); err != nil {
					t.Fatal(err)
				}
			case "directory":
				if err := os.Mkdir(lockPath, 0700); err != nil {
					t.Fatal(err)
				}
			}

			// A subprocess deadline bounds the test if a regression opens
			// the FIFO in blocking mode.
			ctx, cancel := context.WithTimeout(
				context.Background(), 15*time.Second,
			)
			defer cancel()

			command := lockHelperCommand(ctx, "not-regular", path)
			output, err := command.CombinedOutput()
			if err != nil {
				t.Fatalf("helper: %v\n%s", err, output)
			}

			info, err := os.Lstat(lockPath)
			if err != nil || info.Mode().IsRegular() {
				t.Fatalf("invalid LOCK changed: info=%v error=%v", info, err)
			}
		})
	}
}

func TestDirectoryCloseRetainsOwnershipWithChildren(t *testing.T) {
	path := t.TempDir()
	directory := acquireForTest(t, path)

	// Exercise the bookkeeping boundary before child File handles exist.
	directory.children = 1
	if err := directory.Close(); !errors.Is(err, ErrOpenFiles) {
		t.Fatalf("close with child: %v", err)
	}
	if directory.closed || !directory.initialized {
		t.Fatal("refused close invalidated ownership")
	}

	if other, err := AcquireDirectory(path); other != nil || !errors.Is(err, ErrLockContended) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatalf("ownership released with children: %v", err)
	}

	directory.children = 0
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
	acquireForTest(t, path)
}

func TestDirectoryCloseFailureStillClosesLockLast(t *testing.T) {
	path := t.TempDir()
	directory := acquireForTest(t, path)
	dirFD, lockFD := directory.dirFD, directory.lockFD
	injected := errors.New("injected directory close error")
	var order []int

	directory.closeFD = func(fd int) error {
		order = append(order, fd)

		if fd == dirFD {
			other, err := AcquireDirectory(path)
			if other != nil {
				_ = other.Close()
				t.Error("lock released before directory closure")
			} else if !errors.Is(err, ErrLockContended) {
				t.Errorf("unexpected contention check error: %v", err)
			}
		}

		closeErr := unix.Close(fd)
		if fd == dirFD {
			return errors.Join(closeErr, injected)
		}
		return closeErr
	}

	if err := directory.Close(); !errors.Is(err, injected) {
		t.Fatalf("close error=%v", err)
	}
	if !reflect.DeepEqual(order, []int{dirFD, lockFD}) {
		t.Fatalf("close order=%v", order)
	}
	if directory.initialized || !directory.closed ||
		directory.dirFD != -1 || directory.lockFD != -1 {
		t.Fatal("close did not invalidate directory")
	}

	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
	if len(order) != 2 {
		t.Fatal("repeated close retried descriptor closure")
	}
	acquireForTest(t, path)
}

func TestDirectoryLockAcrossProcesses(t *testing.T) {
	path := t.TempDir()
	directory := acquireForTest(t, path)

	ctx, cancel := context.WithTimeout(
		context.Background(), 15*time.Second,
	)
	defer cancel()

	command := lockHelperCommand(ctx, "contended", path)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("contention helper: %v\n%s", err, output)
	}

	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
	acquireForTest(t, path)
}

func TestOwnerProcessDeathReleasesLock(t *testing.T) {
	path := t.TempDir()
	ctx, cancel := context.WithTimeout(
		context.Background(), 15*time.Second,
	)
	defer cancel()

	command := lockHelperCommand(ctx, "hold", path)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := command.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	command.Stderr = os.Stderr

	if err := command.Start(); err != nil {
		_ = stdin.Close()
		t.Fatal(err)
	}
	waited := false
	t.Cleanup(func() {
		_ = stdin.Close()
		if !waited {
			_ = command.Process.Kill()
			_ = command.Wait()
		}
	})

	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || line != "ready\n" {
		t.Fatalf("helper readiness=%q error=%v", line, err)
	}

	if directory, err := AcquireDirectory(path); directory != nil || !errors.Is(err, ErrLockContended) {
		if directory != nil {
			_ = directory.Close()
		}
		t.Fatalf("live owner did not prevent acquisition: %v", err)
	}

	if err := command.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	err = command.Wait()
	waited = true
	if err == nil {
		t.Fatal("killed helper unexpectedly exited successfully")
	}
	acquireForTest(t, path)
}

// TestDirectoryLockHelper runs only in explicitly launched subprocesses.
func TestDirectoryLockHelper(t *testing.T) {
	mode := os.Getenv("GOKVDB_LOCK_TEST_HELPER")
	if mode == "" {
		t.Skip("subprocess helper")
	}
	path := os.Args[len(os.Args)-1]
	directory, err := AcquireDirectory(path)

	switch mode {
	case "contended":
		if directory != nil {
			_ = directory.Close()
		}
		if !errors.Is(err, ErrLockContended) {
			t.Fatalf("expected contention, got %v", err)
		}
	case "not-regular":
		if directory != nil {
			_ = directory.Close()
		}
		if !errors.Is(err, ErrNotRegular) {
			t.Fatalf("expected nonregular error, got %v", err)
		}
	case "hold":
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fmt.Fprintln(os.Stdout, "ready"); err != nil {
			_ = directory.Close()
			t.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			_ = directory.Close()
			t.Fatal(err)
		}
		if err := directory.Close(); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unknown helper mode %q", mode)
	}
}

func acquireForTest(t *testing.T, path string) *Directory {
	t.Helper()
	directory, err := AcquireDirectory(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := directory.Close(); err != nil {
			t.Errorf("directory cleanup: %v", err)
		}
	})
	return directory
}

func lockHelperCommand(
	ctx context.Context,
	mode string,
	path string,
) *exec.Cmd {
	command := exec.CommandContext(
		ctx,
		os.Args[0],
		"-test.run=^TestDirectoryLockHelper$",
		"--",
		path,
	)
	command.Env = append(
		os.Environ(), "GOKVDB_LOCK_TEST_HELPER="+mode,
	)
	return command
}
