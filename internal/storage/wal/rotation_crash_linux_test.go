//go:build linux

package wal

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"go-kvdb/internal/storage/filesystem"
)

func TestRotationCrashAfterSuccessorPublication(t *testing.T) {
	fixture := newWriterFixture(t)
	fixture.options.SegmentTarget = MinSegmentTarget

	if err := fixture.dir.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	command := exec.CommandContext(
		ctx, os.Args[0],
		"-test.run=^TestRotationCrashHelper$",
		"--", fixture.path,
	)
	command.Env = append(os.Environ(), "GOKVDB_ROTATION_CRASH=1")
	output, err := command.CombinedOutput()
	var exitError *exec.ExitError
	if !errors.As(err, &exitError) || exitError.ExitCode() != 77 {
		t.Fatalf("helper error=%v output=%s", err, output)
	}

	directory, err := filesystem.AcquireDirectory(fixture.path)
	if err != nil {
		t.Fatal(err)
	}
	fixture.dir = directory
	t.Cleanup(func() {
		if err := directory.Close(); err != nil {
			t.Error(err)
		}
	})

	state := writerHandoffForKnownFixture(t, directory, fixture.options)
	if state.LastIndex != 2 || len(state.Segments) != 3 ||
		state.Segments[2].CommandCount != 0 ||
		state.Segments[2].FirstCommandIndex != 3 {
		t.Fatalf("incorrect interrupted rotation history: %+v", state)
	}

	log, err := OpenStandaloneWriter(directory, state, fixture.options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := log.Close(); err != nil {
			t.Error(err)
		}
	})
	if index, err := log.AppendAndSync(make([]byte, MaxCommandPayloadSize)); err != nil || index != 3 || log.activeNumber != 3 {
		t.Fatalf("retry after interruption: index=%d error=%v", index, err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	assertOriginalWriterFiles(t, fixture)
	fixture.snapshot = snapshotScannerFiles(t, fixture.path)
	fixture.assertClean(t)
}

func TestRotationCrashHelper(t *testing.T) {
	if os.Getenv("GOKVDB_ROTATION_CRASH") != "1" {
		t.Skip("subprocess helper")
	}
	path := os.Args[len(os.Args)-1]
	directory, err := filesystem.AcquireDirectory(path)
	if err != nil {
		t.Fatal(err)
	}

	budget := writerBudgetForTest(t, 272*1024*1024, 262144)
	opts := writerOptionsForTest(budget)
	opts.SegmentTarget = MinSegmentTarget
	state := writerHandoffForKnownFixture(t, directory, opts)

	preparation, err := PrepareStandaloneWriter(opts)
	if err != nil {
		t.Fatal(err)
	}
	access := writerDirectoryAccess(directory)
	publish := access.publish
	access.publish = func(file writerFile, name string) error {
		if err := publish(file, name); err != nil {
			return err
		}
		// Abrupt process termination: no deferred application cleanup.
		os.Exit(77)
		return nil
	}
	log, err := preparation.open(directory, state, access)
	if err != nil {
		t.Fatal(err)
	}
	_, err = log.AppendAndSync(make([]byte, MaxCommandPayloadSize))
	t.Fatalf("helper did not exit after publication: %v", err)
}
