package resource

import (
	"errors"
	"sync"
	"testing"
)

func TestBudgetConcurrentCapacityAdmission(t *testing.T) {
	const workers = 64

	for _, test := range []struct {
		name     string
		maxBytes uint64
		maxCount uint64
		want     int
	}{
		{"byte limit", 17, workers, 17},
		{"count limit", workers, 17, 17},
	} {
		t.Run(test.name, func(t *testing.T) {
			budget, err := NewBudget(test.maxBytes, test.maxCount)
			if err != nil {
				t.Fatal(err)
			}

			start := make(chan struct{})
			release := make(chan struct{})
			results := make(chan error, workers)

			var done sync.WaitGroup
			done.Add(workers)
			for i := 0; i < workers; i++ {
				go func() {
					defer done.Done()
					<-start
					reservation, err := budget.Acquire(1)
					results <- err

					// Every successful acquisition stays live until
					// all workers have attempted admission.
					<-release
					reservation.Release()
				}()
			}
			close(start)

			successes := 0
			for i := 0; i < workers; i++ {
				err := <-results
				if err == nil {
					successes++
				} else if !errors.Is(err, ErrExhausted) {
					t.Errorf("unexpected acquisition error: %v", err)
				}
			}

			used := budget.UsedBytes()
			count := budget.Outstanding()
			peakBytes, peakCount := budget.PeakUsage()

			close(release)
			done.Wait()

			if successes != test.want ||
				used != uint64(test.want) ||
				count != uint64(test.want) ||
				peakBytes != uint64(test.want) ||
				peakCount != uint64(test.want) {
				t.Fatalf(
					"successes=%d used=%d count=%d peaks=(%d,%d)",
					successes, used, count, peakBytes, peakCount,
				)
			}
			if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
				t.Fatal("concurrent admission leaked accounting")
			}

			// Released capacity must become available again.
			reservation, err := budget.Acquire(1)
			if err != nil {
				t.Fatal(err)
			}
			reservation.Release()
		})
	}
}

func TestReservationConcurrentRepeatedRelease(t *testing.T) {
	budget, err := NewBudget(100, 2)
	if err != nil {
		t.Fatal(err)
	}
	unrelated, err := budget.Acquire(7)
	if err != nil {
		t.Fatal(err)
	}
	defer unrelated.Release()

	reservation, err := budget.Acquire(40)
	if err != nil {
		t.Fatal(err)
	}

	const workers = 64
	start := make(chan struct{})
	var done sync.WaitGroup
	done.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer done.Done()
			<-start
			for j := 0; j < 100; j++ {
				if reservation.Size() != 40 {
					t.Error("reservation size changed")
					return
				}
				reservation.Release()
			}
		}()
	}
	close(start)
	done.Wait()

	if budget.UsedBytes() != 7 || budget.Outstanding() != 1 {
		t.Fatal("release decremented more than once or affected another owner")
	}
	peakBytes, peakCount := budget.PeakUsage()
	if peakBytes != 47 || peakCount != 2 {
		t.Fatalf("peaks=(%d,%d)", peakBytes, peakCount)
	}
	unrelated.Release()
	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("final cleanup leaked accounting")
	}
}

func TestBudgetConcurrentChurnAndObservations(t *testing.T) {
	const (
		workers    = 32
		iterations = 256
		maxSize    = 64
	)
	budget, err := NewBudget(workers*maxSize, workers)
	if err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	stopObserver := make(chan struct{})
	observerDone := make(chan struct{})

	go func() {
		defer close(observerDone)
		<-start
		for {
			select {
			case <-stopObserver:
				return
			default:
				// These observations occur separately. Do not assert
				// that separate reads describe the same instant.
				if budget.UsedBytes() > workers*maxSize {
					t.Error("byte limit exceeded")
					return
				}
				if budget.Outstanding() > workers {
					t.Error("reservation limit exceeded")
					return
				}
				bytes, count := budget.PeakUsage()
				if bytes > workers*maxSize || count > workers {
					t.Error("peak limit exceeded")
					return
				}
			}
		}
	}()

	var done sync.WaitGroup
	done.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func(worker int) {
			defer done.Done()
			<-start
			for i := 0; i < iterations; i++ {
				size := uint64((worker+i)%maxSize + 1)
				reservation, err := budget.Acquire(size)
				if err != nil {
					t.Errorf("unexpected acquisition failure: %v", err)
					return
				}
				if reservation.Size() != size {
					t.Error("incorrect reservation size")
				}
				reservation.Release()
				reservation.Release()
			}
		}(worker)
	}

	close(start)
	done.Wait()
	close(stopObserver)
	<-observerDone

	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("concurrent churn leaked accounting")
	}
}
