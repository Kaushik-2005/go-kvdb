package server

import (
	"time"

	"go-kvdb/internal/raft"
)

// raftDriverTimer is owned exclusively by the core-owner goroutine.
// Implementations must discard old notifications when stopped or reset.
type raftDriverTimer interface {
	C() <-chan time.Time
	Stop()
	Reset(time.Duration)
}

type realRaftDriverTimer struct {
	timer *time.Timer
}

func newRaftDriverTimer() raftDriverTimer {
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	return &realRaftDriverTimer{timer: timer}
}

func (t *realRaftDriverTimer) C() <-chan time.Time {
	return t.timer.C
}

func (t *realRaftDriverTimer) Stop() {
	t.timer.Stop()
	select {
	case <-t.timer.C:
	default:
	}
}

func (t *realRaftDriverTimer) Reset(interval time.Duration) {
	t.Stop()
	t.timer.Reset(interval)
}

// pauseRaftTicks is owner-only. It also discards an expiration that became
// ready immediately before persistence began.
func (d *raftDriver) pauseRaftTicks() {
	if d.tickTimer == nil {
		return
	}
	d.tickTimer.Stop()
	d.tickPaused = true
}

// resumeRaftTicks starts a fresh interval after a tick or persistence.
// It never restarts a timer after shutdown or failure.
func (d *raftDriver) resumeRaftTicks() {
	if !d.tickPaused {
		return
	}

	d.mu.Lock()
	running := d.phase == driverRunning && !d.stopClosed
	d.mu.Unlock()

	if running {
		d.tickTimer.Reset(d.options.TickInterval)
		d.tickPaused = false
	}
}

// runOwnerWithTimer supplies the same owner loop to production and tests.
// Logical ticks never enter the bounded ordinary-event queue.
func (d *raftDriver) runOwnerWithTimer(timer raftDriverTimer) error {
	if timer == nil || d.tickTimer != nil {
		return errDriverInvariant
	}

	d.tickTimer = timer
	d.tickPaused = true
	defer func() {
		timer.Stop()
		d.tickTimer = nil
		d.tickPaused = false
	}()

	if err := d.publishCoreSnapshot(); err != nil {
		return err
	}
	d.resumeRaftTicks()

	for {
		// Shutdown takes precedence over a ready tick or network input.
		select {
		case <-d.stop:
			return nil
		default:
		}

		// Check an already-ready timer before selecting another network
		// input. Continuous network traffic cannot starve logical ticks.
		select {
		case <-timer.C():
			if err := d.processRaftTick(); err != nil {
				return err
			}
			d.resumeRaftTicks()
		default:
		}
		select {
		case result := <-d.snapshotReplies:
			if err := d.processSnapshotChunkResult(result); err != nil {
				return err
			}
			d.resumeRaftTicks()
		default:
		}

		applied, err := d.applyOneRaftEntry()
		if err != nil {
			return err
		}
		if applied {
			// Serve at most one queued message between applications. A ready
			// timer is checked at the start of every turn. Do not wait for a
			// future tick when committed work remains and the queue is empty.
			select {
			case <-d.stop:
				return nil
			default:
			}
			select {
			case input := <-d.inputs:
				if err := d.processRaftInput(input); err != nil {
					return err
				}
			default:
			}
			d.resumeRaftTicks()
			continue
		}

		select {
		case <-d.stop:
			return nil

		case result := <-d.snapshotReplies:
			if err := d.processSnapshotChunkResult(result); err != nil {
				return err
			}

		case <-timer.C():
			if err := d.processRaftTick(); err != nil {
				return err
			}

		case input := <-d.inputs:
			if err := d.processRaftInput(input); err != nil {
				return err
			}
		}

		// Ordinary network events leave the timer running. A tick or
		// persistence operation requests a fresh interval.
		d.resumeRaftTicks()
	}
}

func (d *raftDriver) processRaftTick() error {
	d.pauseRaftTicks()

	d.mu.Lock()
	running := d.phase == driverRunning && !d.stopClosed
	d.mu.Unlock()
	if !running {
		return nil
	}

	return d.stepRaftInput(raftDriverInput{
		event: raft.Event{Kind: raft.EventTick},
	})
}
