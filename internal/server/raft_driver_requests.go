package server

import (
	"context"
	"errors"

	"go-kvdb/internal/raft"
)

type raftDriverInput struct {
	event         raft.Event
	inbound       *raftDriverInbound
	owned         *ownedRaftAppendEntries
	proposalOwned *ownedRaftProposal
	localAppend   raftLocalAppend
}

// The owner retains this route through the complete effect chain.
// Waiting callers never close its completion channel.
type raftDriverInbound struct {
	ctx    context.Context
	result chan raftDriverReply
}

type raftDriverReply struct {
	vote        raft.RequestVoteResponse
	heartbeat   raft.AppendEntriesResponse
	localAppend raftLocalAppend
	err         error
}

// HandleRequestVote admits one owned logical request and waits for its result.
// Cancellation after processing begins does not undo consensus transitions.
func (d *raftDriver) HandleRequestVote(
	ctx context.Context,
	request raft.RequestVote,
) (raft.RequestVoteResponse, error) {
	input, err := d.admitRaftInbound(ctx, raft.Event{
		Kind:        raft.EventRequestVote,
		RequestVote: request,
	})
	if err != nil {
		return raft.RequestVoteResponse{}, err
	}
	reply := d.waitRaftInbound(input)
	if reply.err != nil {
		return raft.RequestVoteResponse{}, reply.err
	}
	return reply.vote, nil
}

// HandleHeartbeat handles the restricted empty-AppendEntries message.
func (d *raftDriver) HandleHeartbeat(
	ctx context.Context,
	request raft.AppendEntries,
) (raft.AppendEntriesResponse, error) {
	// This admission path is restricted to scalar heartbeat requests.
	// It does not acquire ownership of entry descriptors or command bytes.
	if request.Entry != nil || request.LeaderCommit != 0 {
		return raft.AppendEntriesResponse{}, raft.ErrInvalidEvent
	}

	input, err := d.admitRaftInbound(ctx, raft.Event{
		Kind:          raft.EventAppendEntries,
		AppendEntries: request,
	})
	if err != nil {
		return raft.AppendEntriesResponse{}, err
	}
	reply := d.waitRaftInbound(input)
	if reply.err != nil {
		return raft.AppendEntriesResponse{}, reply.err
	}
	return reply.heartbeat, nil
}

// HandleAppendEntries admits an independently owned replication request.
// Cancellation abandons the waiter, not the admitted operation's ownership.
func (d *raftDriver) HandleAppendEntries(
	ctx context.Context,
	request raft.AppendEntries,
) (raft.AppendEntriesResponse, error) {
	if ctx == nil {
		return raft.AppendEntriesResponse{}, errInvalidDriverOptions
	}
	if err := ctx.Err(); err != nil {
		return raft.AppendEntriesResponse{}, err
	}
	if d == nil {
		return raft.AppendEntriesResponse{}, errDriverUnavailable
	}
	if d.options.Budget == nil {
		return raft.AppendEntriesResponse{}, errInvalidDriverOptions
	}
	input, err := d.admitRaftInbound(ctx, raft.Event{
		Kind:          raft.EventAppendEntries,
		AppendEntries: request,
	})
	if err != nil {
		return raft.AppendEntriesResponse{}, err
	}
	reply := d.waitRaftInbound(input)
	if reply.err != nil {
		return raft.AppendEntriesResponse{}, reply.err
	}
	return reply.heartbeat, nil
}

func (d *raftDriver) admitRaftInbound(
	ctx context.Context,
	event raft.Event,
) (raftDriverInput, error) {
	if ctx == nil {
		return raftDriverInput{}, errInvalidDriverOptions
	}
	if err := ctx.Err(); err != nil {
		return raftDriverInput{}, err
	}
	if d == nil {
		return raftDriverInput{}, errDriverUnavailable
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if d.stop == nil || d.done == nil || d.inputs == nil {
		return raftDriverInput{}, errDriverUnavailable
	}
	if d.phase == driverConstructed {
		return raftDriverInput{}, errDriverNotStarted
	}
	if d.phase != driverRunning || d.stopClosed ||
		d.snapshot.Lifecycle == raft.LifecycleFailed {
		return raftDriverInput{}, errDriverUnavailable
	}
	if d.persistPending || len(d.inputs) == cap(d.inputs) {
		return raftDriverInput{}, errDriverBusy
	}
	if err := ctx.Err(); err != nil {
		return raftDriverInput{}, err
	}
	switch event.Kind {
	case raft.EventRequestVote, raft.EventAppendEntries:
	case raft.EventProposeCommand:
		if event.Proposal == nil || len(event.Proposal.Command) == 0 || len(event.Proposal.Command) > raft.MaxEntryCommandSize {
			return raftDriverInput{}, raft.ErrInvalidEvent
		}
		if d.options.Budget == nil {
			return raftDriverInput{}, errInvalidDriverOptions
		}
		if _, ok := d.store.(raftBatchStore); !ok {
			return raftDriverInput{}, errInvalidDriverOptions
		}
		if d.snapshot.Role != raft.RoleLeader {
			return raftDriverInput{}, raft.ErrNotLeader
		}
	default:
		return raftDriverInput{}, raft.ErrInvalidEvent
	}

	// Bound allocation by queue capacity before copying. The lifecycle lock
	// serializes producers through the copy and publication; no I/O occurs.
	var owned *ownedRaftAppendEntries
	var proposalOwned *ownedRaftProposal
	if event.Kind == raft.EventAppendEntries && event.AppendEntries.Entry != nil {
		var err error
		owned, err = copyRaftAppendEntries(event.AppendEntries, d.options.Budget)
		if err != nil {
			return raftDriverInput{}, err
		}
		event.AppendEntries = owned.request
	}
	if event.Kind == raft.EventProposeCommand {
		var err error
		proposalOwned, err = copyRaftProposal(event.Proposal.Command, d.options.Budget)
		if err != nil {
			return raftDriverInput{}, err
		}
		event.Proposal = &proposalOwned.proposal
	}
	if err := ctx.Err(); err != nil {
		owned.Close()
		proposalOwned.Close()
		return raftDriverInput{}, err
	}

	input := raftDriverInput{
		event:         event,
		owned:         owned,
		proposalOwned: proposalOwned,
		inbound: &raftDriverInbound{
			ctx:    ctx,
			result: make(chan raftDriverReply, 1),
		},
	}
	select {
	case d.inputs <- input:
		return input, nil
	default:
		input.releaseOwnership()
		return raftDriverInput{}, errDriverBusy
	}
}

func (d *raftDriver) waitRaftInbound(
	input raftDriverInput,
) raftDriverReply {
	route := input.inbound
	select {
	case <-d.stop:
		return raftDriverReply{err: errDriverUnavailable}
	case <-route.ctx.Done():
		return raftDriverReply{err: route.ctx.Err()}
	case reply := <-route.result:
		if err := route.ctx.Err(); err != nil {
			return raftDriverReply{err: err}
		}
		select {
		case <-d.stop:
			return raftDriverReply{err: errDriverUnavailable}
		default:
			return reply
		}
	}
}

func completeRaftInbound(
	route *raftDriverInbound,
	reply raftDriverReply,
) error {
	if route == nil || route.result == nil {
		return errDriverInvariant
	}
	select {
	case route.result <- reply:
		return nil
	default:
		return errDriverInvariant
	}
}

// Called with mu held. Completion sends are nonblocking and invoke no callback.
func (d *raftDriver) rejectQueuedRaftInputsLocked(cause error) error {
	var result error
	for {
		select {
		case input := <-d.inputs:
			input.releaseOwnership()
			if input.inbound != nil {
				result = errors.Join(result, completeRaftInbound(
					input.inbound, raftDriverReply{err: cause},
				))
			}
		default:
			return result
		}
	}
}

func (d *raftDriver) processRaftInput(input raftDriverInput) error {
	// Includes the entire synchronous persistence and completion effect chain.
	// Waiting callers must never release this ownership.
	defer input.releaseOwnership()

	if input.inbound == nil {
		switch input.event.Kind {
		case raft.EventRequestVoteResponse, raft.EventAppendEntriesResponse:
		default:
			return d.failRaftInput(input, errDriverInvariant)
		}
	} else {
		if input.inbound.ctx == nil {
			return d.failRaftInput(input, errDriverInvariant)
		}
		if err := input.inbound.ctx.Err(); err != nil {
			return completeRaftInbound(input.inbound, raftDriverReply{err: err})
		}
	}

	d.mu.Lock()
	running := d.phase == driverRunning && !d.stopClosed
	d.mu.Unlock()
	if !running {
		if input.inbound != nil {
			return completeRaftInbound(input.inbound, raftDriverReply{err: errDriverUnavailable})
		}
		return nil
	}
	return d.stepRaftInput(input)
}

// stepRaftInput is called only by the owner, including direct logical ticks.
func (d *raftDriver) stepRaftInput(input raftDriverInput) error {
	event := input.event
	if event.Kind != raft.EventProposeCommand {
		timeout, err := selectRaftElectionTimeout(d.options)
		if err != nil {
			return d.failRaftInput(input, err)
		}
		event.NextElectionTimeoutTicks = timeout
	}

	// Last cancellation check before beginning this core transition.
	if input.inbound != nil {
		if err := input.inbound.ctx.Err(); err != nil {
			return completeRaftInbound(input.inbound, raftDriverReply{err: err})
		}
	}
	effects, stepErr := d.node.Step(event)

	if stepErr != nil {
		if err := d.publishCoreSnapshot(); err != nil {
			return d.failRaftInput(input, errors.Join(stepErr, err))
		}

		d.mu.Lock()
		ready := d.snapshot.Lifecycle == raft.LifecycleReady
		d.mu.Unlock()
		proposalRejection := input.event.Kind == raft.EventProposeCommand &&
			(errors.Is(stepErr, raft.ErrNotLeader) || errors.Is(stepErr, raft.ErrLogIndexExhausted))
		if input.inbound != nil && ready && (errors.Is(stepErr, raft.ErrInvalidEvent) ||
			errors.Is(stepErr, raft.ErrUnknownPeer) || proposalRejection) {
			return completeRaftInbound(
				input.inbound, raftDriverReply{err: stepErr},
			)
		}
		return d.failRaftInput(input, stepErr)
	}

	if len(effects) == 1 && effects[0].Kind == raft.EffectPersist {
		return d.executeRaftEffects(input, effects, true)
	}

	if err := d.publishCoreSnapshot(); err != nil {
		return d.failRaftInput(input, err)
	}
	return d.executeRaftEffects(input, effects, true)
}

func (d *raftDriver) executeRaftEffects(input raftDriverInput, effects []raft.Effect, allowPersistence bool) error {
	if len(effects) > raft.MaxEffectsPerStep {
		return d.failRaftInput(input, errDriverInvariant)
	}
	if len(effects) == 1 && effects[0].Kind == raft.EffectPersist {
		if !allowPersistence {
			return d.failRaftInput(input, errDriverInvariant)
		}
		return d.persistRaftInput(input, effects[0].Persistence)
	}
	for _, effect := range effects {
		if effect.Kind == raft.EffectPersist {
			return d.failRaftInput(input, errDriverInvariant)
		}
	}
	if input.inbound != nil {
		if input.event.Kind == raft.EventProposeCommand {
			return d.deliverRaftLocalAppend(input, effects)
		}
		if len(effects) != 1 {
			return d.failRaftInput(input, errDriverInvariant)
		}
		return d.deliverRaftReplyEffect(input, effects[0])
	}
	for _, effect := range effects {
		if effect.Kind != raft.EffectSendRequestVote && effect.Kind != raft.EffectSendAppendEntries {
			return d.failRaftInput(input, errDriverInvariant)
		}
	}
	for _, effect := range effects {
		if _, err := d.tryDispatchRaftRequest(effect); err != nil {
			return d.failRaftInput(input, err)
		}
	}
	return nil
}

func (d *raftDriver) deliverRaftReplyEffect(
	input raftDriverInput,
	effect raft.Effect,
) error {
	var reply raftDriverReply

	switch effect.Kind {
	case raft.EffectSendRequestVoteResponse:
		request := input.event.RequestVote
		response := effect.RequestVoteResponse
		if input.event.Kind != raft.EventRequestVote ||
			response.From != request.To ||
			response.To != request.From ||
			response.RequestTerm != request.Term ||
			response.Term == 0 {
			return d.failRaftInput(input, errDriverInvariant)
		}
		reply.vote = response

	case raft.EffectSendAppendEntriesResponse:
		request := input.event.AppendEntries
		response := effect.AppendEntriesResponse
		requestLastIndex := request.PrevLog.LastIndex
		if request.Entry != nil {
			requestLastIndex = request.Entry.Index
		}
		if input.event.Kind != raft.EventAppendEntries ||
			response.From != request.To ||
			response.To != request.From ||
			response.RequestTerm != request.Term ||
			response.RequestPrevLog != request.PrevLog ||
			response.RequestLastIndex != requestLastIndex ||
			response.Term == 0 {
			return d.failRaftInput(input, errDriverInvariant)
		}
		reply.heartbeat = response

	default:
		return d.failRaftInput(input, errDriverInvariant)
	}

	d.mu.Lock()
	running := d.phase == driverRunning && !d.stopClosed
	d.mu.Unlock()

	if !running {
		reply = raftDriverReply{err: errDriverUnavailable}
	} else if err := input.inbound.ctx.Err(); err != nil {
		reply = raftDriverReply{err: err}
	}
	return completeRaftInbound(input.inbound, reply)
}

func (d *raftDriver) failRaftInput(
	input raftDriverInput,
	cause error,
) error {
	if cause == nil {
		cause = errDriverInvariant
	}

	d.mu.Lock()
	if d.phase == driverRunning {
		d.phase = driverFailed
	}
	d.signalStopLocked()
	d.mu.Unlock()
	d.cancel()

	var completionErr error
	if input.inbound != nil {
		completionErr = completeRaftInbound(input.inbound,
			raftDriverReply{err: errors.Join(errDriverUnavailable, cause)})
	}
	return errors.Join(cause, completionErr)
}
