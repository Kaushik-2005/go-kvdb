package simulation

import (
	"fmt"
	"go-kvdb/internal/raft"
)

func (c *Cluster) enqueue(m message) {
	if len(c.messages) >= c.config.MaxMessages || c.nextMessage == ^uint64(0) {
		c.dropped++
		c.releaseMessage(m)
		return
	}
	c.nextMessage++
	m.id = c.nextMessage
	m.due = c.clock
	c.messages = append(c.messages, cloneMessage(m))
}
func (c *Cluster) releaseMessage(m message) {
	var request raft.InstallSnapshot
	if m.event.Kind == raft.EventInstallSnapshot {
		request = m.event.InstallSnapshot
	} else if m.event.Kind == raft.EventInstallSnapshotResponse {
		request = m.request
	} else {
		return
	}
	from, e1 := index(request.From)
	to, e2 := index(request.To)
	if e1 != nil || e2 != nil {
		return
	}
	t := c.transfers[from][to]
	if t != nil && t.id == request.TransferID && t.offset == request.Offset {
		t.waiting = false
	}
}
func (c *Cluster) network(a Action) (string, error) {
	position := -1
	for i, m := range c.messages {
		if m.id == a.Message {
			position = i
			break
		}
	}
	if position < 0 {
		return "obsolete-message", nil
	}
	m := c.messages[position]
	switch a.Kind {
	case Delay:
		if a.Ticks > 1000 || a.Ticks > ^uint64(0)-c.clock {
			return "invalid-delay", ErrInvalidAction
		}
		c.messages[position].due = c.clock + a.Ticks
		return "delayed", nil
	case Duplicate:
		c.enqueue(m)
		return "duplicated", nil
	case Deliver:
		if m.due > c.clock {
			return "message-not-due", nil
		}
	}
	copy(c.messages[position:], c.messages[position+1:])
	c.messages[len(c.messages)-1] = message{}
	c.messages = c.messages[:len(c.messages)-1]
	from, err := index(m.from)
	if err != nil {
		return "invalid-route", err
	}
	to, err := index(m.to)
	if err != nil {
		return "invalid-route", err
	}
	if a.Kind == Drop || c.links[from][to] || c.nodes[to].core == nil {
		c.dropped++
		c.releaseMessage(m)
		return "dropped", nil
	}
	s, err := c.nodes[to].core.Inspect()
	if err != nil {
		return "inspect-target", err
	}
	if s.Lifecycle != raft.LifecycleReady || s.SnapshotPending {
		c.dropped++
		c.releaseMessage(m)
		return "target-busy", nil
	}
	event := cloneEvent(m.event)
	event.NextElectionTimeoutTicks = a.ElectionTimeout
	if err = c.step(to, event, &m, -1); err != nil {
		return "delivered", err
	}
	if event.Kind == raft.EventInstallSnapshotResponse {
		if err = c.transferReply(m); err != nil {
			return "snapshot-reply", err
		}
	}
	return fmt.Sprintf("delivered-%d", m.event.Kind), nil
}
