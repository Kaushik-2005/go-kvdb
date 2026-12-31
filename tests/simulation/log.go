package simulation

import (
	"bytes"
	"fmt"
	"go-kvdb/internal/raft"
)

type logView struct {
	base    raft.LogMetadata
	entries []raft.Entry
}

var _ raft.SnapshotLogView = (*logView)(nil)

func (l *logView) Metadata() raft.LogMetadata {
	if len(l.entries) == 0 {
		return l.base
	}
	e := l.entries[len(l.entries)-1]
	return raft.LogMetadata{LastIndex: e.Index, LastTerm: e.Term}
}
func (l *logView) SnapshotBoundary() raft.LogMetadata { return l.base }
func (l *logView) TermAt(i raft.LogIndex) (raft.Term, bool) {
	if i == 0 {
		return 0, true
	}
	if i == l.base.LastIndex {
		return l.base.LastTerm, true
	}
	e, ok := l.EntryAt(i)
	return e.Term, ok
}
func (l *logView) EntryAt(i raft.LogIndex) (raft.Entry, bool) {
	if i <= l.base.LastIndex || i > l.Metadata().LastIndex {
		return raft.Entry{}, false
	}
	e := l.entries[int(i-l.base.LastIndex-1)]
	e.Command = e.Command[:len(e.Command):len(e.Command)]
	return e, true
}
func cloneEntry(e raft.Entry) raft.Entry { e.Command = bytes.Clone(e.Command); return e }
func cloneLog(l logView) logView {
	r := logView{base: l.base, entries: make([]raft.Entry, len(l.entries))}
	for i, e := range l.entries {
		r.entries[i] = cloneEntry(e)
	}
	return r
}
func sameEntry(a, b raft.Entry) bool {
	return a.Index == b.Index && a.Term == b.Term && a.Kind == b.Kind && bytes.Equal(a.Command, b.Command)
}
func (l *logView) replace(m *raft.LogMutation, committed raft.LogIndex, maxIndex int) error {
	if m == nil {
		return nil
	}
	if len(m.Entries) != 1 || m.From <= committed || m.From <= l.base.LastIndex || m.From > raft.LogIndex(maxIndex) || m.From > l.Metadata().LastIndex+1 {
		return fmt.Errorf("invalid replacement at %d", m.From)
	}
	e := m.Entries[0]
	if e.Index != m.From {
		return fmt.Errorf("entry/index mismatch")
	}
	if old, ok := l.EntryAt(e.Index); ok && old.Term == e.Term {
		return fmt.Errorf("redundant same-term replacement")
	}
	prefix, ok := l.TermAt(e.Index - 1)
	if !ok || prefix > e.Term {
		return fmt.Errorf("invalid retained prefix")
	}
	n := int(e.Index - l.base.LastIndex - 1)
	for i := n; i < len(l.entries); i++ {
		l.entries[i] = raft.Entry{}
	}
	l.entries = append(l.entries[:n], cloneEntry(e))
	return nil
}
func (l *logView) compact(base raft.LogMetadata, retain bool) error {
	if base.LastIndex < l.base.LastIndex {
		return fmt.Errorf("boundary regression")
	}
	if retain {
		t, ok := l.TermAt(base.LastIndex)
		if !ok || t != base.LastTerm {
			return fmt.Errorf("snapshot boundary mismatch")
		}
		n := int(base.LastIndex - l.base.LastIndex)
		suffix := make([]raft.Entry, len(l.entries)-n)
		copy(suffix, l.entries[n:])
		l.entries = suffix
	} else {
		l.entries = nil
	}
	l.base = base
	return nil
}
