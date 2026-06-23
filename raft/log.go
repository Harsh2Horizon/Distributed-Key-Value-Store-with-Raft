package raft

// raftLog is the in-memory representation of the replicated log with built-in
// support for snapshot compaction.
//
// Conceptually the log is 1-indexed. entries[0] is always a sentinel that does
// not hold a real command; instead it records the (index, term) of the most
// recent point that has been compacted into a snapshot — i.e. the
// lastIncludedIndex / lastIncludedTerm. With no snapshot taken yet the sentinel
// is {Index: 0, Term: 0}. Real entries occupy entries[1:].
//
// Keeping the snapshot boundary as a sentinel means every index lookup is a
// simple subtraction (absolute index minus base) and there are no special
// cases for "is there a snapshot or not".
type raftLog struct {
	entries []LogEntry
}

func newLog() *raftLog {
	return &raftLog{entries: []LogEntry{{Index: 0, Term: 0}}}
}

// base is the lastIncludedIndex of the current snapshot (0 if none). It is the
// absolute index of entries[0], which is the highest index NOT present as a
// real, replayable entry.
func (l *raftLog) base() int { return l.entries[0].Index }

// baseTerm is the term at the snapshot boundary (lastIncludedTerm).
func (l *raftLog) baseTerm() int { return l.entries[0].Term }

// lastIndex is the absolute index of the final entry in the log.
func (l *raftLog) lastIndex() int { return l.base() + len(l.entries) - 1 }

// lastTerm is the term of the final entry (the sentinel term if the log is
// empty apart from the snapshot boundary).
func (l *raftLog) lastTerm() int { return l.entries[len(l.entries)-1].Term }

// has reports whether absolute index i is materialized as a real entry that can
// be read (i.e. it lies strictly after the snapshot boundary and within the
// log). The sentinel index (base) returns false because it has no command.
func (l *raftLog) has(i int) bool {
	return i > l.base() && i <= l.lastIndex()
}

// at returns the entry at absolute index i. The caller must ensure
// base <= i <= lastIndex; i == base yields the snapshot sentinel.
func (l *raftLog) at(i int) LogEntry { return l.entries[i-l.base()] }

// term returns the term of the entry at absolute index i, including i == base
// (the snapshot term). Callers must guarantee base <= i <= lastIndex.
func (l *raftLog) term(i int) int { return l.entries[i-l.base()].Term }

// sliceFrom returns a fresh copy of all entries with absolute index >= i. The
// copy is important: these entries are handed to the Transport and must not
// alias the log's backing array, which may be mutated concurrently as the log
// grows or is truncated.
func (l *raftLog) sliceFrom(i int) []LogEntry {
	if i <= l.base() {
		i = l.base() + 1
	}
	src := l.entries[i-l.base():]
	out := make([]LogEntry, len(src))
	copy(out, src)
	return out
}

// append adds already-indexed entries to the end of the log.
func (l *raftLog) append(es ...LogEntry) { l.entries = append(l.entries, es...) }

// truncateFrom discards all entries with absolute index >= i, keeping the
// sentinel intact. Used by followers to remove conflicting suffixes.
func (l *raftLog) truncateFrom(i int) {
	if i <= l.base()+1 {
		i = l.base() + 1
	}
	l.entries = l.entries[:i-l.base()]
}

// compact discards every entry with index <= upto, installing (upto, term) as
// the new snapshot sentinel and preserving any entries after upto. It is a
// no-op if upto is not strictly beyond the current boundary.
func (l *raftLog) compact(upto, term int) {
	if upto <= l.base() {
		return
	}
	if upto >= l.lastIndex() {
		l.entries = []LogEntry{{Index: upto, Term: term}}
		return
	}
	kept := l.entries[upto-l.base():] // kept[0] becomes the new sentinel
	ne := make([]LogEntry, len(kept))
	copy(ne, kept)
	ne[0] = LogEntry{Index: upto, Term: term}
	l.entries = ne
}

// resetToSnapshot discards the entire log and reseats the sentinel at
// (index, term). Used when an installed snapshot diverges from the local log.
func (l *raftLog) resetToSnapshot(index, term int) {
	l.entries = []LogEntry{{Index: index, Term: term}}
}
