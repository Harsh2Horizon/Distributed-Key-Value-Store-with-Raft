package raft

import "testing"

func TestLogAppendAndAccess(t *testing.T) {
	l := newLog()
	if l.lastIndex() != 0 || l.lastTerm() != 0 {
		t.Fatalf("empty log should report index/term 0, got %d/%d", l.lastIndex(), l.lastTerm())
	}
	l.append(LogEntry{Index: 1, Term: 1}, LogEntry{Index: 2, Term: 1}, LogEntry{Index: 3, Term: 2})
	if l.lastIndex() != 3 || l.lastTerm() != 2 {
		t.Fatalf("got lastIndex=%d lastTerm=%d, want 3/2", l.lastIndex(), l.lastTerm())
	}
	if l.term(2) != 1 || l.term(3) != 2 {
		t.Fatalf("unexpected terms: %d %d", l.term(2), l.term(3))
	}
	if !l.has(3) || l.has(4) || l.has(0) {
		t.Fatalf("has() wrong near boundaries")
	}
}

func TestLogTruncate(t *testing.T) {
	l := newLog()
	l.append(LogEntry{Index: 1, Term: 1}, LogEntry{Index: 2, Term: 1}, LogEntry{Index: 3, Term: 2})
	l.truncateFrom(2)
	if l.lastIndex() != 1 {
		t.Fatalf("after truncateFrom(2) lastIndex=%d, want 1", l.lastIndex())
	}
	l.append(LogEntry{Index: 2, Term: 5})
	if l.term(2) != 5 {
		t.Fatalf("expected re-appended term 5, got %d", l.term(2))
	}
}

func TestLogSliceFromIsCopy(t *testing.T) {
	l := newLog()
	l.append(LogEntry{Index: 1, Term: 1}, LogEntry{Index: 2, Term: 1})
	s := l.sliceFrom(1)
	s[0].Term = 99 // mutating the slice must not corrupt the log
	if l.term(1) == 99 {
		t.Fatalf("sliceFrom returned an aliasing slice")
	}
}

func TestLogCompact(t *testing.T) {
	l := newLog()
	for i := 1; i <= 5; i++ {
		l.append(LogEntry{Index: i, Term: i})
	}
	l.compact(3, 3) // discard <=3, keep 4,5
	if l.base() != 3 || l.baseTerm() != 3 {
		t.Fatalf("base=%d baseTerm=%d, want 3/3", l.base(), l.baseTerm())
	}
	if l.lastIndex() != 5 {
		t.Fatalf("lastIndex=%d after compact, want 5", l.lastIndex())
	}
	if l.has(3) || !l.has(4) {
		t.Fatalf("compaction kept the wrong entries")
	}
	if l.term(4) != 4 || l.term(5) != 5 {
		t.Fatalf("surviving entries have wrong terms")
	}
}

func TestLogCompactBeyondEndDiscardsAll(t *testing.T) {
	l := newLog()
	for i := 1; i <= 3; i++ {
		l.append(LogEntry{Index: i, Term: 1})
	}
	l.compact(5, 4) // upto beyond end => snapshot subsumes everything
	if l.base() != 5 || l.lastIndex() != 5 {
		t.Fatalf("base=%d last=%d, want 5/5", l.base(), l.lastIndex())
	}
	if l.term(5) != 4 {
		t.Fatalf("sentinel term=%d, want 4", l.term(5))
	}
}

func TestLogResetToSnapshot(t *testing.T) {
	l := newLog()
	l.append(LogEntry{Index: 1, Term: 1}, LogEntry{Index: 2, Term: 1})
	l.resetToSnapshot(10, 7)
	if l.base() != 10 || l.lastIndex() != 10 || l.baseTerm() != 7 {
		t.Fatalf("reset wrong: base=%d last=%d term=%d", l.base(), l.lastIndex(), l.baseTerm())
	}
}
