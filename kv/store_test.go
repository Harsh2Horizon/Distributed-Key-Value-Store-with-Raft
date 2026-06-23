package kv

import "testing"

func TestStoreBasicOps(t *testing.T) {
	s := NewStore()

	if r := s.Apply(Op{Type: OpGet, Key: "a"}); r.Found {
		t.Fatal("get of missing key should not be found")
	}
	s.Apply(Op{Type: OpPut, Key: "a", Value: "1", ClientID: "c", Seq: 1})
	if r := s.Apply(Op{Type: OpGet, Key: "a"}); !r.Found || r.Value != "1" {
		t.Fatalf("get after put = %+v", r)
	}
	if r := s.Apply(Op{Type: OpDelete, Key: "a", ClientID: "c", Seq: 2}); !r.Found {
		t.Fatal("delete of existing key should report found")
	}
	if r := s.Apply(Op{Type: OpGet, Key: "a"}); r.Found {
		t.Fatal("get after delete should not be found")
	}
}

func TestStoreCAS(t *testing.T) {
	s := NewStore()
	s.Apply(Op{Type: OpPut, Key: "k", Value: "old", ClientID: "c", Seq: 1})

	// Mismatched compare must not swap.
	if r := s.Apply(Op{Type: OpCAS, Key: "k", Compare: "wrong", Value: "new", ClientID: "c", Seq: 2}); r.Found {
		t.Fatal("CAS with wrong compare should fail")
	}
	if r := s.Apply(Op{Type: OpGet, Key: "k"}); r.Value != "old" {
		t.Fatalf("value mutated by failed CAS: %q", r.Value)
	}
	// Matching compare swaps.
	if r := s.Apply(Op{Type: OpCAS, Key: "k", Compare: "old", Value: "new", ClientID: "c", Seq: 3}); !r.Found {
		t.Fatal("CAS with correct compare should succeed")
	}
	if r := s.Apply(Op{Type: OpGet, Key: "k"}); r.Value != "new" {
		t.Fatalf("CAS did not swap: %q", r.Value)
	}
}

// TestStoreDedup verifies that replaying a mutating op with a stale (already
// applied) sequence number for a client does not mutate state a second time —
// the property that makes client retries safe under exactly-once semantics.
func TestStoreDedup(t *testing.T) {
	s := NewStore()

	// A counter-style increment expressed as read-modify-write via CAS would be
	// the real concern; here we use Put of distinct values to detect re-apply.
	s.Apply(Op{Type: OpPut, Key: "k", Value: "first", ClientID: "c1", Seq: 5})

	// A later op from the same client at the same seq is a duplicate retry.
	r := s.Apply(Op{Type: OpPut, Key: "k", Value: "SHOULD-BE-IGNORED", ClientID: "c1", Seq: 5})
	if got := s.Apply(Op{Type: OpGet, Key: "k"}); got.Value != "first" {
		t.Fatalf("duplicate op was applied: value=%q", got.Value)
	}
	// The duplicate returns the cached result of the original application.
	_ = r

	// A new, higher seq from the same client applies normally.
	s.Apply(Op{Type: OpPut, Key: "k", Value: "second", ClientID: "c1", Seq: 6})
	if got := s.Apply(Op{Type: OpGet, Key: "k"}); got.Value != "second" {
		t.Fatalf("higher-seq op did not apply: %q", got.Value)
	}

	// A different client at the same seq is independent and applies.
	s.Apply(Op{Type: OpPut, Key: "k", Value: "third", ClientID: "c2", Seq: 5})
	if got := s.Apply(Op{Type: OpGet, Key: "k"}); got.Value != "third" {
		t.Fatalf("cross-client seq was wrongly deduped: %q", got.Value)
	}
}

func TestStoreSnapshotRestore(t *testing.T) {
	s := NewStore()
	s.Apply(Op{Type: OpPut, Key: "a", Value: "1", ClientID: "c", Seq: 1})
	s.Apply(Op{Type: OpPut, Key: "b", Value: "2", ClientID: "c", Seq: 2})
	snap := s.Snapshot()

	restored := NewStore()
	restored.Restore(snap)
	if r := restored.Apply(Op{Type: OpGet, Key: "a"}); r.Value != "1" {
		t.Fatalf("restore lost key a: %+v", r)
	}
	if r := restored.Apply(Op{Type: OpGet, Key: "b"}); r.Value != "2" {
		t.Fatalf("restore lost key b: %+v", r)
	}
	// Dedup state must survive the snapshot: replaying Seq 2 is still a no-op.
	restored.Apply(Op{Type: OpPut, Key: "b", Value: "CHANGED", ClientID: "c", Seq: 2})
	if r := restored.Apply(Op{Type: OpGet, Key: "b"}); r.Value != "2" {
		t.Fatalf("dedup table not restored from snapshot: %q", r.Value)
	}
}
