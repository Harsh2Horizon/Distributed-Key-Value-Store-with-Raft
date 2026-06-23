package storage

import (
	"bytes"
	"testing"
)

func TestFileStorageRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	if got, _ := s.ReadState(); got != nil {
		t.Fatalf("fresh storage should have no state, got %q", got)
	}
	if got, _ := s.ReadSnapshot(); got != nil {
		t.Fatalf("fresh storage should have no snapshot, got %q", got)
	}

	if err := s.SaveState([]byte("hard-state-v1")); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.ReadState(); !bytes.Equal(got, []byte("hard-state-v1")) {
		t.Fatalf("state round-trip failed: %q", got)
	}

	if err := s.SaveStateAndSnapshot([]byte("hard-state-v2"), []byte("snap-v1")); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.ReadState(); !bytes.Equal(got, []byte("hard-state-v2")) {
		t.Fatalf("state after snapshot save: %q", got)
	}
	if got, _ := s.ReadSnapshot(); !bytes.Equal(got, []byte("snap-v1")) {
		t.Fatalf("snapshot round-trip failed: %q", got)
	}
}

func TestFileStoragePersistsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveStateAndSnapshot([]byte("state"), []byte("snapshot")); err != nil {
		t.Fatal(err)
	}

	// Reopen as a fresh handle, simulating a process restart.
	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := s2.ReadState(); !bytes.Equal(got, []byte("state")) {
		t.Fatalf("state did not persist across reopen: %q", got)
	}
	if got, _ := s2.ReadSnapshot(); !bytes.Equal(got, []byte("snapshot")) {
		t.Fatalf("snapshot did not persist across reopen: %q", got)
	}
}
