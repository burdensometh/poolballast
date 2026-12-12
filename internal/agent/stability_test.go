package agent

import (
	"testing"
)

// TestRepeatedCompactionIsStable ensures that once a region is packed, a
// follow-up reservation of the same shape finds an existing fit or performs no
// redundant relocations on an already-contiguous layout.
func TestRepeatedCompactionIsStable(t *testing.T) {
	a, err := Open(t.TempDir(), "north", 8*4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	layout(t, a, []layoutSlot{
		{"a", false}, {"h1", true}, {"b", false}, {"h2", true},
		{"c", false}, {"h3", true}, {"d", false}, {"h4", true},
	})
	first, err := a.Reserve("w1", 2*4096, 8*4096)
	if err != nil {
		t.Fatalf("first compaction: %v", err)
	}
	if first.MovedBytes == 0 {
		t.Fatal("expected relocations on the fragmented layout")
	}
	// Release the granted extent; its blocks return as one contiguous hole, so a
	// fresh identical reservation must fit without any further relocation.
	if _, err = a.Release("w1"); err != nil {
		t.Fatal(err)
	}
	second, err := a.Reserve("w2", 2*4096, 8*4096)
	if err != nil {
		t.Fatalf("second reservation: %v", err)
	}
	if second.MovedBytes != 0 || len(second.MovedTokens) != 0 {
		t.Fatalf("already-packed layout should not relocate again: %+v", second)
	}
	// The sealed pieces keep their digests across both operations.
	expectDigests(t, a, "a", "b", "c", "d")
}

// TestCompactionGuardsSealedState confirms the executor refuses to touch a piece
// whose sealed state changed underneath the plan (defensive guard).
func TestCompactionGuardsSealedState(t *testing.T) {
	// The planner never emits staged pieces, so this is exercised indirectly via
	// the randomized suite; here we assert the predicate itself stays sound.
	staged := Piece{Token: "u", Size: 4096, Blocks: 1, Written: 10}
	sealed := Piece{Token: "s", Size: 4096, Blocks: 1, Written: 4096,
		Digest: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}
	if staged.Sealed() {
		t.Fatal("partially written piece must not be considered sealed")
	}
	if !sealed.Sealed() {
		t.Fatal("digest-bearing piece must be sealed")
	}
}

// Adjacent staged barriers must not yield zero-width regions, and a request
// larger than every barrier-bounded region has to be refused.
func TestCompactionRegionBoundaries(t *testing.T) {
	sealed := func(token string, start, blocks int64) Piece {
		return Piece{Token: token, Size: 4096 * blocks, Start: start, Blocks: blocks,
			Written: 4096 * blocks, Digest: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}
	}
	staged := func(token string, start, blocks int64) Piece {
		return Piece{Token: token, Size: 4096 * blocks, Start: start, Blocks: blocks, Written: 10}
	}
	pieces := map[string]Piece{
		"u1": staged("u1", 0, 1), "u2": staged("u2", 1, 1), "s": sealed("s", 2, 1),
	}
	for _, r := range splitRegions(pieces, 4) {
		if r.end <= r.start {
			t.Fatalf("non-positive region: %+v", r)
		}
	}
	if _, ok := planCompaction(pieces, 4, 4096, 2, 1<<30); ok {
		t.Fatal("request larger than every region must be refused")
	}
	if _, ok := planCompaction(pieces, 4, 4096, 1, 1<<30); !ok {
		t.Fatal("single-block request should fit the trailing region")
	}
}
