package agent

import (
	"fmt"
	"math/rand"
	"testing"
)

// replayPlan validates that every planned move targets a currently free,
// in-region range and that after all moves a needBlocks hole exists. It mirrors
// the executor's preconditions without touching any file.
func replayPlan(t *testing.T, initial map[string]Piece, capacity, needBlocks int64, plan compactionPlan) {
	t.Helper()
	used := map[int64]string{}
	starts := map[string]int64{}
	sizes := map[string]int64{}
	for token, p := range initial {
		starts[token] = p.Start
		sizes[token] = p.Blocks
		for b := p.Start; b < p.Start+p.Blocks; b++ {
			used[b] = token
		}
	}
	for _, move := range plan.moves {
		owner, ok := initial[move.token]
		if !ok || !owner.Sealed() {
			t.Fatalf("plan moves unknown or unsealed piece %q", move.token)
		}
		if starts[move.token] != move.from {
			t.Fatalf("move %s starts at %d but piece is at %d", move.token, move.from, starts[move.token])
		}
		for b := move.to; b < move.to+sizes[move.token]; b++ {
			// The destination may overlap the mover's own extent (edge sliding is
			// executed with memmove ordering), but must never touch another piece.
			if holder, occupied := used[b]; occupied && holder != move.token {
				t.Fatalf("move %s into block %d already held by %s", move.token, b, holder)
			}
			if b < 0 || b >= capacity {
				t.Fatalf("move %s outside arena", move.token)
			}
		}
		for b := move.from; b < move.from+sizes[move.token]; b++ {
			delete(used, b)
		}
		for b := move.to; b < move.to+sizes[move.token]; b++ {
			used[b] = move.token
		}
		starts[move.token] = move.to
	}
	largest := int64(0)
	var run int64
	for b := int64(0); b < capacity; b++ {
		if _, occupied := used[b]; !occupied {
			run++
			largest = max(largest, run)
		} else {
			run = 0
		}
	}
	if largest < needBlocks {
		t.Fatalf("after plan largest hole is %d, need %d", largest, needBlocks)
	}
}

// TestPlannerRandomizedLayouts builds many random fragmented arenas (mixing
// sealed and staged pieces) and checks every accepted plan is executable,
// stays within budget, and never relocates a staged piece.
func TestPlannerRandomizedLayouts(t *testing.T) {
	rng := rand.New(rand.NewSource(20261212))
	for iter := 0; iter < 1500; iter++ {
		capacity := int64(4 + rng.Intn(24))
		pieces := map[string]Piece{}
		b := int64(0)
		seq := 0
		for b < capacity {
			blocks := int64(1 + rng.Intn(int(min(3, capacity-b))))
			// Leave some blocks as holes.
			if rng.Intn(3) == 0 {
				b += blocks
				continue
			}
			token := fmt.Sprintf("p%d", seq)
			seq++
			size := blocks * 4096
			p := Piece{Token: token, Size: size, Start: b, Blocks: blocks, Written: size}
			if rng.Intn(4) != 0 {
				// Sealed piece: roughly three quarters of occupants.
				p.Digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
			} else {
				// Staged piece: partially written, must never move.
				p.Written = size / 2
			}
			pieces[token] = p
			b += blocks
		}
		need := int64(1 + rng.Intn(3))
		plan, ok := planCompaction(pieces, capacity, 4096, need, 1<<30)
		if !ok {
			// Refusal is acceptable only when no region can physically hold need
			// contiguous blocks given the staged barriers.
			if plannerShouldFit(pieces, capacity, need) {
				t.Fatalf("iter %d: planner refused a feasible layout need=%d pieces=%v",
					iter, need, pieces)
			}
			continue
		}
		for _, move := range plan.moves {
			if !pieces[move.token].Sealed() {
				t.Fatalf("iter %d: planner moved staged piece %s", iter, move.token)
			}
		}
		replayPlan(t, pieces, capacity, need, plan)
	}
}

// plannerShouldFit independently decides feasibility: a request fits iff some
// region between staged barriers spans at least need blocks and contains at
// least need free blocks after its sealed pieces are packed.
func plannerShouldFit(pieces map[string]Piece, capacity, need int64) bool {
	for _, reg := range splitRegions(pieces, capacity) {
		var sealed, span int64
		span = reg.end - reg.start
		for _, p := range pieces {
			if p.Start >= reg.start && p.Start+p.Blocks <= reg.end && p.Sealed() {
				sealed += p.Blocks
			}
		}
		if span >= need && span-sealed >= need {
			return true
		}
	}
	return false
}

// TestPlannerHonorsBudget ensures a plan never exceeds the granted byte budget
// and that shrinking the budget rejects plans that cost more.
func TestPlannerHonorsBudget(t *testing.T) {
	sealed := func(token string, start int64) Piece {
		return Piece{Token: token, Size: 4096, Start: start, Blocks: 1,
			Written: 4096, Digest: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}
	}
	pieces := map[string]Piece{"a": sealed("a", 0), "b": sealed("b", 2), "c": sealed("c", 4)}
	full, ok := planCompaction(pieces, 6, 4096, 2, 1<<30)
	if !ok {
		t.Fatal("expected a feasible plan with a large budget")
	}
	if full.spent <= 0 {
		t.Fatal("expected a non-zero compaction cost")
	}
	for _, move := range full.moves {
		if move.cost <= 0 {
			t.Fatal("move cost must be positive logical bytes")
		}
	}
	replayPlan(t, pieces, 6, 2, full)
	if _, ok = planCompaction(pieces, 6, 4096, 2, full.spent-1); ok {
		t.Fatal("plan with a budget below its cost must be rejected")
	}
	if _, ok = planCompaction(pieces, 6, 4096, 2, full.spent); !ok {
		t.Fatal("exact-cost budget should be accepted")
	}
}
