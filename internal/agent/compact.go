package agent

import (
	"sort"
	"time"

	"poolballast/internal/wire"
)

// ReserveReceipt is returned by a reservation. It embeds the physical piece and
// additionally reports any in-pool compaction performed to make room.
type ReserveReceipt struct {
	Piece
	// MovedBytes is the total logical byte count relocated while compacting.
	// Zero means the existing layout already had a fitting extent.
	MovedBytes int64 `json:"moved_bytes"`
	// MovedTokens lists the distinct sealed pieces that were relocated, in
	// deterministic order. A piece may be relocated more than once.
	MovedTokens []string `json:"moved_tokens,omitempty"`
}

// plannedMove is one sealed-piece relocation decided by the pure planner.
// Offsets are block starts and cost is measured in the piece's logical bytes.
type plannedMove struct {
	token string
	from  int64
	to    int64
	cost  int64
}

type compactionPlan struct {
	moves     []plannedMove
	spent     int64
	anchorAt  int64
	moveCount int
}

// layoutHoles returns the free extents of a layout ordered by start block.
func layoutHoles(pieces map[string]Piece, capacity int64) []Extent {
	ordered := make([]Piece, 0, len(pieces))
	for _, p := range pieces {
		ordered = append(ordered, p)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Start < ordered[j].Start })
	holes := make([]Extent, 0)
	var cursor int64
	for _, p := range ordered {
		if p.Start > cursor {
			holes = append(holes, Extent{Start: cursor, Blocks: p.Start - cursor})
		}
		cursor = p.Start + p.Blocks
	}
	if cursor < capacity {
		holes = append(holes, Extent{Start: cursor, Blocks: capacity - cursor})
	}
	return holes
}

// firstFit returns the earliest hole large enough for blocks.
func firstFit(holes []Extent, blocks int64) (int64, bool) {
	for _, hole := range holes {
		if hole.Blocks >= blocks {
			return hole.Start, true
		}
	}
	return 0, false
}

// planCompaction searches for a sequence of sealed-piece relocations that
// creates a contiguous extent of needBlocks, without spending more than
// budgetBytes. It is a pure function: no byte is moved and no index is touched,
// so a rejected request leaves the physical layout exactly as it was.
//
// Staged (unsealed) pieces are immovable barriers. They partition the arena
// into independent regions: a relocated piece can never cross a staged extent,
// because every destination must already be a hole and the barrier occupies
// blocks on both sides of every route. Within one region there are only sealed
// pieces and holes, so the pieces can be rearranged freely by moving each into
// an existing hole. A region whose sealed set plus its holes span at least
// needBlocks can therefore always be compacted to make room.
//
// For each candidate region the planner simulates packing the sealed pieces
// against each edge, recording only the pieces that actually change block. The
// cheapest region and direction whose relocation cost fits the budget wins;
// ties prefer fewer moves and then the lowest region start, which keeps the
// plan deterministic.
func planCompaction(pieces map[string]Piece, capacity, blockSize, needBlocks, budgetBytes int64) (compactionPlan, bool) {
	initial := layoutHoles(pieces, capacity)
	for _, hole := range initial {
		if hole.Blocks >= needBlocks {
			return compactionPlan{}, true // ordinary first fit handles it
		}
	}
	regions := splitRegions(pieces, capacity)
	var best *compactionPlan
	for _, region := range regions {
		plan, ok := compactRegion(pieces, region, needBlocks, budgetBytes)
		if !ok {
			continue
		}
		if best == nil || plan.spent < best.spent ||
			(plan.spent == best.spent && plan.moveCount < best.moveCount) ||
			(plan.spent == best.spent && plan.moveCount == best.moveCount && plan.anchorAt < best.anchorAt) {
			chosen := plan
			best = &chosen
		}
	}
	if best == nil {
		return compactionPlan{}, false
	}
	return *best, true
}

// region is a span of blocks between two staged barriers (or arena edges) that
// no relocation may cross.
type region struct {
	start int64
	end   int64 // exclusive
}

// splitRegions returns the block spans separated by staged pieces. Sealed
// pieces and holes lie inside regions; staged pieces themselves are excluded.
func splitRegions(pieces map[string]Piece, capacity int64) []region {
	barriers := make([]Piece, 0)
	for _, p := range pieces {
		if !p.Sealed() {
			barriers = append(barriers, p)
		}
	}
	sort.Slice(barriers, func(i, j int) bool { return barriers[i].Start < barriers[j].Start })
	regions := make([]region, 0, len(barriers)+1)
	cursor := int64(0)
	for _, barrier := range barriers {
		if barrier.Start > cursor {
			regions = append(regions, region{cursor, barrier.Start})
		}
		cursor = barrier.Start + barrier.Blocks
	}
	if cursor < capacity {
		regions = append(regions, region{cursor, capacity})
	}
	return regions
}

// compactRegion computes an executable packing of one region's sealed pieces
// and returns the cheapest direction (left or right edge packing) whose
// relocation cost fits the budget. A returned sequence moves every piece into a
// block range that is free at that step, so it can be replayed verbatim against
// the real arena.
func compactRegion(pieces map[string]Piece, reg region, needBlocks, budgetBytes int64) (compactionPlan, bool) {
	inside := make([]Piece, 0)
	var sealedBlocks int64
	for _, p := range pieces {
		if p.Start >= reg.start && p.Start+p.Blocks <= reg.end {
			if !p.Sealed() {
				return compactionPlan{}, false // defensive: regions hold no barriers
			}
			inside = append(inside, p)
			sealedBlocks += p.Blocks
		}
	}
	holeBlocks := reg.end - reg.start - sealedBlocks
	// Packing merges every hole into one run; the request fits only if the
	// region is wide enough and contains enough free blocks.
	if reg.end-reg.start < needBlocks || holeBlocks < needBlocks {
		return compactionPlan{}, false
	}
	sort.Slice(inside, func(i, j int) bool {
		if inside[i].Start != inside[j].Start {
			return inside[i].Start < inside[j].Start
		}
		return inside[i].Token < inside[j].Token
	})
	left, leftOK := packDirection(inside, reg, budgetBytes, false)
	right, rightOK := packDirection(inside, reg, budgetBytes, true)
	switch {
	case leftOK && rightOK:
		if left.spent < right.spent ||
			(left.spent == right.spent && left.moveCount <= right.moveCount) {
			return left, true
		}
		return right, true
	case leftOK:
		return left, true
	case rightOK:
		return right, true
	default:
		return compactionPlan{}, false
	}
}

// packDirection simulates packing sealed pieces to one edge of a region. When
// packRight is false, pieces are walked left-to-right and placed at successive
// free slots from the region's left edge; otherwise they are walked
// right-to-left and placed against the right edge. Every relocation target is a
// currently free range, which makes the produced ordering physically replayable.
func packDirection(ordered []Piece, reg region, budgetBytes int64, packRight bool) (compactionPlan, bool) {
	used := map[int64]string{}
	sizes := make(map[string]int64, len(ordered))
	logical := make(map[string]int64, len(ordered))
	for _, p := range ordered {
		sizes[p.Token] = p.Blocks
		logical[p.Token] = p.Size
		for b := p.Start; b < p.Start+p.Blocks; b++ {
			used[b] = p.Token
		}
	}
	freeBlock := func(b int64, mover string) bool {
		owner, occupied := used[b]
		return b >= reg.start && b < reg.end && (!occupied || owner == mover)
	}
	plan := compactionPlan{anchorAt: reg.start, moves: make([]plannedMove, 0)}
	indexes := make([]int, len(ordered))
	for i := range indexes {
		if packRight {
			indexes[i] = len(ordered) - 1 - i
		} else {
			indexes[i] = i
		}
	}
	cursor := reg.start
	if packRight {
		cursor = reg.end
	}
	for _, idx := range indexes {
		p := ordered[idx]
		need := sizes[p.Token]
		var dest int64
		if packRight {
			cursor -= need
			dest = cursor
		} else {
			dest = cursor
			cursor += need
		}
		if dest == p.Start {
			continue
		}
		// The destination must be free at this step of the simulation. Blocks the
		// moving piece currently owns count as free because its old extent is
		// released by this same move.
		for b := dest; b < dest+need; b++ {
			if !freeBlock(b, p.Token) {
				return compactionPlan{}, false
			}
		}
		plan.moves = append(plan.moves, plannedMove{token: p.Token, from: p.Start, to: dest, cost: logical[p.Token]})
		plan.spent += logical[p.Token]
		plan.moveCount++
		for b := p.Start; b < p.Start+need; b++ {
			delete(used, b)
		}
		for b := dest; b < dest+need; b++ {
			used[b] = p.Token
		}
	}
	if plan.spent > budgetBytes {
		return compactionPlan{}, false
	}
	return plan, true
}

// relocate physically copies one sealed piece to destStart, verifies the bytes
// at the destination against the sealed digest, and only then switches the
// index to the new extent. The caller must hold the arena write lock.
//
// Source and destination extents may overlap (edge compaction slides pieces by
// a few blocks). The copy therefore follows memmove ordering: forward when the
// destination is at or after the source, backward when it is before, so every
// byte is read before it can be overwritten. Memory use stays bounded by one
// chunk buffer regardless of object size.
func (a *Arena) relocate(p Piece, destStart int64) error {
	blockSize := a.state.BlockSize
	sourceBase := p.Start * blockSize
	destBase := destStart * blockSize
	length := p.Size
	buffer := make([]byte, wire.MaxChunk)
	if destBase <= sourceBase {
		for off := int64(0); off < length; {
			n := min(length-off, int64(len(buffer)))
			if _, err := a.file.ReadAt(buffer[:n], sourceBase+off); err != nil {
				return err
			}
			if _, err := a.file.WriteAt(buffer[:n], destBase+off); err != nil {
				return err
			}
			off += n
		}
	} else {
		for remaining := length; remaining > 0; {
			n := min(remaining, int64(len(buffer)))
			off := remaining - n
			if _, err := a.file.ReadAt(buffer[:n], sourceBase+off); err != nil {
				return err
			}
			if _, err := a.file.WriteAt(buffer[:n], destBase+off); err != nil {
				return err
			}
			remaining -= n
		}
	}
	if err := a.file.Sync(); err != nil {
		return err
	}
	verify := p
	verify.Start = destStart
	digest, err := a.digest(verify)
	if err != nil {
		return err
	}
	if digest != p.Digest {
		return wire.Unavailable("relocated piece digest differs from the sealed bytes")
	}
	next := a.next()
	p.Start = destStart
	p.ModifiedAt = time.Now().UTC()
	next.Pieces[p.Token] = p
	return a.store(next)
}

// compactAndReserve runs a planned compaction and then grants the reservation
// from the resulting layout. The caller holds the write lock and has already
// established that no existing hole fits.
func (a *Arena) compactAndReserve(token string, size, blocks, budget int64) (ReserveReceipt, error) {
	plan, ok := planCompaction(a.state.Pieces, a.state.CapacityBlocks, a.state.BlockSize, blocks, budget)
	if !ok {
		return ReserveReceipt{}, wire.Full("no contiguous extent large enough within the move budget")
	}
	if len(plan.moves) == 0 {
		return ReserveReceipt{}, wire.Full("no contiguous extent large enough")
	}
	movedTokens := make(map[string]struct{})
	var movedBytes int64
	for _, move := range plan.moves {
		p, err := a.inspect(move.token)
		if err != nil {
			return ReserveReceipt{}, err
		}
		if !p.Sealed() || p.Start != move.from {
			return ReserveReceipt{}, wire.Unavailable("arena layout changed during compaction")
		}
		if err = a.relocate(p, move.to); err != nil {
			return ReserveReceipt{}, err
		}
		movedTokens[move.token] = struct{}{}
		movedBytes += move.cost
	}
	hole, ok := firstFit(layoutHoles(a.state.Pieces, a.state.CapacityBlocks), blocks)
	if !ok {
		return ReserveReceipt{}, wire.Unavailable("compaction did not produce the planned extent")
	}
	now := time.Now().UTC()
	p := Piece{Token: token, Size: size, Start: hole, Blocks: blocks, CreatedAt: now, ModifiedAt: now}
	next := a.next()
	next.Pieces[token] = p
	if err := a.store(next); err != nil {
		return ReserveReceipt{}, err
	}
	tokens := make([]string, 0, len(movedTokens))
	for name := range movedTokens {
		tokens = append(tokens, name)
	}
	sort.Strings(tokens)
	return ReserveReceipt{Piece: p, MovedBytes: movedBytes, MovedTokens: tokens}, nil
}
