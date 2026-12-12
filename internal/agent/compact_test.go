package agent

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	"poolballast/internal/wire"
)

// fillSealed reserves, writes and seals a piece and returns it.
func fillSealed(t *testing.T, a *Arena, token string, size int64, marker byte) Piece {
	t.Helper()
	if _, err := a.Reserve(token, size, 0); err != nil {
		t.Fatalf("reserve %s: %v", token, err)
	}
	body := bytes.Repeat([]byte{marker}, int(size))
	if _, err := a.Write(token, 0, body); err != nil {
		t.Fatalf("write %s: %v", token, err)
	}
	sealed, err := a.Seal(token)
	if err != nil {
		t.Fatalf("seal %s: %v", token, err)
	}
	return sealed
}

func expectDigests(t *testing.T, a *Arena, tokens ...string) {
	t.Helper()
	for _, token := range tokens {
		p, err := a.Piece(token)
		if err != nil {
			t.Fatalf("piece %s: %v", token, err)
		}
		actual, err := a.Verify(token)
		if err != nil {
			t.Fatalf("verify %s: %v", token, err)
		}
		if actual != p.Digest {
			t.Fatalf("digest mismatch for %s", token)
		}
	}
}

// layoutSlot names one block of a test arena. Hole slots are reserved and
// released to punch a hole at an exact start block; sealed slots hold bytes.
type layoutSlot struct {
	token string
	hole  bool
}

// layout fills a fresh arena start-to-end following slots (single blocks each),
// seals every occupied slot, and only then releases hole slots. Releasing after
// the full arena is occupied guarantees the holes stay at their exact start
// block instead of being reused by the next first-fit reservation.
func layout(t *testing.T, a *Arena, slots []layoutSlot) map[string]Piece {
	t.Helper()
	for _, slot := range slots {
		if _, err := a.Reserve(slot.token, 4096, 0); err != nil {
			t.Fatal(err)
		}
	}
	pieces := make(map[string]Piece)
	for _, slot := range slots {
		if slot.hole {
			continue
		}
		if _, err := a.Write(slot.token, 0, bytes.Repeat([]byte{slot.token[0]}, 4096)); err != nil {
			t.Fatal(err)
		}
		sealed, err := a.Seal(slot.token)
		if err != nil {
			t.Fatal(err)
		}
		pieces[slot.token] = sealed
	}
	for _, slot := range slots {
		if slot.hole {
			if _, err := a.Release(slot.token); err != nil {
				t.Fatal(err)
			}
		}
	}
	return pieces
}

// Layout S H S H S H: three sealed pieces separated by single-block holes.
// A two-block request only fits after compaction within the byte budget.
func TestCompactionAssemblesContiguousExtent(t *testing.T) {
	a, err := Open(t.TempDir(), "north", 6*4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	layout(t, a, []layoutSlot{
		{"a", false}, {"h1", true}, {"b", false}, {"h2", true}, {"c", false}, {"h3", true},
	})
	view, err := a.Inventory()
	if err != nil || view.FreeBlocks != 3 || view.LargestFree != 1 {
		t.Fatalf("expected three single holes: %+v %v", view, err)
	}

	// Packing the three scattered sealed pieces into one run needs two
	// relocations (8192 logical bytes). One byte less budget must refuse and
	// leave the layout untouched.
	if _, err = a.Reserve("big", 2*4096, 8191); !wire.Is(err, "no_space") {
		t.Fatalf("under-budget compaction should be refused: %v", err)
	}
	view, _ = a.Inventory()
	if view.LargestFree != 1 {
		t.Fatalf("refused compaction changed the layout: largest=%d", view.LargestFree)
	}

	receipt, err := a.Reserve("big", 2*4096, 8192)
	if err != nil {
		t.Fatalf("compaction reserve: %v", err)
	}
	if receipt.Blocks != 2 || receipt.MovedBytes != 8192 || len(receipt.MovedTokens) != 2 {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}
	view, _ = a.Inventory()
	if view.UsedBlocks != 5 || view.FreeBlocks != 1 {
		t.Fatalf("layout after compaction: %+v", view)
	}
	granted, err := a.Piece("big")
	if err != nil || granted.Blocks != 2 {
		t.Fatalf("granted piece is not a two-block extent: %+v %v", granted, err)
	}
	// Every sealed object still reads its complete original bytes.
	for _, token := range []string{"a", "b", "c"} {
		data, rerr := a.Read(token, 0, 4096)
		if rerr != nil {
			t.Fatalf("read %s: %v", token, rerr)
		}
		marker := data[0]
		if !bytes.Equal(data, bytes.Repeat([]byte{marker}, 4096)) {
			t.Fatalf("bytes for %s changed after relocation", token)
		}
	}
	expectDigests(t, a, "a", "b", "c")

	// Reopen: persisted index still validates and sealed bytes remain readable.
	root := a.root
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	a, err = Open(root, "north", 6*4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	expectDigests(t, a, "a", "b", "c")
}

// Staged (uploading) pieces are immovable barriers: their extent stays fixed
// and their write cursor keeps accepting chunks while sealed neighbours move.
func TestCompactionNeverMovesStagedPieces(t *testing.T) {
	a, err := Open(t.TempDir(), "south", 6*4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	// Build S H U H S H where U is a staged (unsealed) upload: reserve every
	// slot first, seal the sealed ones and partially write the upload, then
	// release the hole slots last so gaps keep their exact positions.
	slots := []layoutSlot{
		{"a", false}, {"h1", true}, {"upload", false}, {"h2", true}, {"c", false}, {"h3", true},
	}
	for _, slot := range slots {
		if _, ferr := a.Reserve(slot.token, 4096, 0); ferr != nil {
			t.Fatal(ferr)
		}
	}
	for _, slot := range slots {
		if slot.hole || slot.token == "upload" {
			continue
		}
		if _, ferr := a.Write(slot.token, 0, bytes.Repeat([]byte{slot.token[0]}, 4096)); ferr != nil {
			t.Fatal(ferr)
		}
		if _, ferr := a.Seal(slot.token); ferr != nil {
			t.Fatal(ferr)
		}
	}
	if _, err = a.Write("upload", 0, bytes.Repeat([]byte{'u'}, 2048)); err != nil {
		t.Fatal(err)
	}
	for _, slot := range slots {
		if slot.hole {
			if _, ferr := a.Release(slot.token); ferr != nil {
				t.Fatal(ferr)
			}
		}
	}
	uploading, err := a.Piece("upload")
	if err != nil {
		t.Fatal(err)
	}
	uploadStart := uploading.Start
	view, _ := a.Inventory()
	if view.LargestFree != 1 || view.StagedBlocks != 1 {
		t.Fatalf("setup layout wrong: %+v", view)
	}

	// A successful compaction may relocate only sealed pieces; the staged upload
	// must keep its exact extent and write cursor regardless of the outcome.
	receipt, err := a.Reserve("big", 2*4096, 4*4096)
	if err != nil {
		t.Fatalf("compaction with sealed neighbours should succeed: %v", err)
	}
	for _, token := range receipt.MovedTokens {
		if token == "upload" {
			t.Fatal("planner moved the staged upload")
		}
	}
	current, err := a.Piece("upload")
	if err != nil || current.Start != uploadStart || current.Written != 2048 {
		t.Fatalf("staged piece moved or lost its write cursor: %+v %v", current, err)
	}
	// The upload continues to receive chunks exactly where it started.
	if _, err = a.Write("upload", 2048, bytes.Repeat([]byte{'v'}, 2048)); err != nil {
		t.Fatalf("staged upload stopped accepting chunks: %v", err)
	}
	sealed, err := a.Seal("upload")
	if err != nil || sealed.Start != uploadStart {
		t.Fatalf("seal changed the staged extent: %+v %v", sealed, err)
	}
}

// In-flight uploads fence the arena: when the fixed staged extents leave no
// region that can grow to the requested size, compaction refuses and every
// upload keeps its exact extent and write cursor.
func TestCompactionStagedBarrierPartitionsArena(t *testing.T) {
	a, err := Open(t.TempDir(), "south", 5*4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	// H | U1 | S | U2 | H: two staged uploads box the sealed piece, with a
	// single-block hole at each outer edge. No anchor can grow to two blocks
	// without meeting a staged neighbour, and the sealed piece has no hole that
	// would merge anything once evacuated.
	slots := []layoutSlot{
		{"h1", true}, {"up1", false}, {"a", false}, {"up2", false}, {"h2", true},
	}
	for _, slot := range slots {
		if _, ferr := a.Reserve(slot.token, 4096, 0); ferr != nil {
			t.Fatal(ferr)
		}
	}
	// Only "a" is sealed; the two uploads stay staged.
	if _, ferr := a.Write("a", 0, bytes.Repeat([]byte{'a'}, 4096)); ferr != nil {
		t.Fatal(ferr)
	}
	if _, ferr := a.Seal("a"); ferr != nil {
		t.Fatal(ferr)
	}
	if _, err = a.Write("up1", 0, bytes.Repeat([]byte{'1'}, 1024)); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Write("up2", 0, bytes.Repeat([]byte{'2'}, 2048)); err != nil {
		t.Fatal(err)
	}
	for _, slot := range slots {
		if slot.hole {
			if _, ferr := a.Release(slot.token); ferr != nil {
				t.Fatal(ferr)
			}
		}
	}
	up1, err := a.Piece("up1")
	if err != nil {
		t.Fatal(err)
	}
	up2, err := a.Piece("up2")
	if err != nil {
		t.Fatal(err)
	}
	view, _ := a.Inventory()
	if view.FreeBlocks != 2 || view.LargestFree != 1 || view.StagedBlocks != 2 {
		t.Fatalf("setup layout wrong: %+v", view)
	}
	if _, err = a.Reserve("wide", 2*4096, 8*4096); !wire.Is(err, "no_space") {
		t.Fatalf("staged barrier must partition the arena: %v", err)
	}
	for _, want := range []struct {
		token   string
		start   int64
		written int64
	}{
		{"up1", up1.Start, 1024}, {"up2", up2.Start, 2048},
	} {
		got, gerr := a.Piece(want.token)
		if gerr != nil || got.Start != want.start || got.Written != want.written {
			t.Fatalf("staged upload %s disturbed: %+v %v", want.token, got, gerr)
		}
	}
	expectDigests(t, a, "a")
	// Both uploads continue to accept chunks at their original extents.
	if _, err = a.Write("up1", 1024, bytes.Repeat([]byte{'x'}, 3072)); err != nil {
		t.Fatalf("up1 cannot continue: %v", err)
	}
	if _, err = a.Write("up2", 2048, bytes.Repeat([]byte{'y'}, 2048)); err != nil {
		t.Fatalf("up2 cannot continue: %v", err)
	}
}

// Total free blocks below the request size is rejected outright even with a
// large budget; the original layout stays usable.
func TestCompactionRefusedWhenCapacityExhausted(t *testing.T) {
	a, err := Open(t.TempDir(), "north", 4*4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	fillSealed(t, a, "a", 4096, 'a')
	fillSealed(t, a, "b", 4096, 'b')
	fillSealed(t, a, "c", 4096, 'c')
	hole, _ := a.Reserve("hole", 4096, 0)
	if _, err = a.Release(hole.Token); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Reserve("big", 2*4096, 4*4096); !wire.Is(err, "no_space") {
		t.Fatalf("expected refusal: %v", err)
	}
	view, _ := a.Inventory()
	if view.FreeBlocks != 1 || view.LargestFree != 1 {
		t.Fatalf("layout changed on refusal: %+v", view)
	}
	// The single free block remains writable afterwards.
	p, err := a.Reserve("after", 4096, 0)
	if err != nil || p.Blocks != 1 {
		t.Fatalf("arena unusable after refused compaction: %+v %v", p, err)
	}
}

// A larger-than-block object keeps its full logical bytes across relocation,
// including the partial final block's slack region.
func TestCompactionPreservesMultiBlockObject(t *testing.T) {
	const blockSize = int64(4096)
	// Three blocks for the large object plus four sealed/hole pairs.
	a, err := Open(t.TempDir(), "north", 11*blockSize, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	// large spans blocks 0-2 (8199 logical bytes, slack tail in block 2), then
	// S H S H S H S H -> four single-block holes among four sealed pieces.
	largeBody := make([]byte, 2*blockSize+7)
	for i := range largeBody {
		largeBody[i] = byte(i*37 + 11)
	}
	if _, err = a.Reserve("large", int64(len(largeBody)), 0); err != nil {
		t.Fatal(err)
	}
	layout(t, a, []layoutSlot{
		{"a", false}, {"h1", true}, {"b", false}, {"h2", true},
		{"c", false}, {"h3", true}, {"d", false}, {"h4", true},
	})
	if _, err = a.Write("large", 0, largeBody); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Seal("large"); err != nil {
		t.Fatal(err)
	}
	wantDigest := fmt.Sprintf("%x", sha256.Sum256(largeBody))
	view, _ := a.Inventory()
	if view.LargestFree != 1 || view.FreeBlocks != 4 {
		t.Fatalf("setup layout wrong: %+v", view)
	}
	// Four free single blocks; a three-block request requires sealed moves.
	receipt, err := a.Reserve("wide", 3*blockSize, 11*blockSize)
	if err != nil {
		t.Fatalf("compaction: %v", err)
	}
	if receipt.Blocks != 3 || receipt.MovedBytes == 0 {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}
	got, err := a.Read("large", 0, int64(len(largeBody)))
	if err != nil {
		t.Fatalf("read large: %v", err)
	}
	if !bytes.Equal(got, largeBody) {
		t.Fatalf("multi-block object bytes changed after move")
	}
	actual, err := a.Verify("large")
	if err != nil || actual != wantDigest {
		t.Fatalf("digest after move: %s %v", actual, err)
	}
	expectDigests(t, a, "a", "b", "c", "d")
}

// First fit still wins without spending any budget.
func TestCompactionSkippedWhenExtentAlreadyFits(t *testing.T) {
	a, err := Open(t.TempDir(), "north", 4*4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	fillSealed(t, a, "a", 4096, 'a')
	receipt, err := a.Reserve("b", 2*4096, 1)
	if err != nil || receipt.Blocks != 2 || receipt.MovedBytes != 0 || len(receipt.MovedTokens) != 0 {
		t.Fatalf("ordinary fit should not compact: %+v %v", receipt, err)
	}
}

// Edge compaction slides a multi-block piece into an overlapping destination.
// The memmove-ordered executor must preserve every logical byte.
func TestCompactionOverlappingSlidePreservesBytes(t *testing.T) {
	const blockSize = int64(4096)
	a, err := Open(t.TempDir(), "north", 4*blockSize, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	// Layout on four blocks: H | big | big | H. The two-block sealed piece sits
	// at blocks 1-2 with a single-block hole on each side. A two-block request
	// forces left packing to slide the piece onto blocks 0-1, overlapping its
	// own block 1, which exercises the memmove-direction copy.
	left, err := a.Reserve("left", blockSize, 0)
	if err != nil {
		t.Fatal(err)
	}
	big, err := a.Reserve("big", 2*blockSize, 0)
	if err != nil {
		t.Fatal(err)
	}
	right, err := a.Reserve("right", blockSize, 0)
	if err != nil {
		t.Fatal(err)
	}
	if big.Start != 1 || big.Blocks != 2 {
		t.Fatalf("expected big at blocks 1-2, got start=%d blocks=%d", big.Start, big.Blocks)
	}
	body := make([]byte, 2*blockSize)
	for i := range body {
		body[i] = byte(i*29 + 3)
	}
	if _, err = a.Write("big", 0, body); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Seal("big"); err != nil {
		t.Fatal(err)
	}
	// Punch the side holes after the middle piece is sealed.
	if _, err = a.Release(left.Token); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Release(right.Token); err != nil {
		t.Fatal(err)
	}
	wantDigest := fmt.Sprintf("%x", sha256.Sum256(body))
	view, _ := a.Inventory()
	if view.LargestFree != 1 || view.FreeBlocks != 2 {
		t.Fatalf("setup layout wrong: %+v", view)
	}
	receipt, err := a.Reserve("wide", 2*blockSize, 4*blockSize)
	if err != nil {
		t.Fatalf("overlapping compaction: %v", err)
	}
	if len(receipt.MovedTokens) == 0 {
		t.Fatal("expected at least one relocation")
	}
	got, err := a.Read("big", 0, int64(len(body)))
	if err != nil {
		t.Fatalf("read big: %v", err)
	}
	if !bytes.Equal(got, body) {
		t.Fatalf("piece corrupted by overlapping slide")
	}
	actual, err := a.Verify("big")
	if err != nil || actual != wantDigest {
		t.Fatalf("digest after overlapping slide: %s %v", actual, err)
	}
	// Reopen and confirm the persisted index still serves the moved bytes.
	root := a.root
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(root, "north", 4*blockSize, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	again, err := reopened.Read("big", 0, int64(len(body)))
	if err != nil || !bytes.Equal(again, body) {
		t.Fatalf("bytes after reopen: %v", err)
	}
}
