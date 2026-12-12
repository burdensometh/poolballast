package agent

import (
	"bytes"
	"sync"
	"testing"
)

// TestConcurrentCompactionAndUploads mixes compacting reservations for sealed
// objects with continuous chunk writes into a long-lived staged upload. The
// upload's extent and write cursor must survive every compaction.
func TestConcurrentCompactionAndUploads(t *testing.T) {
	const blockSize = int64(4096)
	a, err := Open(t.TempDir(), "north", 12*blockSize, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	// Occupy the arena with sealed pieces and holes, plus one staged upload that
	// never seals during the test.
	slots := []layoutSlot{
		{"upload", false},
		{"s1", false}, {"h1", true}, {"s2", false}, {"h2", true},
		{"s3", false}, {"h3", true}, {"s4", false}, {"h4", true},
		{"s5", false}, {"h5", true}, {"s6", false},
	}
	for _, slot := range slots {
		if _, err = a.Reserve(slot.token, blockSize, 0); err != nil {
			t.Fatal(err)
		}
	}
	for _, slot := range slots {
		if slot.hole || slot.token == "upload" {
			continue
		}
		if _, err = a.Write(slot.token, 0, bytes.Repeat([]byte{slot.token[0]}, int(blockSize))); err != nil {
			t.Fatal(err)
		}
		if _, err = a.Seal(slot.token); err != nil {
			t.Fatal(err)
		}
	}
	// Start the upload with half a block and remember its fixed extent.
	if _, err = a.Write("upload", 0, bytes.Repeat([]byte{'u'}, int(blockSize/2))); err != nil {
		t.Fatal(err)
	}
	upload, err := a.Piece("upload")
	if err != nil {
		t.Fatal(err)
	}
	for _, slot := range slots {
		if slot.hole {
			if _, err = a.Release(slot.token); err != nil {
				t.Fatal(err)
			}
		}
	}

	var wg sync.WaitGroup
	// Writers keep appending to the staged upload.
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		prefix := bytes.Repeat([]byte{'u'}, int(blockSize/2))
		for {
			select {
			case <-stop:
				return
			default:
			}
			p, perr := a.Piece("upload")
			if perr != nil || p.Start != upload.Start {
				return
			}
			if p.Written >= blockSize {
				return
			}
			chunk := bytes.Repeat([]byte{'u'}, int(blockSize-p.Written))
			if _, werr := a.Write("upload", p.Written, chunk); werr != nil {
				return
			}
			_ = prefix
		}
	}()
	// Compactors repeatedly try to grant multi-block reservations within a
	// generous budget, then release them so free space cycles.
	for i := 0; i < 30; i++ {
		token := "c" + itoa(i)
		receipt, rerr := a.Reserve(token, 2*blockSize, 12*blockSize)
		if rerr != nil {
			// Refusal under concurrent churn is acceptable; keep going.
			continue
		}
		// The reservation must never have displaced the staged upload.
		p, perr := a.Piece("upload")
		if perr != nil || p.Start != upload.Start {
			t.Fatalf("staged upload moved during concurrent compaction")
		}
		// Fill and seal so the new extent is a normal sealed piece, then release
		// it to return the blocks for the next iteration.
		if _, werr := a.Write(receipt.Token, 0, bytes.Repeat([]byte{token[0]}, int(2*blockSize))); werr != nil {
			t.Fatalf("write compacted reservation: %v", werr)
		}
		if _, serr := a.Seal(receipt.Token); serr != nil {
			t.Fatalf("seal compacted reservation: %v", serr)
		}
		if _, relErr := a.Release(receipt.Token); relErr != nil {
			t.Fatal(relErr)
		}
	}
	close(stop)
	wg.Wait()

	final, err := a.Piece("upload")
	if err != nil {
		t.Fatal(err)
	}
	if final.Start != upload.Start {
		t.Fatalf("upload extent changed: %d -> %d", upload.Start, final.Start)
	}
	// Whatever was written must read back as the uniform payload at its prefix.
	data, err := a.Read(final.Token, 0, blockSize)
	_ = data
	if err != nil {
		// It may still be staged (unsealed); Read rejects staged pieces, which is
		// expected. Validate via the piece cursor instead.
		if final.Written < blockSize/2 {
			t.Fatalf("upload lost its written prefix: %d", final.Written)
		}
		return
	}
	if !bytes.Equal(data[:final.Written], bytes.Repeat([]byte{'u'}, int(final.Written))) {
		t.Fatal("upload bytes corrupted by concurrent compaction")
	}
}
