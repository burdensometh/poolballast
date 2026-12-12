package agent

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	"poolballast/internal/wire"
)

func TestArenaRestoresBytesAllocationAndRelease(t *testing.T) {
	dir := t.TempDir()
	open := func() *Arena {
		a, err := Open(dir, "north", 4*4096, 4096)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	a := open()
	p, err := a.Reserve("artifact", 4097)
	if err != nil || p.Blocks != 2 {
		t.Fatalf("reserve: %+v %v", p, err)
	}
	body := bytes.Repeat([]byte("r"), 4097)
	first, err := a.Write(p.Token, 0, body[:2048])
	if err != nil || first.Written != 2048 {
		t.Fatalf("write: %+v %v", first, err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	a = open()
	if p, err = a.Piece("artifact"); err != nil || p.Written != 2048 {
		t.Fatalf("resume: %+v %v", p, err)
	}
	if _, err = a.Write(p.Token, 0, body[:2048]); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Write(p.Token, 2049, body[2049:]); !wire.Is(err, "conflict") {
		t.Fatalf("expected gap failure: %v", err)
	}
	if _, err = a.Write(p.Token, 2048, body[2048:]); err != nil {
		t.Fatal(err)
	}
	p, err = a.Seal(p.Token)
	if err != nil || p.Digest != fmt.Sprintf("%x", sha256.Sum256(body)) {
		t.Fatalf("seal: %+v %v", p, err)
	}
	data, err := a.Read(p.Token, 144, 1102)
	if err != nil || !bytes.Equal(data, body[144:1246]) {
		t.Fatalf("wrong bytes: %d %v", len(data), err)
	}
	receipt, err := a.Release(p.Token)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	a = open()
	defer a.Close()
	replayed, err := a.Release(p.Token)
	if err != nil || replayed != receipt {
		t.Fatalf("receipt changed: %+v %v", replayed, err)
	}
	inventory, err := a.Inventory()
	if err != nil || inventory.UsedBlocks != 0 || inventory.LargestFree != 4 {
		t.Fatalf("usage: %+v %v", inventory, err)
	}
}

func TestReadPrefixTracksStagedCursor(t *testing.T) {
	a, err := Open(t.TempDir(), "north", 8*4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	body := bytes.Repeat([]byte("h"), 6000)
	p, err := a.Reserve("upload", int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	// A normal read of an unsealed piece is rejected: staged data is private.
	if _, err = a.Read("upload", 0, 10); !wire.Is(err, "conflict") {
		t.Fatalf("expected staged read rejection: %v", err)
	}
	if _, err = a.Write(p.Token, 0, body[:3000]); err != nil {
		t.Fatal(err)
	}
	prefix, err := a.ReadPrefix(p.Token, 1000, 1500)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(prefix, body[1000:2500]) {
		t.Fatalf("prefix bytes differ")
	}
	// Reading past the durable cursor is refused; a short tail is clamped.
	if _, err = a.ReadPrefix(p.Token, 3001, 10); !wire.Is(err, "invalid") {
		t.Fatalf("expected cursor guard: %v", err)
	}
	tail, err := a.ReadPrefix(p.Token, 2500, 4096)
	if err != nil || !bytes.Equal(tail, body[2500:3000]) {
		t.Fatalf("tail: %d %v", len(tail), err)
	}
}

func TestNoContiguousRoomDespiteFreeBlocks(t *testing.T) {
	a, err := Open(t.TempDir(), "south", 4*4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	for _, tok := range []string{"a", "b", "c", "d"} {
		if _, err = a.Reserve(tok, 4096); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = a.Release("a"); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Release("c"); err != nil {
		t.Fatal(err)
	}
	current, err := a.Inventory()
	if err != nil || current.FreeBlocks != 2 || current.LargestFree != 1 {
		t.Fatalf("bad holes: %+v %v", current, err)
	}
	if _, err = a.Reserve("e", 2*4096); !wire.Is(err, "no_space") {
		t.Fatalf("allocation: %v", err)
	}
}
