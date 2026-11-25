package agent

import (
	"fmt"
	"sort"
	"time"
)

const FormatVersion = 1
const DefaultBlockSize = 4096
const MaxArenaBytes = 2 << 30

type Piece struct {
	Token      string    `json:"token"`
	Size       int64     `json:"size"`
	Start      int64     `json:"start"`
	Blocks     int64     `json:"blocks"`
	Written    int64     `json:"written"`
	Digest     string    `json:"digest,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	ModifiedAt time.Time `json:"modified_at"`
}

func (p Piece) Sealed() bool { return p.Digest != "" }

type Release struct {
	Token   string    `json:"token"`
	Blocks  int64     `json:"blocks"`
	FreedAt time.Time `json:"freed_at"`
}

type Extent struct {
	Start  int64 `json:"start"`
	Blocks int64 `json:"blocks"`
}

type Inventory struct {
	Pool           string   `json:"pool"`
	Revision       uint64   `json:"revision"`
	BlockSize      int64    `json:"block_size"`
	CapacityBlocks int64    `json:"capacity_blocks"`
	UsedBlocks     int64    `json:"used_blocks"`
	FreeBlocks     int64    `json:"free_blocks"`
	LargestFree    int64    `json:"largest_free"`
	StagedBlocks   int64    `json:"staged_blocks"`
	SealedBlocks   int64    `json:"sealed_blocks"`
	Pieces         []Piece  `json:"pieces"`
	Holes          []Extent `json:"holes"`
}

type index struct {
	Version        int                `json:"version"`
	Pool           string             `json:"pool"`
	Revision       uint64             `json:"revision"`
	BlockSize      int64              `json:"block_size"`
	CapacityBlocks int64              `json:"capacity_blocks"`
	Pieces         map[string]Piece   `json:"pieces"`
	Released       map[string]Release `json:"released"`
}

func (i index) ordered() []Piece {
	pieces := make([]Piece, 0, len(i.Pieces))
	for _, p := range i.Pieces {
		pieces = append(pieces, p)
	}
	sort.Slice(pieces, func(a, b int) bool { return pieces[a].Start < pieces[b].Start })
	return pieces
}

func (i index) inventory() Inventory {
	pieces := i.ordered()
	view := Inventory{
		Pool: i.Pool, Revision: i.Revision, BlockSize: i.BlockSize,
		CapacityBlocks: i.CapacityBlocks, Pieces: pieces, Holes: make([]Extent, 0),
	}
	appendHole := func(start, end int64) {
		width := end - start
		if width <= 0 {
			return
		}
		view.Holes = append(view.Holes, Extent{start, width})
		view.LargestFree = max(view.LargestFree, width)
	}
	var cursor int64
	for _, p := range pieces {
		appendHole(cursor, p.Start)
		cursor = p.Start + p.Blocks
		view.UsedBlocks += p.Blocks
		if p.Sealed() {
			view.SealedBlocks += p.Blocks
		} else {
			view.StagedBlocks += p.Blocks
		}
	}
	appendHole(cursor, i.CapacityBlocks)
	view.FreeBlocks = i.CapacityBlocks - view.UsedBlocks
	return view
}

func (i index) validate() error {
	if i.Version != FormatVersion || i.Pieces == nil || i.Released == nil {
		return fmt.Errorf("unsupported or incomplete arena index")
	}
	var cursor int64
	for _, p := range i.ordered() {
		if p.Start < cursor || p.Start > i.CapacityBlocks || p.Blocks <= 0 ||
			p.Blocks > i.CapacityBlocks-p.Start || p.Size <= 0 ||
			p.Blocks != (p.Size-1)/i.BlockSize+1 || p.Written < 0 || p.Written > p.Size ||
			(p.Sealed() && (len(p.Digest) != 64 || p.Written != p.Size)) || i.Pieces[p.Token] != p {
			return fmt.Errorf("invalid extent for piece %q", p.Token)
		}
		if _, overlap := i.Released[p.Token]; overlap {
			return fmt.Errorf("active token %q has a release record", p.Token)
		}
		cursor = p.Start + p.Blocks
	}
	for key, release := range i.Released {
		if key != release.Token || release.Blocks <= 0 || release.FreedAt.IsZero() {
			return fmt.Errorf("malformed release for %q", key)
		}
	}
	return nil
}
