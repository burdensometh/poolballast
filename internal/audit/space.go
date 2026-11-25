package audit

import (
	"context"
	"sort"
	"strconv"
	"time"

	"poolballast/internal/agent"
	"poolballast/internal/wire"
)

type Space struct {
	Pool                   string     `json:"pool"`
	NodeRevision           uint64     `json:"node_revision"`
	ObservedAt             time.Time  `json:"observed_at"`
	BlockBytes             int64      `json:"block_bytes"`
	CapacityBytes          int64      `json:"capacity_bytes"`
	AllocatedBytes         int64      `json:"allocated_bytes"`
	UnwrittenReservedBytes int64      `json:"unwritten_reserved_bytes"`
	InternalSlackBytes     int64      `json:"internal_slack_bytes"`
	SealedLogicalBytes     int64      `json:"sealed_logical_bytes"`
	FreeBytes              int64      `json:"free_bytes"`
	LargestFreeBytes       int64      `json:"largest_free_bytes"`
	GapCount               int        `json:"gap_count"`
	Shape                  []GapBand  `json:"gap_bands"`
	Fits                   []FitCount `json:"fits"`
	Windows                []Window   `json:"windows"`
}

type GapBand struct {
	MinBlocks int64 `json:"min_blocks"`
	MaxBlocks int64 `json:"max_blocks"`
	Gaps      int64 `json:"gaps"`
	Blocks    int64 `json:"blocks"`
}

type FitCount struct {
	Bytes              int64 `json:"bytes"`
	Blocks             int64 `json:"blocks"`
	IndependentObjects int64 `json:"independent_objects"`
	TotalFreeAllows    bool  `json:"total_free_allows"`
	ContiguousAllows   bool  `json:"contiguous_allows"`
}

type Window struct {
	Start              int64 `json:"start"`
	Blocks             int64 `json:"blocks"`
	FreeBlocks         int64 `json:"free_blocks"`
	StagedBlocks       int64 `json:"staged_blocks"`
	SealedBlocks       int64 `json:"sealed_blocks"`
	IntersectingPieces int64 `json:"intersecting_pieces"`
}

func (s *Service) Space(ctx context.Context, pool string, hints []int64, windows int) (Space, error) {
	if !wire.Name(pool) || len(hints) > 16 || windows < 0 || windows > 32 {
		return Space{}, wire.Bad("invalid selection for pool report")
	}
	node, err := s.Nodes.Get(ctx, pool)
	if err != nil {
		return Space{}, err
	}
	view, err := node.Inventory(ctx)
	if err != nil {
		return Space{}, err
	}
	if view.Pool != pool || view.BlockSize <= 0 || view.CapacityBlocks < 1 {
		return Space{}, wire.Unavailable("invalid physical report")
	}
	for _, size := range hints {
		if size <= 0 || size > wire.MaxObject {
			return Space{}, wire.Bad("invalid expected allocation size")
		}
	}
	result := measure(view, hints, windows)
	result.ObservedAt = time.Now().UTC()
	return result, nil
}

func Sizes(hints []string) ([]int64, error) {
	if len(hints) > 16 {
		return nil, wire.Bad("at most 16 allocation sizes can be compared")
	}
	sizes := make([]int64, 0, len(hints))
	for _, input := range hints {
		bytes, err := strconv.ParseInt(input, 10, 64)
		if err != nil || bytes <= 0 || bytes > wire.MaxObject {
			return nil, wire.Bad("sizes are positive byte counts")
		}
		sizes = append(sizes, bytes)
	}
	sort.Slice(sizes, func(i, j int) bool { return sizes[i] < sizes[j] })
	if len(sizes) > 1 {
		unique := sizes[:1]
		for _, size := range sizes[1:] {
			if size != unique[len(unique)-1] {
				unique = append(unique, size)
			}
		}
		sizes = unique
	}
	return sizes, nil
}

func measure(view agent.Inventory, hints []int64, windows int) Space {
	out := Space{
		Pool: view.Pool, NodeRevision: view.Revision, BlockBytes: view.BlockSize,
		CapacityBytes: view.CapacityBlocks * view.BlockSize, AllocatedBytes: view.UsedBlocks * view.BlockSize,
		FreeBytes: view.FreeBlocks * view.BlockSize, LargestFreeBytes: view.LargestFree * view.BlockSize,
		GapCount: len(view.Holes), Shape: []GapBand{}, Fits: []FitCount{}, Windows: []Window{},
	}
	histogram := map[int64]GapBand{}
	for _, region := range view.Holes {
		minimum := int64(1)
		for minimum <= region.Blocks/2 {
			minimum *= 2
		}
		band := histogram[minimum]
		band.MinBlocks = minimum
		band.MaxBlocks = 2*minimum - 1
		band.Gaps++
		band.Blocks += region.Blocks
		histogram[minimum] = band
	}
	for _, band := range histogram {
		out.Shape = append(out.Shape, band)
	}
	sort.Slice(out.Shape, func(i, j int) bool { return out.Shape[i].MinBlocks < out.Shape[j].MinBlocks })
	for _, piece := range view.Pieces {
		out.InternalSlackBytes += piece.Blocks*view.BlockSize - piece.Size
		if piece.Sealed() {
			out.SealedLogicalBytes += piece.Size
		} else {
			out.UnwrittenReservedBytes += piece.Size - piece.Written
		}
	}
	for _, hint := range hints {
		row := FitCount{
			Bytes: hint, Blocks: (hint-1)/view.BlockSize + 1,
		}
		for _, region := range view.Holes {
			row.IndependentObjects += region.Blocks / row.Blocks
		}
		row.TotalFreeAllows = row.Blocks <= view.FreeBlocks
		row.ContiguousAllows = row.Blocks <= view.LargestFree
		out.Fits = append(out.Fits, row)
	}
	out.Windows = cover(view, windows)
	return out
}

func cover(view agent.Inventory, count int) []Window {
	result := make([]Window, 0, count)
	if count == 0 {
		return result
	}
	length := max(1, (view.CapacityBlocks-1)/int64(count)+1)
	pieces := view.Pieces
	for start := int64(0); start < view.CapacityBlocks; start += length {
		end := min(view.CapacityBlocks, start+length)
		window := Window{Start: start, Blocks: end - start}
		for len(pieces) > 0 && pieces[0].Start+pieces[0].Blocks <= start {
			pieces = pieces[1:]
		}
		for _, p := range pieces {
			if p.Start >= end {
				break
			}
			overlap := min(end, p.Start+p.Blocks) - max(start, p.Start)
			window.IntersectingPieces++
			if p.Sealed() {
				window.SealedBlocks += overlap
			} else {
				window.StagedBlocks += overlap
			}
		}
		window.FreeBlocks = window.Blocks - window.StagedBlocks - window.SealedBlocks
		result = append(result, window)
	}
	return result
}
