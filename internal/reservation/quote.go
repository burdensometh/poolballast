package reservation

import (
	"context"
	"sort"
	"time"

	"poolballast/internal/agent"
	"poolballast/internal/catalog"
	"poolballast/internal/wire"
)

type QuoteRequest struct {
	Pools   []string    `json:"pools"`
	Objects []QuoteSize `json:"objects"`
}

type QuoteSize struct {
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"`
}

type Quote struct {
	CapturedAt time.Time   `json:"captured_at"`
	Pools      []PoolQuote `json:"pools"`
}

type PoolQuote struct {
	Pool              string    `json:"pool"`
	Revision          uint64    `json:"revision,omitempty"`
	BlockBytes        int64     `json:"block_bytes,omitempty"`
	FreeBlocks        int64     `json:"free_blocks"`
	LargestFreeBlocks int64     `json:"largest_free_blocks"`
	RemainingBlocks   int64     `json:"remaining_after_simulation"`
	RemainingLargest  int64     `json:"remaining_largest_extent"`
	ObservedAt        time.Time `json:"observed_at"`
	Items             []Fit     `json:"items"`
	Unavailable       string    `json:"unavailable,omitempty"`
}

type Fit struct {
	Name       string `json:"name"`
	Bytes      int64  `json:"bytes"`
	Blocks     int64  `json:"blocks"`
	FirstStart *int64 `json:"first_start,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

func checkQuote(input QuoteRequest) error {
	if len(input.Objects) == 0 || len(input.Objects) > 128 || len(input.Pools) > 16 {
		return wire.Bad("quote requires 1–128 objects and at most 16 explicit pools")
	}
	names := make(map[string]struct{}, len(input.Objects))
	for _, obj := range input.Objects {
		if !wire.Name(obj.Name) || obj.Bytes < 1 || obj.Bytes > wire.MaxObject {
			return wire.Bad("invalid quote object or byte length")
		}
		if _, ok := names[obj.Name]; ok {
			return wire.Bad("duplicate object in quote")
		}
		names[obj.Name] = struct{}{}
	}
	pools := make(map[string]struct{}, len(input.Pools))
	for _, pool := range input.Pools {
		if !wire.Name(pool) {
			return wire.Bad("invalid pool name")
		}
		if _, ok := pools[pool]; ok {
			return wire.Bad("duplicate pool in quote")
		}
		pools[pool] = struct{}{}
	}
	return nil
}

func (s *Service) Quote(ctx context.Context, input QuoteRequest) (Quote, error) {
	if err := checkQuote(input); err != nil {
		return Quote{}, err
	}
	pools := input.Pools
	if len(pools) == 0 {
		available, err := catalog.Pools(ctx, s.Store.SQL())
		if err != nil {
			return Quote{}, err
		}
		if len(available) > 16 {
			return Quote{}, wire.Bad("select a subset of up to 16 pools")
		}
		for _, pool := range available {
			pools = append(pools, pool.Name)
		}
	} else {
		pools = append([]string(nil), pools...)
		sort.Strings(pools)
	}
	reply := Quote{CapturedAt: s.Now().UTC(), Pools: make([]PoolQuote, 0, len(pools))}
	for _, name := range pools {
		if ctx.Err() != nil {
			return reply, ctx.Err()
		}
		row := s.quoteOne(ctx, name, input.Objects)
		reply.Pools = append(reply.Pools, row)
	}
	return reply, nil
}

func (s *Service) quoteOne(ctx context.Context, name string, objects []QuoteSize) PoolQuote {
	row := PoolQuote{Pool: name, ObservedAt: s.Now().UTC(), Items: []Fit{}}
	node, err := s.Nodes.Get(ctx, name)
	if err != nil {
		row.Unavailable = err.Error()
		return row
	}
	view, err := node.Inventory(ctx)
	if err != nil {
		row.Unavailable = err.Error()
		return row
	}
	if view.Pool != name || view.BlockSize <= 0 {
		row.Unavailable = "physical inventory does not match the requested pool"
		return row
	}
	row.ObservedAt = s.Now().UTC()
	row.Revision = view.Revision
	row.BlockBytes = view.BlockSize
	row.FreeBlocks = view.FreeBlocks
	row.LargestFreeBlocks = view.LargestFree
	row.Items, row.RemainingBlocks, row.RemainingLargest = simulate(view, objects)
	return row
}

func simulate(view agent.Inventory, objects []QuoteSize) ([]Fit, int64, int64) {
	holes := append([]agent.Extent(nil), view.Holes...)
	rows := make([]Fit, 0, len(objects))
	free := view.FreeBlocks
	for _, obj := range objects {
		row := Fit{Name: obj.Name, Bytes: obj.Bytes, Blocks: (obj.Bytes-1)/view.BlockSize + 1}
		if row.Blocks > free {
			row.Reason = "insufficient_blocks"
		} else {
			row.FirstStart = applyFit(holes, row.Blocks)
			if row.FirstStart == nil {
				row.Reason = "fragmented"
			} else {
				free -= row.Blocks
			}
		}
		rows = append(rows, row)
	}
	var largest int64
	for _, hole := range holes {
		largest = max(largest, hole.Blocks)
	}
	return rows, free, largest
}

// applyFit keeps the physical ordering of the original map. Failed simulated
// allocations leave the map untouched for later objects in the same request.
func applyFit(holes []agent.Extent, blocks int64) *int64 {
	for i := range holes {
		if holes[i].Blocks < blocks {
			continue
		}
		first := holes[i].Start
		holes[i].Start += blocks
		holes[i].Blocks -= blocks
		return &first
	}
	return nil
}
