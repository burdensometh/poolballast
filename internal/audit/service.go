package audit

import (
	"context"
	"database/sql"
	"sort"
	"time"

	"poolballast/internal/agent"
	"poolballast/internal/catalog"
	"poolballast/internal/wire"
)

type Service struct {
	Store *catalog.Store
	Nodes *catalog.Nodes
}

func New(store *catalog.Store, nodes *catalog.Nodes) *Service {
	return &Service{Store: store, Nodes: nodes}
}

type Totals struct {
	BytesDelivered     int64 `json:"bytes_delivered"`
	BytesPromised      int64 `json:"bytes_promised"`
	BlocksDelivered    int64 `json:"blocks_delivered"`
	BlocksPromised     int64 `json:"blocks_promised"`
	BlocksInTransit    int64 `json:"blocks_in_transit"`
	BlocksRetiring     int64 `json:"blocks_retiring"`
	BlocksUnclassified int64 `json:"blocks_unclassified"`
}

type Issue struct {
	Code     string `json:"code"`
	Token    string `json:"token"`
	Owner    string `json:"owner,omitempty"`
	Expected string `json:"expected,omitempty"`
	Observed string `json:"observed,omitempty"`
}

type Report struct {
	Pool       string          `json:"pool"`
	StartedAt  time.Time       `json:"started_at"`
	SQLReadAt  time.Time       `json:"sql_read_at"`
	NodeReadAt time.Time       `json:"node_read_at"`
	Inventory  agent.Inventory `json:"inventory"`
	Totals     Totals          `json:"totals"`
	Issues     []Issue         `json:"issues"`
}

type Snapshot struct {
	Pool   catalog.PoolSnapshot
	ReadAt time.Time
}

func (s *Service) snapshot(ctx context.Context, pool string) (Snapshot, error) {
	var data Snapshot
	err := s.Store.ReadTx(ctx, func(tx *sql.Tx) error {
		var err error
		data.ReadAt = time.Now().UTC()
		data.Pool.Pool, err = catalog.GetPool(ctx, tx, pool)
		if err != nil {
			return err
		}
		data.Pool.Objects, err = catalog.AllPoolObjects(ctx, tx, pool)
		if err != nil {
			return err
		}
		data.Pool.Reservations, err = catalog.PoolReservations(ctx, tx, pool)
		if err != nil {
			return err
		}
		data.Pool.Transfers, err = catalog.PoolTransfers(ctx, tx, pool)
		if err != nil {
			return err
		}
		data.Pool.Retirements, err = catalog.PoolRetirements(ctx, tx, pool)
		if err != nil {
			return err
		}
		// Ledger handoffs whose destination placeholder is on this pool, and
		// whose source or destination is recorded here.
		data.Pool.Handoffs, err = catalog.PoolHandoffs(ctx, tx, pool)
		return err
	})
	return data, err
}

func (s *Service) Report(ctx context.Context, pool string) (Report, error) {
	if !wire.Name(pool) {
		return Report{}, wire.Bad("invalid pool")
	}
	started := time.Now().UTC()
	state, err := s.snapshot(ctx, pool)
	if err != nil {
		return Report{}, err
	}
	node, err := s.Nodes.Get(ctx, pool)
	if err != nil {
		return Report{}, err
	}
	inventory, err := node.Inventory(ctx)
	if err != nil {
		return Report{}, err
	}
	if inventory.Pool != pool {
		return Report{}, wire.Unavailable("physical inventory pool differs from catalog")
	}
	out := Compare(state.Pool, inventory)
	out.StartedAt = started
	out.SQLReadAt = state.ReadAt
	out.NodeReadAt = time.Now().UTC()
	return out, nil
}

type claims struct {
	object      *catalog.Object
	reservation *catalog.Reservation
	retirement  *catalog.Retirement
	transfer    *catalog.TransferReference
	handoff     *catalog.Handoff
}

func Compare(state catalog.PoolSnapshot, view agent.Inventory) Report {
	out := Report{Pool: view.Pool, Inventory: view, Issues: []Issue{}}
	byToken := make(map[string]claims)
	for _, object := range state.Objects {
		line := byToken[object.Token]
		line.object = &object
		byToken[object.Token] = line
		out.Totals.BytesDelivered += object.Size
	}
	for _, reservation := range state.Reservations {
		line := byToken[reservation.Token]
		line.reservation = &reservation
		byToken[reservation.Token] = line
		out.Totals.BytesPromised += reservation.Size
	}
	for _, retirement := range state.Retirements {
		line := byToken[retirement.Token]
		line.retirement = &retirement
		byToken[retirement.Token] = line
	}
	for _, transfer := range state.Transfers {
		if transfer.Role != "target" {
			continue
		}
		line := byToken[transfer.Token]
		line.transfer = &transfer
		byToken[transfer.Token] = line
	}
	// A handoff destination placeholder is a temporary copy, not a second
	// promise: the source reservation already counts its bytes. Classify it
	// without adding to the totals.
	for _, handoff := range state.Handoffs {
		line := byToken[handoff.TargetToken]
		line.handoff = &handoff
		byToken[handoff.TargetToken] = line
	}
	for _, piece := range view.Pieces {
		line := byToken[piece.Token]
		delete(byToken, piece.Token)
		out.classify(piece, line)
	}
	for token, line := range byToken {
		out.missing(token, line)
	}
	sort.Slice(out.Issues, func(a, b int) bool {
		x, y := out.Issues[a], out.Issues[b]
		if x.Token == y.Token {
			return x.Code < y.Code
		}
		return x.Token < y.Token
	})
	return out
}

func (r *Report) classify(p agent.Piece, line claims) {
	switch {
	case line.object != nil:
		o := line.object
		r.Totals.BlocksDelivered += p.Blocks
		if o.Size != p.Size || o.Digest != p.Digest {
			r.Issues = append(r.Issues, Issue{Code: "different_receipt", Token: p.Token, Owner: o.Name, Expected: o.Digest, Observed: p.Digest})
		}
	case line.retirement != nil:
		r.Totals.BlocksRetiring += p.Blocks
	case line.reservation != nil:
		x := line.reservation
		r.Totals.BlocksPromised += p.Blocks
		if p.Size != x.Size || (x.Blocks > 0 && p.Blocks != x.Blocks) {
			r.Issues = append(r.Issues, Issue{Code: "reservation_geometry", Token: p.Token, Owner: x.ID})
		}
		if p.Sealed() && x.Status == "open" {
			r.Issues = append(r.Issues, Issue{Code: "sealed_without_publication", Token: p.Token, Owner: x.ID, Observed: p.Digest})
		}
	case line.transfer != nil:
		r.Totals.BlocksInTransit += p.Blocks
		if line.transfer.State == "copied" && !p.Sealed() {
			r.Issues = append(r.Issues, Issue{Code: "copy_receipt_missing", Token: p.Token, Owner: line.transfer.Plan})
		}
	case line.handoff != nil:
		// A handoff destination is a temporary second copy, like a merge
		// destination. It occupies real target blocks but the source
		// reservation already counts the logical bytes, so only physical
		// occupancy is tallied here. The copy never exceeds the reservation
		// size, so a larger piece is the only structural anomaly.
		r.Totals.BlocksInTransit += p.Blocks
	default:
		r.Totals.BlocksUnclassified += p.Blocks
		r.Issues = append(r.Issues, Issue{Code: "unreferenced_piece", Token: p.Token})
	}
}

func (r *Report) missing(token string, line claims) {
	switch {
	case line.object != nil:
		r.Issues = append(r.Issues, Issue{Code: "object_piece_missing", Token: token, Owner: line.object.Name})
	case line.reservation != nil && line.reservation.Status == "open":
		r.Issues = append(r.Issues, Issue{Code: "reservation_piece_missing", Token: token, Owner: line.reservation.ID})
	case line.transfer != nil && line.transfer.State == "copied":
		r.Issues = append(r.Issues, Issue{Code: "copy_piece_missing", Token: token, Owner: line.transfer.Plan})
	}
}

type Finding struct {
	Object  catalog.Object `json:"object"`
	Actual  string         `json:"actual,omitempty"`
	Matched bool           `json:"matched"`
	Error   string         `json:"error,omitempty"`
}

type ScrubPage struct {
	Pool     string    `json:"pool"`
	After    string    `json:"after"`
	Next     string    `json:"next,omitempty"`
	Findings []Finding `json:"findings"`
}

func (s *Service) Scrub(ctx context.Context, pool, after string, limit int64) (ScrubPage, error) {
	out := ScrubPage{Pool: pool, After: after, Findings: []Finding{}}
	node, err := s.Nodes.Get(ctx, pool)
	if err != nil {
		return out, err
	}
	objects, err := catalog.Objects(ctx, s.Store.SQL(), pool, after, limit+1)
	if err != nil {
		return out, err
	}
	if int64(len(objects)) > limit {
		out.Next = objects[limit-1].Name
		objects = objects[:limit]
	}
	for _, object := range objects {
		record := Finding{Object: object}
		receipt, err := node.Verify(ctx, object.Token)
		if err != nil {
			if ctx.Err() != nil {
				return out, ctx.Err()
			}
			record.Error = err.Error()
		} else {
			record.Actual = receipt.Digest
			record.Matched = receipt.Matched && receipt.Digest == object.Digest
		}
		out.Findings = append(out.Findings, record)
	}
	return out, nil
}
