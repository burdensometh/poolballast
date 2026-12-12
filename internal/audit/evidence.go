package audit

import (
	"context"
	"database/sql"
	"time"

	"poolballast/internal/agent"
	"poolballast/internal/catalog"
	"poolballast/internal/wire"
)

type Evidence struct {
	Token       string               `json:"token"`
	Pool        string               `json:"pool"`
	SQLReadAt   time.Time            `json:"sql_read_at"`
	NodeReadAt  time.Time            `json:"node_read_at"`
	Object      *catalog.Object      `json:"object,omitempty"`
	Reservation *catalog.Reservation `json:"reservation,omitempty"`
	Retirement  *catalog.Retirement  `json:"retirement,omitempty"`
	Transfers   []TransferTrace      `json:"transfers"`
	Handoffs    []catalog.Handoff    `json:"handoffs"`
	Piece       *agent.Piece         `json:"piece,omitempty"`
	Release     *agent.Release       `json:"release,omitempty"`
	NodeError   string               `json:"node_error,omitempty"`
	Role        string               `json:"role"`
}

type TransferTrace struct {
	Plan   string `json:"plan"`
	Object string `json:"object"`
	Role   string `json:"role"`
	State  string `json:"state"`
}

func (s *Service) Evidence(ctx context.Context, pool, token string) (Evidence, error) {
	var out Evidence
	if !wire.Name(pool) || !wire.Name(token) {
		return out, wire.Bad("invalid pool or physical token")
	}
	out = Evidence{Pool: pool, Token: token, Transfers: []TransferTrace{}, Handoffs: []catalog.Handoff{}}
	if err := s.evidenceSQL(ctx, &out); err != nil {
		return out, err
	}
	s.evidenceNode(ctx, &out)
	out.Role = explain(out)
	return out, nil
}

func (s *Service) evidenceSQL(ctx context.Context, out *Evidence) error {
	return s.Store.ReadTx(ctx, func(tx *sql.Tx) error {
		out.SQLReadAt = time.Now().UTC()
		if _, err := catalog.GetPool(ctx, tx, out.Pool); err != nil {
			return err
		}
		object, err := catalog.ObjectByToken(ctx, tx, out.Pool, out.Token)
		if err == nil {
			out.Object = &object
		} else if !wire.Is(err, "missing") {
			return err
		}
		reservation, err := catalog.ReservationByToken(ctx, tx, out.Pool, out.Token)
		if err == nil {
			out.Reservation = &reservation
		} else if !wire.Is(err, "missing") {
			return err
		}
		retirement, err := catalog.GetRetirement(ctx, tx, out.Token)
		if err == nil && retirement.Pool == out.Pool {
			out.Retirement = &retirement
		} else if err != nil && !wire.Is(err, "missing") {
			return err
		}
		transfers, err := catalog.TransfersByToken(ctx, tx, out.Pool, out.Token)
		if err != nil {
			return err
		}
		for _, ref := range transfers {
			out.Transfers = append(out.Transfers, TransferTrace{Plan: ref.Plan, Object: ref.Object, Role: ref.Role, State: ref.State})
		}
		handoffs, err := catalog.HandoffsByToken(ctx, tx, out.Pool, out.Token)
		if err != nil {
			return err
		}
		out.Handoffs = handoffs
		return nil
	})
}

func (s *Service) evidenceNode(ctx context.Context, out *Evidence) {
	defer func() { out.NodeReadAt = time.Now().UTC() }()
	node, err := s.Nodes.Get(ctx, out.Pool)
	if err != nil {
		out.NodeError = err.Error()
		return
	}
	piece, err := node.Piece(ctx, out.Token)
	if err == nil {
		out.Piece = &piece
		return
	}
	if !wire.Is(err, "missing") {
		out.NodeError = err.Error()
		return
	}
	receipt, err := node.Released(ctx, out.Token)
	if err == nil {
		out.Release = &receipt
	} else if !wire.Is(err, "missing") {
		out.NodeError = err.Error()
	}
}

func explain(out Evidence) string {
	switch {
	case out.NodeError != "":
		return "node_unavailable"
	case out.Object != nil && out.Piece != nil:
		if out.Piece.Size != out.Object.Size || out.Piece.Digest != out.Object.Digest {
			return "directory_mismatch"
		}
		return "published"
	case out.Object != nil:
		return "published_missing"
	case out.Piece != nil && out.Retirement != nil && out.Retirement.FreedAt == nil:
		return "pending_retirement"
	case out.Piece != nil && out.Reservation != nil && out.Reservation.Status != "delivered" && out.Reservation.Status != "released":
		return "reserved"
	case out.Piece != nil && out.handoffTarget():
		return "handoff_destination"
	case out.Piece != nil:
		for _, ref := range out.Transfers {
			if ref.Role == "target" && (ref.State == "pending" || ref.State == "copied") {
				return "merge_destination"
			}
		}
		return "unclassified"
	case out.Release != nil:
		return "released"
	case out.Reservation != nil || out.Retirement != nil || len(out.Transfers) > 0 || len(out.Handoffs) > 0:
		return "catalog_history"
	default:
		return "unknown_token"
	}
}

func (e Evidence) handoffTarget() bool {
	for _, h := range e.Handoffs {
		if h.TargetToken == e.Token && (h.State == "copying" || h.State == "ready") {
			return true
		}
	}
	return false
}
