package reservation

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"poolballast/internal/agent"
	"poolballast/internal/catalog"
	"poolballast/internal/wire"
)

type Service struct {
	Store *catalog.Store
	Nodes *catalog.Nodes
	Now   func() time.Time
}

func New(store *catalog.Store, nodes *catalog.Nodes) *Service {
	return &Service{Store: store, Nodes: nodes, Now: time.Now}
}

type Request struct {
	ID                 string `json:"request_id"`
	Object             string `json:"object"`
	Pool               string `json:"pool"`
	Size               int64  `json:"size"`
	TTLSeconds         int64  `json:"ttl_seconds"`
	ExpectedGeneration int64  `json:"expected_generation"`
}

type View struct {
	catalog.Reservation
	Physical  *agent.Piece     `json:"physical,omitempty"`
	Handoff   *catalog.Handoff `json:"handoff,omitempty"`
	NodeError string           `json:"node_error,omitempty"`
}

func validate(r Request) error {
	if !wire.Name(r.ID) || !wire.Name(r.Object) || !wire.Name(r.Pool) {
		return wire.Bad("invalid request, object or pool")
	}
	if r.Size < 1 || r.Size > wire.MaxObject || r.ExpectedGeneration < 0 {
		return wire.Bad("invalid size or generation")
	}
	if r.TTLSeconds < 1 || r.TTLSeconds > 86400 {
		return wire.Bad("ttl_seconds must be between 1 and 86400")
	}
	return nil
}

func (s *Service) Create(ctx context.Context, input Request) (View, error) {
	if err := validate(input); err != nil {
		return View{}, err
	}
	var view View
	err := s.Lock(ctx, input.ID, func() error {
		current, err := catalog.GetReservation(ctx, s.Store.SQL(), input.ID)
		if wire.Is(err, "missing") {
			current, err = s.start(ctx, input)
		}
		if err != nil {
			return err
		}
		if current.Pool != input.Pool || current.Object != input.Object || current.Size != input.Size ||
			current.ExpectedGeneration != input.ExpectedGeneration {
			return wire.Conflict("request identity already bound to different conditions")
		}
		if current.Status != "allocating" {
			view = s.inspect(ctx, current)
			return nil
		}
		if !current.ExpiresAt.After(s.Now()) {
			return wire.Conflict("reservation expired")
		}
		client, err := s.Nodes.Get(ctx, current.Pool)
		if err != nil {
			return err
		}
		p, err := client.Reserve(ctx, current.Token, current.Size)
		if err != nil {
			return err
		}
		err = s.Store.Tx(ctx, func(tx *sql.Tx) error {
			current, err = catalog.OpenReservation(ctx, tx, current.ID, p.Blocks)
			if err != nil {
				return err
			}
			return catalog.EventAt(ctx, tx, "reservation_open", current.ID, map[string]any{"token": p.Token, "blocks": p.Blocks, "start": p.Start})
		})
		if err == nil {
			view = View{Reservation: current, Physical: &p}
		}
		return err
	})
	return view, err
}

func (s *Service) start(ctx context.Context, input Request) (catalog.Reservation, error) {
	if _, err := catalog.GetPool(ctx, s.Store.SQL(), input.Pool); err != nil {
		return catalog.Reservation{}, err
	}
	candidate := catalog.Reservation{
		ID: input.ID, Object: input.Object, Pool: input.Pool, Size: input.Size, Token: wire.Token(),
		ExpectedGeneration: input.ExpectedGeneration, ExpiresAt: s.Now().UTC().Add(time.Duration(input.TTLSeconds) * time.Second),
	}
	var result catalog.Reservation
	err := s.Store.Tx(ctx, func(tx *sql.Tx) error {
		current, err := catalog.GetObject(ctx, tx, input.Object)
		if err != nil && !wire.Is(err, "missing") {
			return err
		}
		if current.Generation != input.ExpectedGeneration {
			return wire.Conflict("object generation changed")
		}
		result, err = catalog.StartReservation(ctx, tx, candidate)
		if err != nil {
			return err
		}
		return catalog.EventAt(ctx, tx, "reservation_started", input.ID, map[string]any{
			"pool": input.Pool, "object": input.Object, "token": candidate.Token, "size": input.Size,
		})
	})
	return result, err
}

func (s *Service) Lock(ctx context.Context, id string, fn func() error) error {
	if !wire.Name(id) {
		return wire.Bad("invalid reservation request")
	}
	return s.Store.Locked(ctx, "reservation:"+id, fn)
}

func (s *Service) Get(ctx context.Context, id string) (View, error) {
	r, err := catalog.GetReservation(ctx, s.Store.SQL(), id)
	if err != nil {
		return View{}, err
	}
	view := s.inspect(ctx, r)
	if handoff, err := catalog.GetHandoff(ctx, s.Store.SQL(), id); err == nil {
		view.Handoff = &handoff
	} else if !wire.Is(err, "missing") {
		return View{}, err
	}
	return view, nil
}

// HandoffState returns the recorded handoff plan for a reservation, if any.
func (s *Service) HandoffState(ctx context.Context, id string) (catalog.Handoff, error) {
	return catalog.GetHandoff(ctx, s.Store.SQL(), id)
}

func (s *Service) inspect(ctx context.Context, r catalog.Reservation) View {
	result := View{Reservation: r}
	if r.Status == "released" {
		return result
	}
	client, err := s.Nodes.Get(ctx, r.Pool)
	if err == nil {
		var it agent.Piece
		it, err = client.Piece(ctx, r.Token)
		if err == nil {
			result.Physical = &it
		}
	}
	if err != nil {
		result.NodeError = err.Error()
	}
	return result
}

func (s *Service) Writable(ctx context.Context, id string) (catalog.Reservation, error) {
	current, err := catalog.GetReservation(ctx, s.Store.SQL(), id)
	if err != nil {
		return current, err
	}
	if current.Status != "open" || !current.ExpiresAt.After(s.Now()) {
		return current, wire.Conflict("reservation is not open for writes")
	}
	return current, nil
}

// WritableTarget is Writable, but it also ensures the open reservation lives on
// the requested pool. It lets a caller confirm an upload only after a handoff
// has actually moved the locator, without letting a half-copied handoff redirect
// writes early.
func (s *Service) WritableTarget(ctx context.Context, id, pool string) (catalog.Reservation, error) {
	current, err := s.Writable(ctx, id)
	if err != nil {
		return current, err
	}
	if current.Pool != pool {
		return current, wire.Conflict("reservation has not been handed off to that pool")
	}
	return current, nil
}

// DiscardHandoff releases any destination placeholder for a reservation that
// was not committed through a handoff. It takes the reservation lock itself and
// is a no-op once a handoff has committed or when no handoff exists.
func (s *Service) DiscardHandoff(ctx context.Context, id string) error {
	return s.Lock(ctx, id, func() error {
		item, err := catalog.GetReservation(ctx, s.Store.SQL(), id)
		if err != nil {
			return err
		}
		s.AbandonHandoffLocked(ctx, item)
		return nil
	})
}

func (s *Service) Release(ctx context.Context, id string) (catalog.Reservation, error) {
	var item catalog.Reservation
	err := s.Lock(ctx, id, func() error {
		var err error
		item, err = catalog.GetReservation(ctx, s.Store.SQL(), id)
		if err != nil {
			return err
		}
		item, err = s.releaseLocked(ctx, item, "requested")
		return err
	})
	return item, err
}

func (s *Service) releaseLocked(ctx context.Context, r catalog.Reservation, reason string) (catalog.Reservation, error) {
	switch r.Status {
	case "delivered":
		return r, wire.Conflict("delivered reservations are released by removing the object")
	case "released":
		return r, nil
	case "expiring":
	default:
		var err error
		r, err = catalog.ExpireReservation(ctx, s.Store.SQL(), r.ID)
		if err != nil {
			return r, err
		}
	}
	// An uncommitted handoff may have reserved a placeholder on the target. It
	// was never published, so free it while dropping the upload.
	s.AbandonHandoffLocked(ctx, r)
	client, err := s.Nodes.Get(ctx, r.Pool)
	if err != nil {
		return r, err
	}
	release, err := client.Release(ctx, r.Token)
	if err != nil && !wire.Is(err, "missing") {
		return r, err
	}
	err = s.Store.Tx(ctx, func(tx *sql.Tx) error {
		r, err = catalog.ReleaseReservation(ctx, tx, r.ID)
		if err != nil {
			return err
		}
		return catalog.EventAt(ctx, tx, "reservation_released", r.ID, map[string]any{
			"reason": reason, "token": r.Token, "blocks": release.Blocks, "pool": r.Pool,
		})
	})
	return r, err
}

type SweepResult struct {
	Released []string          `json:"released"`
	Deferred map[string]string `json:"deferred"`
}

func (s *Service) Sweep(ctx context.Context, limit int64) (SweepResult, error) {
	items, err := catalog.ReapReservations(ctx, s.Store.SQL(), s.Now(), limit)
	if err != nil {
		return SweepResult{}, err
	}
	result := SweepResult{Released: []string{}, Deferred: make(map[string]string)}
	for _, item := range items {
		err = s.Lock(ctx, item.ID, func() error {
			current, err := catalog.GetReservation(ctx, s.Store.SQL(), item.ID)
			if err != nil {
				return err
			}
			if current.Status == "delivered" || current.Status == "released" ||
				(current.Status != "expiring" && current.ExpiresAt.After(s.Now())) {
				return nil
			}
			_, err = s.releaseLocked(ctx, current, "expiry")
			if err == nil {
				result.Released = append(result.Released, item.ID)
			}
			return err
		})
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return result, err
			}
			result.Deferred[item.ID] = fmt.Sprint(err)
		}
	}
	return result, nil
}
