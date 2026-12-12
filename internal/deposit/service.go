package deposit

import (
	"context"
	"database/sql"
	"fmt"
	"io"

	"poolballast/internal/agent"
	"poolballast/internal/catalog"
	"poolballast/internal/reservation"
	"poolballast/internal/wire"
)

type Service struct {
	Store        *catalog.Store
	Nodes        *catalog.Nodes
	Reservations *reservation.Service
}

func New(store *catalog.Store, nodes *catalog.Nodes, reservations *reservation.Service) *Service {
	return &Service{Store: store, Nodes: nodes, Reservations: reservations}
}

func (s *Service) Append(ctx context.Context, id string, offset int64, data []byte) (agent.Piece, error) {
	var result agent.Piece
	err := s.Reservations.Lock(ctx, id, func() error {
		r, err := s.Reservations.Writable(ctx, id)
		if err != nil {
			return err
		}
		client, err := s.Nodes.Get(ctx, r.Pool)
		if err != nil {
			return err
		}
		result, err = client.Write(ctx, r.Token, offset, data)
		return err
	})
	return result, err
}

func (s *Service) Confirm(ctx context.Context, id string) (catalog.Reservation, error) {
	return s.ConfirmOn(ctx, id, "")
}

// ConfirmOn seals an open upload and publishes it. When pool is non-empty the
// reservation must already live there, which lets a client require that a merge
// handoff moved the upload before it publishes. An uncommitted handoff
// placeholder on another pool is discarded first so a confirm on the source
// does not leave orphaned blocks.
func (s *Service) ConfirmOn(ctx context.Context, id, pool string) (catalog.Reservation, error) {
	var result catalog.Reservation
	err := s.Reservations.Lock(ctx, id, func() error {
		row, err := catalog.GetReservation(ctx, s.Store.SQL(), id)
		if err != nil {
			return err
		}
		if row.Status == "delivered" && (pool == "" || row.Pool == pool) {
			result = row
			return nil
		}
		if pool != "" {
			row, err = s.Reservations.WritableTarget(ctx, id, pool)
		} else {
			row, err = s.Reservations.Writable(ctx, id)
		}
		if err != nil {
			return err
		}
		client, err := s.Nodes.Get(ctx, row.Pool)
		if err != nil {
			return err
		}
		piece, err := client.Seal(ctx, row.Token)
		if err != nil {
			return err
		}
		if piece.Token != row.Token || piece.Size != row.Size || !piece.Sealed() {
			return wire.Unavailable("node seal does not match the reservation")
		}
		return s.Store.Tx(ctx, func(tx *sql.Tx) error {
			obj, err := catalog.Replace(ctx, tx, row, piece.Digest)
			if err != nil {
				return err
			}
			result, err = catalog.DeliverReservation(ctx, tx, id, obj)
			if err != nil {
				return err
			}
			return catalog.EventAt(ctx, tx, "deposit_confirmed", id, map[string]any{
				"object": obj.Name, "pool": obj.Pool, "token": obj.Token, "generation": obj.Generation, "digest": obj.Digest,
			})
		})
	})
	if err == nil {
		// The upload is published on its sealed pool; any uncommitted handoff
		// placeholder is now dead weight.
		_ = s.Reservations.DiscardHandoff(ctx, id)
	}
	return result, err
}

func (s *Service) Object(ctx context.Context, name string) (catalog.Object, error) {
	if !wire.Name(name) {
		return catalog.Object{}, wire.Bad("invalid object name")
	}
	return catalog.GetObject(ctx, s.Store.SQL(), name)
}

func (s *Service) Delete(ctx context.Context, name string, generation int64) (catalog.Object, error) {
	if !wire.Name(name) || generation <= 0 {
		return catalog.Object{}, wire.Bad("invalid name or generation")
	}
	var object catalog.Object
	err := s.Store.Tx(ctx, func(tx *sql.Tx) error {
		var err error
		object, err = catalog.Delete(ctx, tx, name, generation)
		return err
	})
	return object, err
}

type ReadRange struct {
	Object catalog.Object
	Offset int64
	Length int64
	First  []byte
	node   *agent.Client
}

func (s *Service) Read(ctx context.Context, name string, offset, length int64) (ReadRange, error) {
	if offset < 0 || length < 0 {
		return ReadRange{}, wire.Bad("invalid object range")
	}
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		obj, err := s.Object(ctx, name)
		if err != nil {
			return ReadRange{}, err
		}
		if offset > obj.Size {
			return ReadRange{}, wire.Err(416, "range", "start beyond the end of object")
		}
		node, err := s.Nodes.Get(ctx, obj.Pool)
		if err != nil {
			return ReadRange{}, err
		}
		length = min(length, obj.Size-offset)
		first, err := node.Read(ctx, obj.Token, offset, min(length, wire.MaxChunk))
		if err == nil {
			if int64(len(first)) != min(length, wire.MaxChunk) {
				return ReadRange{}, wire.Unavailable("node returned shorter data than directory")
			}
			return ReadRange{Object: obj, Offset: offset, Length: length, First: first, node: node}, nil
		}
		lastErr = err
		if !wire.Is(err, "missing") {
			return ReadRange{}, err
		}
		current, err := s.Object(ctx, name)
		if err != nil {
			return ReadRange{}, err
		}
		if current.Token == obj.Token {
			break
		}
	}
	return ReadRange{}, wire.Unavailable("object location unavailable: " + lastErr.Error())
}

func (r ReadRange) Stream(ctx context.Context, w io.Writer) error {
	if _, err := w.Write(r.First); err != nil {
		return err
	}
	offset := r.Offset + int64(len(r.First))
	end := r.Offset + r.Length
	for offset < end {
		size := min(end-offset, wire.MaxChunk)
		data, err := r.node.Read(ctx, r.Object.Token, offset, size)
		if err != nil {
			return fmt.Errorf("stream stopped after %d bytes: %w", offset-r.Offset, err)
		}
		if int64(len(data)) != size {
			return io.ErrUnexpectedEOF
		}
		if _, err = w.Write(data); err != nil {
			return err
		}
		offset += size
	}
	return nil
}
