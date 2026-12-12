package reservation

import (
	"bytes"
	"context"
	"database/sql"

	"poolballast/internal/agent"
	"poolballast/internal/catalog"
	"poolballast/internal/wire"
)

// HandoffRequest selects where an in-progress upload should continue. Exactly
// one of plan or target is normally supplied; both may be given when they agree.
type HandoffRequest struct {
	Plan   string `json:"plan"`
	Target string `json:"target"`
}

// Handoff copies the confirmed prefix of an open upload to another pool and
// then, and only then, switches the reservation's authoritative location. The
// reservation request ID is unchanged, so the original client can keep
// appending chunks and eventually confirm against the new pool.
//
// A failed handoff never touches the reservation row: the source token stays
// authoritative and appends keep landing where they did before. A destination
// that cannot reserve the full size simply leaves the upload in place.
func (s *Service) Handoff(ctx context.Context, id string, input HandoffRequest) (View, error) {
	if !wire.Name(id) {
		return View{}, wire.Bad("invalid reservation request")
	}
	var view View
	err := s.Lock(ctx, id, func() error {
		current, err := catalog.GetReservation(ctx, s.Store.SQL(), id)
		if err != nil {
			return err
		}
		if _, err = s.handoffLocked(ctx, current, input.Plan, input.Target); err != nil {
			return err
		}
		latest, err := catalog.GetReservation(ctx, s.Store.SQL(), id)
		if err != nil {
			return err
		}
		view = s.inspect(ctx, latest)
		if row, err := catalog.GetHandoff(ctx, s.Store.SQL(), id); err == nil {
			view.Handoff = &row
		}
		return nil
	})
	return view, err
}

func (s *Service) handoffLocked(ctx context.Context, r catalog.Reservation, planID, target string) (catalog.Handoff, error) {
	// A committed handoff is already durable. A retry is a no-op as long as the
	// reservation still points at the recorded destination, even if the caller
	// repeats the original plan/target arguments.
	if existing, err := catalog.GetHandoff(ctx, s.Store.SQL(), r.ID); err == nil {
		if existing.State == "committed" {
			if r.Pool != existing.TargetPool || r.Token != existing.TargetToken {
				return catalog.Handoff{}, wire.Conflict("reservation moved after the handoff completed")
			}
			return existing, nil
		}
	}

	plan, target, err := s.handoffPlan(ctx, r, planID, target)
	if err != nil {
		return catalog.Handoff{}, err
	}
	if r.Status != "open" {
		return catalog.Handoff{}, wire.Conflict("reservation is not open for a handoff")
	}
	if !r.ExpiresAt.After(s.Now()) {
		return catalog.Handoff{}, wire.Conflict("reservation expired")
	}

	handoff, err := catalog.GetHandoff(ctx, s.Store.SQL(), r.ID)
	if wire.Is(err, "missing") {
		handoff = catalog.Handoff{
			RequestID: r.ID, PlanID: plan, SourcePool: r.Pool, SourceToken: r.Token,
			TargetPool: target, TargetToken: wire.Token(), State: "copying",
		}
		handoff, err = catalog.StartHandoff(ctx, s.Store.SQL(), handoff)
	}
	if err != nil {
		return catalog.Handoff{}, err
	}
	if handoff.State == "committed" {
		if r.Pool != handoff.TargetPool || r.Token != handoff.TargetToken {
			return catalog.Handoff{}, wire.Conflict("reservation moved after the handoff completed")
		}
		return handoff, nil
	}
	if handoff.State == "abandoned" {
		return catalog.Handoff{}, wire.Conflict("handoff was abandoned")
	}
	if handoff.SourcePool != r.Pool || handoff.SourceToken != r.Token {
		return catalog.Handoff{}, wire.Conflict("reservation source changed since the handoff began")
	}
	if handoff.TargetPool != target {
		return catalog.Handoff{}, wire.Conflict("handoff destination already fixed")
	}
	if handoff.PlanID != "" && plan != "" && handoff.PlanID != plan {
		return catalog.Handoff{}, wire.Conflict("handoff plan already fixed")
	}

	src, err := s.Nodes.Get(ctx, handoff.SourcePool)
	if err != nil {
		return catalog.Handoff{}, err
	}
	dst, err := s.Nodes.Get(ctx, handoff.TargetPool)
	if err != nil {
		return catalog.Handoff{}, err
	}
	source, err := src.Piece(ctx, handoff.SourceToken)
	if err != nil {
		return catalog.Handoff{}, err
	}
	if source.Size != r.Size {
		return catalog.Handoff{}, wire.Unavailable("source piece does not match the reservation")
	}
	// Reserve the whole placeholder before moving any bytes. A destination
	// without room returns 507 here and the upload stays on its original pool.
	if _, err = dst.Reserve(ctx, handoff.TargetToken, r.Size); err != nil {
		_ = catalog.HandoffError(ctx, s.Store.SQL(), r.ID, err.Error())
		return catalog.Handoff{}, err
	}
	targetPiece, err := dst.Piece(ctx, handoff.TargetToken)
	if err != nil {
		return catalog.Handoff{}, err
	}
	copied, err := s.copyPrefix(ctx, src, dst, handoff, source, targetPiece.Written)
	if err != nil {
		_ = catalog.HandoffError(ctx, s.Store.SQL(), r.ID, err.Error())
		return catalog.Handoff{}, err
	}
	targetPiece, err = dst.Piece(ctx, handoff.TargetToken)
	if err != nil {
		return catalog.Handoff{}, err
	}
	if targetPiece.Written != copied || targetPiece.Size != r.Size {
		return catalog.Handoff{}, wire.Conflict("destination write position does not match the copied prefix")
	}
	handoff, err = catalog.ReadyHandoff(ctx, s.Store.SQL(), r.ID, copied)
	if err != nil {
		return catalog.Handoff{}, err
	}

	err = s.Store.Tx(ctx, func(tx *sql.Tx) error {
		moved, err := catalog.MoveReservation(ctx, tx, r.ID, handoff.SourcePool, handoff.SourceToken,
			handoff.TargetPool, handoff.TargetToken, targetPiece.Blocks)
		if err != nil {
			return err
		}
		handoff.CopiedBytes = copied
		if err = catalog.CommitHandoff(ctx, tx, handoff, moved); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return catalog.Handoff{}, err
	}
	// The catalog now names the destination as authoritative, so the source
	// placeholder can be freed. A failure here stays queued for the sweep and
	// never affects the published location.
	_ = s.releaseToken(ctx, handoff.SourcePool, handoff.SourceToken, r.Object, "reservation_handoff")
	return handoff, nil
}

// HandoffAndContinue is the merge-side entry point. It refuses to hand off a
// reservation that is already partway through a copy to a different
// destination, so a merge cannot redirect an upload that another handoff owns.
func (s *Service) HandoffAndContinue(ctx context.Context, id, planID, target string) (View, error) {
	return s.Handoff(ctx, id, HandoffRequest{Plan: planID, Target: target})
}

// ResumeHandoffs retries handoffs that were interrupted between reserving the
// destination and committing the locator. Each retry is idempotent: it reuses
// the recorded target token and copies only the durable source prefix. A
// handoff whose reservation has since closed is abandoned and its placeholder
// freed.
func (s *Service) ResumeHandoffs(ctx context.Context, limit int64) (HandoffSweep, error) {
	out := HandoffSweep{Committed: []string{}, Abandoned: []string{}, Deferred: make(map[string]string)}
	rows, err := catalog.PendingHandoffs(ctx, s.Store.SQL(), limit)
	if err != nil {
		return out, err
	}
	for _, row := range rows {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		err = s.Lock(ctx, row.RequestID, func() error {
			current, err := catalog.GetReservation(ctx, s.Store.SQL(), row.RequestID)
			if err != nil {
				return err
			}
			if current.Status != "open" || !current.ExpiresAt.After(s.Now()) {
				s.AbandonHandoffLocked(ctx, current)
				out.Abandoned = append(out.Abandoned, row.RequestID)
				return nil
			}
			if _, err = s.handoffLocked(ctx, current, row.PlanID, row.TargetPool); err != nil {
				return err
			}
			out.Committed = append(out.Committed, row.RequestID)
			return nil
		})
		if err != nil {
			out.Deferred[row.RequestID] = err.Error()
		}
	}
	return out, nil
}

type HandoffSweep struct {
	Committed []string          `json:"committed"`
	Abandoned []string          `json:"abandoned"`
	Deferred  map[string]string `json:"deferred"`
}

// handoffPlan validates the requested plan/target pair and returns the resolved
// plan id and destination pool. When only a plan is supplied the destination is
// the plan's target; when only a target is supplied there is no plan binding.
func (s *Service) handoffPlan(ctx context.Context, r catalog.Reservation, planID, target string) (string, string, error) {
	if planID == "" {
		if target == "" {
			return "", "", wire.Bad("handoff requires a target pool or merge plan")
		}
		if !wire.Name(target) {
			return "", "", wire.Bad("invalid handoff target")
		}
		if target == r.Pool {
			return "", "", wire.Bad("handoff target must differ from the current pool")
		}
		return "", target, nil
	}
	if !wire.Name(planID) {
		return "", "", wire.Bad("invalid merge plan")
	}
	plan, err := catalog.GetPlan(ctx, s.Store.SQL(), planID)
	if err != nil {
		return "", "", err
	}
	if plan.Source != r.Pool {
		return "", "", wire.Conflict("reservation is not staged on the merge source")
	}
	if target != "" && target != plan.Target {
		return "", "", wire.Conflict("handoff target differs from the merge destination")
	}
	return plan.ID, plan.Target, nil
}

// copyPrefix copies every durable source byte the destination does not already
// hold. destination is the destination's current write cursor, which lets an
// interrupted or replayed handoff resume instead of rewriting committed bytes.
func (s *Service) copyPrefix(ctx context.Context, src, dst *agent.Client, handoff catalog.Handoff, source agent.Piece, destination int64) (int64, error) {
	end := min(source.Written, source.Size)
	if destination > end {
		return 0, wire.Conflict("destination holds bytes the source has not committed")
	}
	for offset := destination; offset < end; {
		length := min(end-offset, int64(wire.MaxChunk))
		data, err := src.ReadPrefix(ctx, handoff.SourceToken, offset, length)
		if err != nil {
			return 0, err
		}
		if int64(len(data)) != length {
			return 0, wire.Unavailable("source returned a short staged prefix")
		}
		if _, err = dst.Write(ctx, handoff.TargetToken, offset, data); err != nil {
			return 0, err
		}
		offset += length
	}
	// Compare the two durable prefixes byte for byte rather than trusting the
	// append path, which would silently accept a literal replay.
	if end > 0 {
		if err := s.comparePrefix(ctx, src, dst, handoff.SourceToken, handoff.TargetToken, end); err != nil {
			return 0, err
		}
	}
	return end, nil
}

func (s *Service) comparePrefix(ctx context.Context, src, dst *agent.Client, sourceToken, targetToken string, length int64) error {
	for offset := int64(0); offset < length; {
		n := min(length-offset, int64(wire.MaxChunk))
		want, err := src.ReadPrefix(ctx, sourceToken, offset, n)
		if err != nil {
			return err
		}
		got, err := dst.ReadPrefix(ctx, targetToken, offset, n)
		if err != nil {
			return err
		}
		if int64(len(want)) != n || int64(len(got)) != n || !bytes.Equal(want, got) {
			return wire.Conflict("destination prefix differs from the source")
		}
		offset += n
	}
	return nil
}

// releaseToken frees a physical piece and records the receipt. It tolerates a
// piece that is already gone, which makes retries of an interrupted release
// safe.
func (s *Service) releaseToken(ctx context.Context, pool, token, object, reason string) error {
	return s.Store.Locked(ctx, "retirement:"+token, func() error {
		if err := catalog.Retire(ctx, s.Store.SQL(), token, pool, object, reason); err != nil {
			return err
		}
		row, err := catalog.GetRetirement(ctx, s.Store.SQL(), token)
		if err != nil {
			return err
		}
		if row.FreedAt != nil {
			return nil
		}
		client, err := s.Nodes.Get(ctx, pool)
		if err != nil {
			return err
		}
		receipt, err := client.Release(ctx, token)
		if err != nil {
			if !wire.Is(err, "missing") {
				return err
			}
			receipt = agent.Release{Token: token, FreedAt: s.Now().UTC()}
		}
		if receipt.Token != token {
			return wire.Unavailable("node release receipt has a different token")
		}
		return s.Store.Tx(ctx, func(tx *sql.Tx) error {
			if err := catalog.Retired(ctx, tx, token, receipt.FreedAt, receipt.Blocks); err != nil {
				return err
			}
			return catalog.EventAt(ctx, tx, "piece_released", object, map[string]any{
				"token": token, "pool": pool, "blocks": receipt.Blocks, "reason": reason,
			})
		})
	})
}

// AbandonHandoffLocked frees a destination placeholder left by a handoff that
// never committed, for example when the upload is instead confirmed or released
// on its original pool. The caller must already hold the reservation lock. It is
// a no-op once a handoff has committed.
func (s *Service) AbandonHandoffLocked(ctx context.Context, r catalog.Reservation) {
	handoff, err := catalog.GetHandoff(ctx, s.Store.SQL(), r.ID)
	if err != nil || handoff.State == "committed" {
		return
	}
	if _, err = catalog.AbandonHandoff(ctx, s.Store.SQL(), r.ID, "reservation closed before handoff committed"); err != nil {
		return
	}
	_ = s.releaseToken(ctx, handoff.TargetPool, handoff.TargetToken, r.Object, "handoff_abandoned")
}
