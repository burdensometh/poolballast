package mover

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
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

type StartRequest struct {
	ID     string `json:"id"`
	Source string `json:"source"`
	Target string `json:"target"`
}

type Step struct {
	Plan catalog.MergePlan  `json:"plan"`
	Item *catalog.MergeItem `json:"item,omitempty"`
}

func (s *Service) Start(ctx context.Context, req StartRequest) (catalog.MergePlan, error) {
	if !wire.Name(req.ID) || !wire.Name(req.Source) || !wire.Name(req.Target) || req.Source == req.Target {
		return catalog.MergePlan{}, wire.Bad("invalid plan or pool names")
	}
	var plan catalog.MergePlan
	err := s.Store.Locked(ctx, "merge:"+req.ID, func() error {
		result, err := catalog.GetPlan(ctx, s.Store.SQL(), req.ID)
		switch {
		case err == nil:
			if result.Source != req.Source || result.Target != req.Target {
				return wire.Conflict("plan endpoints already fixed")
			}
			plan = result
			return nil
		case !wire.Is(err, "missing"):
			return err
		}
		for _, name := range []string{req.Source, req.Target} {
			if _, err = catalog.GetPool(ctx, s.Store.SQL(), name); err != nil {
				return err
			}
		}
		return s.Store.Tx(ctx, func(tx *sql.Tx) error {
			plan, err = catalog.InsertPlan(ctx, tx, req.ID, req.Source, req.Target)
			return err
		})
	})
	return plan, err
}

func (s *Service) Advance(ctx context.Context, id string) (Step, error) {
	if !wire.Name(id) {
		return Step{}, wire.Bad("invalid merge plan")
	}
	var step Step
	err := s.Store.Locked(ctx, "merge:"+id, func() error {
		plan, err := catalog.GetPlan(ctx, s.Store.SQL(), id)
		if err != nil {
			return err
		}
		step.Plan = plan
		if plan.State == "complete" {
			return nil
		}
		if plan.State == "waiting" {
			// A plan paused for a lost node is not retried item by item. Probe
			// the endpoints first and only resume once both answer again.
			down := s.outage(ctx, plan)
			if down != "" {
				step.Plan, err = s.pausePlan(ctx, plan, down)
				return err
			}
			if plan, err = s.resumePlan(ctx, plan); err != nil {
				return err
			}
			step.Plan = plan
		}
		item, err := catalog.NextItem(ctx, s.Store.SQL(), id)
		if wire.Is(err, "missing") {
			step.Plan, err = s.complete(ctx, id)
			return err
		}
		if err != nil {
			return err
		}
		step.Item = &item
		err = s.advanceOne(ctx, plan, &item)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if wire.Is(err, "no_space") {
			// The target is reachable but has no contiguous room right now.
			// Park this object and let later objects keep moving; NextItem
			// offers it again once the others are exhausted.
			step.Item = &item
			return s.pauseItem(ctx, &item, err)
		}
		if down := s.outage(ctx, plan); down != "" {
			step.Item = nil
			step.Plan, err = s.pausePlan(ctx, plan, down)
			return err
		}
		writeErr := catalog.ItemState(ctx, s.Store.SQL(), item, item.State, err.Error())
		return errors.Join(err, writeErr)
	})
	return step, err
}

// outage reports why a plan cannot reach its endpoints, naming the node that
// failed. An empty string means both endpoints answered a health probe.
func (s *Service) outage(ctx context.Context, p catalog.MergePlan) string {
	probe, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var down []string
	for _, name := range []string{p.Source, p.Target} {
		client, err := s.Nodes.Get(probe, name)
		if err == nil {
			err = client.Health(probe)
		}
		if err != nil {
			down = append(down, name+": "+err.Error())
		}
	}
	if len(down) == 0 {
		return ""
	}
	return "waiting for node recovery: " + strings.Join(down, "; ")
}

func (s *Service) pausePlan(ctx context.Context, p catalog.MergePlan, message string) (catalog.MergePlan, error) {
	if p.State == "waiting" && p.LastError == message {
		return p, nil
	}
	var result catalog.MergePlan
	err := s.Store.Tx(ctx, func(tx *sql.Tx) error {
		var err error
		result, err = catalog.SetPlanState(ctx, tx, p.ID, "waiting", message)
		if err != nil {
			return err
		}
		if p.State != "waiting" {
			return catalog.EventAt(ctx, tx, "merge_node_wait", p.ID, map[string]string{"detail": message})
		}
		return nil
	})
	return result, err
}

func (s *Service) resumePlan(ctx context.Context, p catalog.MergePlan) (catalog.MergePlan, error) {
	var result catalog.MergePlan
	err := s.Store.Tx(ctx, func(tx *sql.Tx) error {
		var err error
		result, err = catalog.SetPlanState(ctx, tx, p.ID, "running", "")
		if err != nil {
			return err
		}
		return catalog.EventAt(ctx, tx, "merge_resumed", p.ID, map[string]string{"source": p.Source, "target": p.Target})
	})
	return result, err
}

// pauseItem records an object that cannot fit on the target yet. The object
// stays published in the source pool and keeps its source generation; only the
// target reservation is abandoned, so a later attempt starts cleanly.
func (s *Service) pauseItem(ctx context.Context, item *catalog.MergeItem, cause error) error {
	message := cause.Error()
	if item.State == "waiting" {
		item.LastError = message
		return catalog.ItemState(ctx, s.Store.SQL(), *item, "waiting", message)
	}
	return s.changeWithError(ctx, item, "waiting", message, func(tx *sql.Tx) error {
		return catalog.EventAt(ctx, tx, "merge_waiting", item.PlanID, map[string]any{
			"object": item.Object, "target": item.TargetToken, "detail": message,
		})
	})
}

func (s *Service) complete(ctx context.Context, id string) (catalog.MergePlan, error) {
	var plan catalog.MergePlan
	err := s.Store.Tx(ctx, func(tx *sql.Tx) error {
		var err error
		plan, err = catalog.CompletePlan(ctx, tx, id)
		if err != nil {
			return err
		}
		return catalog.EventAt(ctx, tx, "merge_complete", id, map[string]string{"target": plan.Target})
	})
	return plan, err
}

func (s *Service) advanceOne(ctx context.Context, p catalog.MergePlan, item *catalog.MergeItem) error {
	switch item.State {
	case "pending", "waiting":
		return s.copy(ctx, p, item)
	case "copied":
		return s.cutover(ctx, p, item)
	case "switched":
		return s.drain(ctx, item)
	default:
		return fmt.Errorf("merge item in unexpected state %q", item.State)
	}
}

func (s *Service) copy(ctx context.Context, p catalog.MergePlan, item *catalog.MergeItem) error {
	current, err := catalog.GetObject(ctx, s.Store.SQL(), item.Object)
	if wire.Is(err, "missing") || (err == nil && !owns(current, p, *item)) {
		return s.obsolete(ctx, p, item)
	}
	if err != nil {
		return err
	}
	src, err := s.Nodes.Get(ctx, p.Source)
	if err != nil {
		return err
	}
	dst, err := s.Nodes.Get(ctx, p.Target)
	if err != nil {
		return err
	}
	result, err := dst.Reserve(ctx, item.TargetToken, item.Size)
	if err != nil {
		return err
	}
	if !result.Sealed() {
		if err = s.transfer(ctx, src, dst, *item); err != nil {
			return err
		}
		result, err = dst.Seal(ctx, item.TargetToken)
		if err != nil {
			return err
		}
	}
	if result.Digest != item.Digest || result.Size != item.Size {
		return wire.Conflict("copied object digest differs from the source directory")
	}
	return s.change(ctx, item, "copied", func(tx *sql.Tx) error {
		return catalog.EventAt(ctx, tx, "merge_copied", item.PlanID, map[string]any{
			"object": item.Object, "token": item.TargetToken, "blocks": result.Blocks,
		})
	})
}

func (s *Service) transfer(ctx context.Context, src, dst *agent.Client, item catalog.MergeItem) error {
	for offset := int64(0); offset < item.Size; {
		length := min(item.Size-offset, int64(wire.MaxChunk))
		data, err := src.Read(ctx, item.SourceToken, offset, length)
		if err != nil {
			return err
		}
		if int64(len(data)) != length {
			return wire.Unavailable("source returned partial object data")
		}
		if _, err = dst.Write(ctx, item.TargetToken, offset, data); err != nil {
			return err
		}
		offset += length
	}
	return nil
}

func owns(o catalog.Object, p catalog.MergePlan, item catalog.MergeItem) bool {
	return o.Generation == item.Generation && o.Pool == p.Source && o.Token == item.SourceToken && o.Digest == item.Digest
}

func (s *Service) cutover(ctx context.Context, p catalog.MergePlan, item *catalog.MergeItem) error {
	dst, err := s.Nodes.Get(ctx, p.Target)
	if err != nil {
		return err
	}
	physical, err := dst.Piece(ctx, item.TargetToken)
	if err != nil {
		return err
	}
	if physical.Size != item.Size || physical.Digest != item.Digest {
		return wire.Conflict("destination receipt changed since copy")
	}
	err = s.change(ctx, item, "switched", func(tx *sql.Tx) error { return catalog.Switch(ctx, tx, p, *item) })
	if wire.Is(err, "conflict") {
		current, readErr := catalog.GetObject(ctx, s.Store.SQL(), item.Object)
		if wire.Is(readErr, "missing") || (readErr == nil && !owns(current, p, *item)) {
			return s.obsolete(ctx, p, item)
		}
	}
	return err
}

func (s *Service) obsolete(ctx context.Context, p catalog.MergePlan, item *catalog.MergeItem) error {
	return s.change(ctx, item, "obsolete", func(tx *sql.Tx) error {
		if err := catalog.Retire(ctx, tx, item.TargetToken, p.Target, item.Object, "obsolete_copy"); err != nil {
			return err
		}
		return catalog.EventAt(ctx, tx, "merge_obsolete", item.PlanID, map[string]string{"object": item.Object})
	})
}

func (s *Service) drain(ctx context.Context, item *catalog.MergeItem) error {
	if _, err := s.Reclaim(ctx, item.SourceToken); err != nil {
		return err
	}
	return s.change(ctx, item, "done", func(tx *sql.Tx) error {
		return catalog.EventAt(ctx, tx, "merge_source_released", item.PlanID, map[string]string{
			"object": item.Object, "token": item.SourceToken,
		})
	})
}

func (s *Service) change(ctx context.Context, item *catalog.MergeItem, state string, effect func(*sql.Tx) error) error {
	return s.changeWithError(ctx, item, state, "", effect)
}

func (s *Service) changeWithError(ctx context.Context, item *catalog.MergeItem, state, message string, effect func(*sql.Tx) error) error {
	err := s.Store.Tx(ctx, func(tx *sql.Tx) error {
		if err := effect(tx); err != nil {
			return err
		}
		return catalog.ItemState(ctx, tx, *item, state, message)
	})
	if err == nil {
		item.State = state
		item.LastError = message
		item.UpdatedAt = time.Now().UTC()
	}
	return err
}

type Reclaimed struct {
	Freed    []catalog.Retirement `json:"freed"`
	Deferred map[string]string    `json:"deferred"`
}

func (s *Service) Sweep(ctx context.Context, limit int64) (Reclaimed, error) {
	rows, err := catalog.PendingRetirements(ctx, s.Store.SQL(), limit)
	out := Reclaimed{Freed: []catalog.Retirement{}, Deferred: make(map[string]string)}
	if err != nil {
		return out, err
	}
	for _, row := range rows {
		result, err := s.Reclaim(ctx, row.Token)
		if err != nil {
			if ctx.Err() != nil {
				return out, ctx.Err()
			}
			out.Deferred[row.Token] = err.Error()
			continue
		}
		out.Freed = append(out.Freed, result)
	}
	return out, nil
}

func (s *Service) Reclaim(ctx context.Context, token string) (catalog.Retirement, error) {
	var result catalog.Retirement
	err := s.Store.Locked(ctx, "retirement:"+token, func() error {
		row, err := catalog.GetRetirement(ctx, s.Store.SQL(), token)
		if err != nil {
			return err
		}
		if row.FreedAt != nil {
			result = row
			return nil
		}
		client, err := s.Nodes.Get(ctx, row.Pool)
		if err != nil {
			return err
		}
		receipt, err := client.Release(ctx, token)
		if err != nil {
			if !wire.Is(err, "missing") || row.Reason != "obsolete_copy" {
				return errors.Join(err, catalog.RetirementFailed(ctx, s.Store.SQL(), token, err.Error()))
			}
			receipt = agent.Release{Token: token, FreedAt: time.Now().UTC()}
		}
		if receipt.Token != token {
			return wire.Unavailable("node release receipt has a different token")
		}
		err = s.Store.Tx(ctx, func(tx *sql.Tx) error {
			if err := catalog.Retired(ctx, tx, token, receipt.FreedAt, receipt.Blocks); err != nil {
				return err
			}
			return catalog.EventAt(ctx, tx, "piece_released", row.Object, map[string]any{
				"token": token, "pool": row.Pool, "blocks": receipt.Blocks, "reason": row.Reason,
			})
		})
		if err != nil {
			return err
		}
		result, err = catalog.GetRetirement(ctx, s.Store.SQL(), token)
		return err
	})
	return result, err
}
