package reservation

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"time"

	"poolballast/internal/agent"
	"poolballast/internal/catalog"
	"poolballast/internal/wire"
)

// maxGroupItems bounds one import batch. It matches the quote simulation limit.
const maxGroupItems = 128

type GroupItemRequest struct {
	Object             string `json:"object"`
	Pool               string `json:"pool"`
	Size               int64  `json:"size"`
	ExpectedGeneration int64  `json:"expected_generation"`
}

type GroupRequest struct {
	ID         string             `json:"group_id"`
	TTLSeconds int64              `json:"ttl_seconds"`
	Items      []GroupItemRequest `json:"items"`
}

// groupSpec is the normalized identity of a group attempt. A retry must repeat
// it exactly; the stored copy decides whether a replay continues or conflicts.
type groupSpec struct {
	TTLSeconds int64              `json:"ttl_seconds"`
	Items      []GroupItemRequest `json:"items"`
}

func (r GroupRequest) spec() groupSpec {
	return groupSpec{TTLSeconds: r.TTLSeconds, Items: r.Items}
}

func (r GroupRequest) reservationID(object string) string { return r.ID + "." + object }

type GroupItemView struct {
	catalog.Reservation
	Physical  *agent.Piece `json:"physical,omitempty"`
	NodeError string       `json:"node_error,omitempty"`
}

type GroupView struct {
	ID             string          `json:"group_id"`
	Status         string          `json:"status"`
	TTLSeconds     int64           `json:"ttl_seconds"`
	ExpiresAt      time.Time       `json:"expires_at"`
	FailureStatus  int64           `json:"failure_status,omitempty"`
	FailureCode    string          `json:"failure_code,omitempty"`
	FailureMessage string          `json:"failure_message,omitempty"`
	Items          []GroupItemView `json:"items"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

func validateGroup(r GroupRequest) error {
	if !wire.Name(r.ID) {
		return wire.Bad("invalid group id")
	}
	if r.TTLSeconds < 1 || r.TTLSeconds > 86400 {
		return wire.Bad("ttl_seconds must be between 1 and 86400")
	}
	if len(r.Items) == 0 || len(r.Items) > maxGroupItems {
		return wire.Bad("group requires 1–128 objects")
	}
	seen := make(map[string]struct{}, len(r.Items))
	for _, item := range r.Items {
		if !wire.Name(item.Object) || !wire.Name(item.Pool) {
			return wire.Bad("invalid object or pool in group")
		}
		if item.Size < 1 || item.Size > wire.MaxObject || item.ExpectedGeneration < 0 {
			return wire.Bad("invalid size or generation in group")
		}
		if !wire.Name(r.ID + "." + item.Object) {
			return wire.Bad("group and object names exceed the reservation id limit")
		}
		if _, dup := seen[item.Object]; dup {
			return wire.Bad("duplicate object in group")
		}
		seen[item.Object] = struct{}{}
	}
	return nil
}

func groupLockKey(id string) string { return "reservation-group:" + id }

func specPools(spec groupSpec) []string {
	seen := make(map[string]struct{}, 2)
	pools := make([]string, 0, 2)
	for _, item := range spec.Items {
		if _, ok := seen[item.Pool]; !ok {
			seen[item.Pool] = struct{}{}
			pools = append(pools, item.Pool)
		}
	}
	sort.Strings(pools)
	return pools
}

// lockPools serializes group allocation per touched pool. Locks are taken in a
// global sorted order and held across the node calls, so two groups competing
// for the same free extents are settled one at a time and cannot deadlock.
func (s *Service) lockPools(ctx context.Context, pools []string, fn func() error) error {
	if len(pools) == 0 {
		return fn()
	}
	return s.Store.Locked(ctx, "reservation-group-pool:"+pools[0], func() error {
		return s.lockPools(ctx, pools[1:], fn)
	})
}

func decodeSpec(raw json.RawMessage) (groupSpec, error) {
	var spec groupSpec
	if err := json.Unmarshal(raw, &spec); err != nil || len(spec.Items) == 0 {
		return groupSpec{}, wire.Unavailable("stored group spec is unreadable")
	}
	return spec, nil
}

func asFault(err error) *wire.Fault {
	var f *wire.Fault
	if errors.As(err, &f) {
		return f
	}
	return &wire.Fault{Status: 500, Code: "internal", Message: err.Error()}
}

// decisive reports whether a placement failure is a final verdict for the
// whole group (no fitting extent, or a token its own rollback already
// consumed) as opposed to a transient node or network condition.
func decisive(err error) bool {
	var f *wire.Fault
	return errors.As(err, &f) && (f.Status == 507 || f.Status == 409)
}

func groupFault(g catalog.Group) error {
	return &wire.Fault{Status: int(g.FailureStatus), Code: g.FailureCode, Message: g.FailureMessage}
}

// CreateGroup reserves space for every object of an import batch at once. The
// batch commits only when each item fits on its node; otherwise every physical
// and catalog placeholder of the group is removed and the rejection is
// recorded. Repeating the same group id with the same document replays the
// recorded outcome, including after a control-plane interruption.
func (s *Service) CreateGroup(ctx context.Context, input GroupRequest) (GroupView, error) {
	if err := validateGroup(input); err != nil {
		return GroupView{}, err
	}
	var view GroupView
	err := s.Store.Locked(ctx, groupLockKey(input.ID), func() error {
		group, spec, found, err := s.loadGroup(ctx, input)
		if err != nil {
			return err
		}
		if found {
			switch group.Status {
			case "open":
				view, err = s.groupView(ctx, group, spec)
				return err
			case "rejected":
				return groupFault(group)
			}
		}
		return s.lockPools(ctx, specPools(spec), func() error {
			if !found {
				if group, err = s.startGroup(ctx, input); err != nil {
					return err
				}
			}
			if !group.ExpiresAt.After(s.Now()) {
				fault, err := s.rejectGroup(ctx, group, spec, asFault(wire.Conflict("reservation group expired")))
				if err != nil {
					return err
				}
				return fault
			}
			view, err = s.settleGroup(ctx, group, spec)
			return err
		})
	})
	return view, err
}

// loadGroup reads the recorded state of a group attempt and verifies that a
// replay carries the identical document.
func (s *Service) loadGroup(ctx context.Context, input GroupRequest) (catalog.Group, groupSpec, bool, error) {
	group, err := catalog.GetGroup(ctx, s.Store.SQL(), input.ID)
	if wire.Is(err, "missing") {
		return group, input.spec(), false, nil
	}
	if err != nil {
		return group, groupSpec{}, false, err
	}
	spec, err := decodeSpec(group.Spec)
	if err != nil {
		return group, groupSpec{}, false, err
	}
	if !reflect.DeepEqual(spec, input.spec()) {
		return group, groupSpec{}, false, wire.Conflict("group identity already bound to different conditions")
	}
	return group, spec, true, nil
}

// startGroup records the group intent and one allocating reservation per item
// in a single transaction, before any node is asked for space.
func (s *Service) startGroup(ctx context.Context, input GroupRequest) (catalog.Group, error) {
	encoded, err := json.Marshal(input.spec())
	if err != nil {
		return catalog.Group{}, err
	}
	expires := s.Now().UTC().Add(time.Duration(input.TTLSeconds) * time.Second)
	group := catalog.Group{ID: input.ID, Spec: encoded, Status: "allocating", ExpiresAt: expires}
	err = s.Store.Tx(ctx, func(tx *sql.Tx) error {
		checked := make(map[string]struct{}, 2)
		for _, item := range input.Items {
			if _, ok := checked[item.Pool]; !ok {
				if _, err := catalog.GetPool(ctx, tx, item.Pool); err != nil {
					return err
				}
				checked[item.Pool] = struct{}{}
			}
			current, err := catalog.GetObject(ctx, tx, item.Object)
			if err != nil && !wire.Is(err, "missing") {
				return err
			}
			if current.Generation != item.ExpectedGeneration {
				return wire.Conflict("object generation changed for " + item.Object)
			}
		}
		if err := catalog.StartGroup(ctx, tx, group); err != nil {
			return err
		}
		for _, item := range input.Items {
			row := catalog.Reservation{
				ID: input.reservationID(item.Object), Object: item.Object, Pool: item.Pool,
				Size: item.Size, Token: wire.Token(), ExpectedGeneration: item.ExpectedGeneration,
				ExpiresAt: expires,
			}
			if err := catalog.StartGroupItem(ctx, tx, row); err != nil {
				return err
			}
		}
		return catalog.EventAt(ctx, tx, "reservation_group_started", input.ID, map[string]any{
			"items": len(input.Items), "expires_at": expires,
		})
	})
	if err != nil {
		return catalog.Group{}, err
	}
	return group, nil
}

// settleGroup places every item on its node and commits the group. Nodes grant
// reservations idempotently by token, so resuming an interrupted attempt
// reuses the extents the group already holds instead of allocating twice.
func (s *Service) settleGroup(ctx context.Context, group catalog.Group, spec groupSpec) (GroupView, error) {
	items, err := s.groupItems(ctx, group.ID, spec)
	if err != nil {
		return GroupView{}, err
	}
	pieces := make([]agent.Piece, len(items))
	for i, item := range items {
		client, err := s.Nodes.Get(ctx, item.Pool)
		if err != nil {
			return GroupView{}, err
		}
		p, err := client.Reserve(ctx, item.Token, item.Size)
		if err != nil {
			if decisive(err) {
				fault, rerr := s.rejectGroup(ctx, group, spec, asFault(err))
				if rerr != nil {
					return GroupView{}, rerr
				}
				return GroupView{}, fault
			}
			return GroupView{}, err
		}
		pieces[i] = p
	}
	err = s.Store.Tx(ctx, func(tx *sql.Tx) error {
		for i, item := range items {
			if _, err := catalog.OpenReservation(ctx, tx, item.ID, pieces[i].Blocks); err != nil {
				return err
			}
		}
		updated, err := catalog.OpenGroup(ctx, tx, group.ID)
		if err != nil {
			return err
		}
		group = updated
		placed := make([]map[string]any, 0, len(items))
		for i, item := range items {
			placed = append(placed, map[string]any{
				"request_id": item.ID, "object": item.Object, "pool": item.Pool,
				"token": item.Token, "blocks": pieces[i].Blocks, "start": pieces[i].Start,
			})
		}
		return catalog.EventAt(ctx, tx, "reservation_group_opened", group.ID, map[string]any{"items": placed})
	})
	if err != nil {
		return GroupView{}, err
	}
	return s.groupView(ctx, group, spec)
}

// rejectGroup removes every placeholder the group holds on both sides and
// records the verdict, so a replay of the group id observes the same result.
// Only the group's own tokens are released; placeholders of other requests are
// untouched. A node that cannot be reached defers the recording to a later
// attempt rather than leaving physical space orphaned.
func (s *Service) rejectGroup(ctx context.Context, group catalog.Group, spec groupSpec, cause *wire.Fault) (*wire.Fault, error) {
	items, err := s.groupItems(ctx, group.ID, spec)
	if err != nil {
		return nil, err
	}
	for _, item := range items {
		client, err := s.Nodes.Get(ctx, item.Pool)
		if err != nil {
			return nil, err
		}
		if _, err = client.Release(ctx, item.Token); err != nil && !wire.Is(err, "missing") {
			return nil, err
		}
	}
	ids := make([]string, 0, len(items))
	for _, item := range items {
		ids = append(ids, item.ID)
	}
	err = s.Store.Tx(ctx, func(tx *sql.Tx) error {
		if err := catalog.ReleaseGroupItems(ctx, tx, ids); err != nil {
			return err
		}
		if _, err := catalog.RejectGroup(ctx, tx, group.ID, int64(cause.Status), cause.Code, cause.Message); err != nil {
			return err
		}
		return catalog.EventAt(ctx, tx, "reservation_group_rejected", group.ID, map[string]any{
			"code": cause.Code, "message": cause.Message,
		})
	})
	if err != nil {
		return nil, err
	}
	return cause, nil
}

func (s *Service) groupItems(ctx context.Context, groupID string, spec groupSpec) ([]catalog.Reservation, error) {
	ids := make([]string, 0, len(spec.Items))
	for _, item := range spec.Items {
		ids = append(ids, groupID+"."+item.Object)
	}
	rows, err := catalog.GroupItems(ctx, s.Store.SQL(), ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]catalog.Reservation, len(rows))
	for _, row := range rows {
		byID[row.ID] = row
	}
	items := make([]catalog.Reservation, 0, len(ids))
	for _, id := range ids {
		row, ok := byID[id]
		if !ok {
			return nil, wire.Unavailable("group reservation rows are incomplete")
		}
		items = append(items, row)
	}
	return items, nil
}

// Group returns the recorded state of one import batch.
func (s *Service) Group(ctx context.Context, id string) (GroupView, error) {
	if !wire.Name(id) {
		return GroupView{}, wire.Bad("invalid group id")
	}
	group, err := catalog.GetGroup(ctx, s.Store.SQL(), id)
	if err != nil {
		return GroupView{}, err
	}
	spec, err := decodeSpec(group.Spec)
	if err != nil {
		return GroupView{}, err
	}
	return s.groupView(ctx, group, spec)
}

func (s *Service) groupView(ctx context.Context, group catalog.Group, spec groupSpec) (GroupView, error) {
	items, err := s.groupItems(ctx, group.ID, spec)
	if err != nil {
		return GroupView{}, err
	}
	view := GroupView{
		ID: group.ID, Status: group.Status, TTLSeconds: spec.TTLSeconds, ExpiresAt: group.ExpiresAt,
		FailureStatus: group.FailureStatus, FailureCode: group.FailureCode, FailureMessage: group.FailureMessage,
		Items: make([]GroupItemView, 0, len(items)), CreatedAt: group.CreatedAt, UpdatedAt: group.UpdatedAt,
	}
	for _, item := range items {
		row := GroupItemView{Reservation: item}
		if item.Status != "released" {
			client, err := s.Nodes.Get(ctx, item.Pool)
			if err == nil {
				var p agent.Piece
				p, err = client.Piece(ctx, item.Token)
				if err == nil {
					row.Physical = &p
				}
			}
			if err != nil {
				row.NodeError = err.Error()
			}
		}
		view.Items = append(view.Items, row)
	}
	return view, nil
}

// settleExpiredGroup gives an interrupted or abandoned group its final
// rejection once its deadline has passed, releasing whatever its items still
// hold. Other requests keep their placeholders; only the group's own tokens
// are released.
func (s *Service) settleExpiredGroup(ctx context.Context, id string) error {
	return s.Store.Locked(ctx, groupLockKey(id), func() error {
		group, err := catalog.GetGroup(ctx, s.Store.SQL(), id)
		if err != nil {
			return err
		}
		if group.Status != "allocating" || group.ExpiresAt.After(s.Now()) {
			return nil
		}
		spec, err := decodeSpec(group.Spec)
		if err != nil {
			return err
		}
		return s.lockPools(ctx, specPools(spec), func() error {
			_, err = s.rejectGroup(ctx, group, spec, asFault(wire.Conflict("reservation group expired")))
			return err
		})
	})
}
