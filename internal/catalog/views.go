package catalog

import (
	"context"
	"database/sql"
	"time"
)

type ItemCount struct {
	State string `json:"state"`
	Count int64  `json:"count"`
	Bytes int64  `json:"bytes"`
}

func Plans(ctx context.Context, q Queryer, state, after string, limit int64) ([]MergePlan, error) {
	const query = `SELECT ` + planFields + ` FROM merge_plans WHERE ($1='' OR state=$1)
	AND id COLLATE "C" > $2 ORDER BY id COLLATE "C" LIMIT $3`
	return collect(ctx, q, scanPlan, query, state, after, limit)
}

func PlanCounts(ctx context.Context, q Queryer, id string) ([]ItemCount, error) {
	query := "SELECT state,count(*),COALESCE(sum(size_bytes),0) FROM merge_items WHERE plan_id=$1 GROUP BY state ORDER BY state"
	return collect(ctx, q, func(row Scanner) (ItemCount, error) {
		var c ItemCount
		err := row.Scan(&c.State, &c.Count, &c.Bytes)
		return c, err
	}, query, id)
}

func PlanFailures(ctx context.Context, q Queryer, id string, limit int64) ([]MergeItem, error) {
	query := "SELECT " + itemFields + " FROM merge_items WHERE plan_id=$1 AND last_error<>'' " +
		"ORDER BY updated_at DESC,object_name LIMIT $2"
	return collect(ctx, q, scanItem, query, id, limit)
}

type MergeSummary struct {
	Plan                   MergePlan   `json:"plan"`
	Counts                 []ItemCount `json:"counts"`
	RecentFailures         []MergeItem `json:"recent_failures"`
	OldestPending          *time.Time  `json:"oldest_pending,omitempty"`
	LiveSourceReservations int64       `json:"live_source_reservations"`
}

func (s *Store) PlanOverview(ctx context.Context, id string, limit int64) (MergeSummary, error) {
	var summary MergeSummary
	err := s.ReadTx(ctx, func(tx *sql.Tx) error {
		plan, err := GetPlan(ctx, tx, id)
		if err != nil {
			return err
		}
		summary.Plan = plan
		summary.Counts, err = PlanCounts(ctx, tx, id)
		if err != nil {
			return err
		}
		summary.RecentFailures, err = PlanFailures(ctx, tx, id, limit)
		if err != nil {
			return err
		}
		query := "SELECT min(updated_at) FROM merge_items WHERE plan_id=$1 AND state IN('pending','copied','switched')"
		if err = tx.QueryRowContext(ctx, query, id).Scan(&summary.OldestPending); err != nil {
			return err
		}
		query = "SELECT count(*) FROM reservations WHERE pool=$1 AND status IN('open','allocating','expiring')"
		return tx.QueryRowContext(ctx, query, plan.Source).Scan(&summary.LiveSourceReservations)
	})
	return summary, err
}

type PoolActivity struct {
	Pool                   Pool       `json:"pool"`
	Objects                int64      `json:"objects"`
	PublishedBytes         int64      `json:"published_bytes"`
	ActiveReservations     int64      `json:"active_reservations"`
	ExpiringReservations   int64      `json:"expiring_reservations"`
	ActiveReservationBytes int64      `json:"active_reservation_bytes"`
	PendingRetirements     int64      `json:"pending_retirements"`
	RetirementsWithErrors  int64      `json:"retirements_with_errors"`
	OldestRetirement       *time.Time `json:"oldest_retirement,omitempty"`
}

func (s *Store) Activity(ctx context.Context, pool string) (PoolActivity, error) {
	var activity PoolActivity
	err := s.ReadTx(ctx, func(tx *sql.Tx) error {
		p, err := GetPool(ctx, tx, pool)
		if err != nil {
			return err
		}
		activity.Pool = p
		row := tx.QueryRowContext(ctx, "SELECT count(*),COALESCE(sum(size_bytes),0) FROM objects WHERE pool=$1", pool)
		if err = row.Scan(&activity.Objects, &activity.PublishedBytes); err != nil {
			return err
		}
		row = tx.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER (WHERE status='expiring'),COALESCE(sum(size_bytes),0)
FROM reservations WHERE pool=$1 AND status IN('open','allocating','expiring')`, pool)
		if err = row.Scan(&activity.ActiveReservations, &activity.ExpiringReservations, &activity.ActiveReservationBytes); err != nil {
			return err
		}
		row = tx.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER (WHERE last_error<>''),min(created_at)
FROM retirements WHERE pool=$1 AND freed_at IS NULL`, pool)
		return row.Scan(&activity.PendingRetirements, &activity.RetirementsWithErrors, &activity.OldestRetirement)
	})
	return activity, err
}

// History exposes the retained/reclaimed generation record through the store.
func (s *Store) History(ctx context.Context, name, state, after string, limit int64) ([]ObjectHistory, error) {
	return HistoryPage(ctx, s.SQL(), name, state, after, limit)
}

func Retirements(ctx context.Context, q Queryer, pool, state, after string, limit int64) ([]Retirement, error) {
	query := `SELECT ` + retirementFields + ` FROM retirements
WHERE ($1='' OR pool=$1) AND ($2='' OR ($2='pending' AND freed_at IS NULL) OR ($2='released' AND freed_at IS NOT NULL))
AND token COLLATE "C" > $3 ORDER BY token COLLATE "C" LIMIT $4`
	return collect(ctx, q, scanRetirement, query, pool, state, after, limit)
}
