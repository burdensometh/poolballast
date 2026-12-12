package catalog

import (
	"context"
	"database/sql"

	"poolballast/internal/wire"
)

const planFields = "id,source,target,state,last_error,created_at,updated_at"
const itemFields = "plan_id,object_name,generation,source_token,target_token,size_bytes,digest,state,last_error,updated_at"

func scanPlan(s Scanner) (MergePlan, error) {
	var p MergePlan
	err := s.Scan(&p.ID, &p.Source, &p.Target, &p.State, &p.LastError, &p.CreatedAt, &p.UpdatedAt)
	return p, err
}

func scanItem(s Scanner) (MergeItem, error) {
	var i MergeItem
	err := s.Scan(&i.PlanID, &i.Object, &i.Generation, &i.SourceToken, &i.TargetToken, &i.Size, &i.Digest, &i.State, &i.LastError, &i.UpdatedAt)
	return i, err
}

func GetPlan(ctx context.Context, q Queryer, id string) (MergePlan, error) {
	return scanOne(q.QueryRowContext(ctx, "SELECT "+planFields+" FROM merge_plans WHERE id=$1", id), scanPlan, "merge plan")
}

func InsertPlan(ctx context.Context, tx *sql.Tx, id, source, target string) (MergePlan, error) {
	p, err := scanPlan(tx.QueryRowContext(ctx,
		"INSERT INTO merge_plans(id,source,target,state) VALUES($1,$2,$3,'running') RETURNING "+planFields, id, source, target))
	if err != nil {
		return p, err
	}
	objects, err := AllPoolObjects(ctx, tx, source)
	if err != nil {
		return p, err
	}
	for _, o := range objects {
		if _, err = tx.ExecContext(ctx,
			"INSERT INTO merge_items(plan_id,object_name,generation,source_token,target_token,size_bytes,digest,state) VALUES($1,$2,$3,$4,$5,$6,$7,'pending')",
			id, o.Name, o.Generation, o.Token, wire.Token(), o.Size, o.Digest); err != nil {
			return p, err
		}
	}
	return p, EventAt(ctx, tx, "merge_created", id, map[string]any{"source": source, "target": target, "items": len(objects)})
}

func PlanItems(ctx context.Context, q Queryer, id, after string, limit int64) ([]MergeItem, error) {
	return collect(ctx, q, scanItem, "SELECT "+itemFields+
		" FROM merge_items WHERE plan_id=$1 AND object_name COLLATE \"C\" > $2 ORDER BY object_name COLLATE \"C\" LIMIT $3", id, after, limit)
}

// NextItem returns the next item that can make progress. Items paused for
// target capacity are skipped so later objects that still fit are not blocked
// behind the queue head. Once nothing else is actionable, the oldest paused
// item is offered again so it resumes as soon as the target has room.
func NextItem(ctx context.Context, q Queryer, id string) (MergeItem, error) {
	item, err := scanOne(q.QueryRowContext(ctx, "SELECT "+itemFields+
		" FROM merge_items WHERE plan_id=$1 AND state NOT IN ('done','obsolete','waiting') ORDER BY object_name COLLATE \"C\" LIMIT 1", id), scanItem, "active item")
	if !wire.Is(err, "missing") {
		return item, err
	}
	return scanOne(q.QueryRowContext(ctx, "SELECT "+itemFields+
		" FROM merge_items WHERE plan_id=$1 AND state='waiting' ORDER BY object_name COLLATE \"C\" LIMIT 1", id), scanItem, "active item")
}

// ItemState moves an item from its expected state to the next one, refusing
// the transition if the row already advanced past that state.
func ItemState(ctx context.Context, q Queryer, item MergeItem, state, message string) error {
	res, err := q.ExecContext(ctx, "UPDATE merge_items SET state=$4,last_error=$5,updated_at=now() "+
		"WHERE plan_id=$1 AND object_name=$2 AND state=$3", item.PlanID, item.Object, item.State, state, message)
	return Changed(res, err, "merge item changed")
}

// SetPlanState records the plan-level pause or resumption. Waiting plans are
// still considered by workers; only a node outage pauses the whole plan so its
// items are not retried one by one as if each lacked capacity.
func SetPlanState(ctx context.Context, q Queryer, id, state, message string) (MergePlan, error) {
	query := "UPDATE merge_plans SET state=$2,last_error=$3,updated_at=now() WHERE id=$1 AND state<>'complete' RETURNING " + planFields
	return scanOne(q.QueryRowContext(ctx, query, id, state, message), scanPlan, "merge plan")
}

func CompletePlan(ctx context.Context, q Queryer, id string) (MergePlan, error) {
	query := "UPDATE merge_plans SET state='complete',updated_at=now() WHERE id=$1 AND " +
		"NOT EXISTS (SELECT 1 FROM merge_items WHERE plan_id=$1 AND state NOT IN ('done','obsolete')) RETURNING " + planFields
	return scanOne(q.QueryRowContext(ctx, query, id), scanPlan, "terminal plan")
}

func PoolTransfers(ctx context.Context, q Queryer, pool string) ([]TransferReference, error) {
	const query = `SELECT p.id,i.object_name,i.source_token,i.state,'source'
FROM merge_items i JOIN merge_plans p ON p.id=i.plan_id
WHERE p.source=$1 AND i.state IN ('pending','waiting','copied','switched')
UNION ALL
SELECT p.id,i.object_name,i.target_token,i.state,'target'
FROM merge_items i JOIN merge_plans p ON p.id=i.plan_id
WHERE p.target=$1 AND i.state IN ('pending','waiting','copied','switched')
ORDER BY 1,2,5`
	return collect(ctx, q, func(s Scanner) (TransferReference, error) {
		var r TransferReference
		err := s.Scan(&r.Plan, &r.Object, &r.Token, &r.State, &r.Role)
		return r, err
	}, query, pool)
}
