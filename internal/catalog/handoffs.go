package catalog

import (
	"context"
	"database/sql"
)

const handoffFields = "request_id,COALESCE(plan_id,''),source_pool,source_token,target_pool,target_token," +
	"copied_bytes,state,last_error,created_at,updated_at"

func scanHandoff(s Scanner) (Handoff, error) {
	var h Handoff
	err := s.Scan(&h.RequestID, &h.PlanID, &h.SourcePool, &h.SourceToken, &h.TargetPool,
		&h.TargetToken, &h.CopiedBytes, &h.State, &h.LastError, &h.CreatedAt, &h.UpdatedAt)
	return h, err
}

func GetHandoff(ctx context.Context, q Queryer, id string) (Handoff, error) {
	return scanOne(q.QueryRowContext(ctx, "SELECT "+handoffFields+" FROM reservation_handoffs WHERE request_id=$1", id), scanHandoff, "reservation handoff")
}

// StartHandoff records the intended target token before any bytes move. A retry
// with the same request ID keeps the already chosen token so the node reserve
// and copy phases remain idempotent.
func StartHandoff(ctx context.Context, q Queryer, h Handoff) (Handoff, error) {
	query := "INSERT INTO reservation_handoffs(request_id,plan_id,source_pool,source_token,target_pool,target_token,state) " +
		"VALUES($1,NULLIF($2,''),$3,$4,$5,$6,'copying') ON CONFLICT(request_id) DO NOTHING RETURNING " + handoffFields
	return scanOne(q.QueryRowContext(ctx, query, h.RequestID, h.PlanID, h.SourcePool, h.SourceToken,
		h.TargetPool, h.TargetToken), scanHandoff, "new reservation handoff")
}

// ReadyHandoff durably records how many staged bytes the target now holds. A
// later commit may copy a larger prefix if the upload advanced in between.
func ReadyHandoff(ctx context.Context, q Queryer, id string, copied int64) (Handoff, error) {
	query := "UPDATE reservation_handoffs SET state='ready',copied_bytes=$2,last_error='',updated_at=now() " +
		"WHERE request_id=$1 AND state IN ('copying','ready') RETURNING " + handoffFields
	return scanOne(q.QueryRowContext(ctx, query, id, copied), scanHandoff, "copying handoff")
}

func HandoffError(ctx context.Context, q Queryer, id, message string) error {
	_, err := q.ExecContext(ctx, "UPDATE reservation_handoffs SET last_error=$2,updated_at=now() WHERE request_id=$1 AND state IN ('copying','ready')", id, message)
	return err
}

// PendingHandoffs lists handoffs that have not reached a terminal state, so a
// maintenance pass can finish a copy that was interrupted. Abandoned rows are
// deliberately excluded: they were already given up on and must not revive.
func PendingHandoffs(ctx context.Context, q Queryer, limit int64) ([]Handoff, error) {
	return collect(ctx, q, scanHandoff, "SELECT "+handoffFields+" FROM reservation_handoffs "+
		"WHERE state IN ('copying','ready') ORDER BY updated_at,request_id LIMIT $1", limit)
}

func PlanHandoffs(ctx context.Context, q Queryer, plan string) ([]Handoff, error) {
	return collect(ctx, q, scanHandoff, "SELECT "+handoffFields+" FROM reservation_handoffs "+
		"WHERE plan_id=$1 ORDER BY request_id", plan)
}

func TargetHandoffs(ctx context.Context, q Queryer, pool string) ([]Handoff, error) {
	return collect(ctx, q, scanHandoff, "SELECT "+handoffFields+" FROM reservation_handoffs "+
		"WHERE target_pool=$1 AND state IN ('copying','ready') ORDER BY request_id", pool)
}

// PoolHandoffs returns handoffs that currently hold a placeholder on the given
// pool. Only uncommitted copies matter for physical accounting; committed
// handoffs have already retired their source token.
func PoolHandoffs(ctx context.Context, q Queryer, pool string) ([]Handoff, error) {
	return collect(ctx, q, scanHandoff, "SELECT "+handoffFields+" FROM reservation_handoffs "+
		"WHERE target_pool=$1 AND state IN ('copying','ready') ORDER BY request_id", pool)
}

// MoveReservation is the cutover of a handoff. It only succeeds for the exact
// source incarnation observed before the copy, so a concurrent confirm or
// release cannot be overwritten.
func MoveReservation(ctx context.Context, tx *sql.Tx, id, fromPool, fromToken, toPool, toToken string, blocks int64) (Reservation, error) {
	query := "UPDATE reservations SET pool=$3,token=$4,block_count=$5,updated_at=now() " +
		"WHERE request_id=$1 AND status='open' AND pool=$2 AND token=$6 RETURNING " + reservationFields
	return scanOne(tx.QueryRowContext(ctx, query, id, fromPool, toPool, toToken, blocks, fromToken), scanReservation, "open source reservation")
}

func CommitHandoff(ctx context.Context, tx *sql.Tx, h Handoff, moved Reservation) error {
	res, err := tx.ExecContext(ctx, "UPDATE reservation_handoffs SET state='committed',copied_bytes=$2,last_error='',updated_at=now() "+
		"WHERE request_id=$1 AND state IN ('ready','copying')", h.RequestID, h.CopiedBytes)
	if err = Changed(res, err, "handoff already committed"); err != nil {
		return err
	}
	if err = Retire(ctx, tx, h.SourceToken, h.SourcePool, moved.Object, "reservation_handoff"); err != nil {
		return err
	}
	return EventAt(ctx, tx, "reservation_handoff_committed", h.RequestID, map[string]any{
		"plan": h.PlanID, "source_pool": h.SourcePool, "source_token": h.SourceToken,
		"target_pool": h.TargetPool, "target_token": h.TargetToken, "copied_bytes": h.CopiedBytes,
	})
}

func AbandonHandoff(ctx context.Context, q Queryer, id, message string) (Handoff, error) {
	query := "UPDATE reservation_handoffs SET state='abandoned',last_error=$2,updated_at=now() " +
		"WHERE request_id=$1 AND state IN ('copying','ready') RETURNING " + handoffFields
	return scanOne(q.QueryRowContext(ctx, query, id, message), scanHandoff, "incomplete handoff")
}
