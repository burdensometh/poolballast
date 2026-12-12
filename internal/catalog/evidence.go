package catalog

import "context"

func ObjectByToken(ctx context.Context, q Queryer, pool, token string) (Object, error) {
	return scanOne(q.QueryRowContext(ctx, "SELECT "+objectFields+" FROM objects WHERE pool=$1 AND token=$2", pool, token), scanObject, "object token")
}

func ReservationByToken(ctx context.Context, q Queryer, pool, token string) (Reservation, error) {
	return scanOne(q.QueryRowContext(ctx, "SELECT "+reservationFields+" FROM reservations WHERE pool=$1 AND token=$2", pool, token), scanReservation, "reservation token")
}

func TransfersByToken(ctx context.Context, q Queryer, pool, token string) ([]TransferReference, error) {
	query := `SELECT p.id,i.object_name,i.state,'source'
FROM merge_items i JOIN merge_plans p ON p.id=i.plan_id WHERE p.source=$1 AND i.source_token=$2
UNION ALL
SELECT p.id,i.object_name,i.state,'target'
FROM merge_items i JOIN merge_plans p ON p.id=i.plan_id WHERE p.target=$1 AND i.target_token=$2
ORDER BY 1,2,4`
	return collect(ctx, q, func(row Scanner) (TransferReference, error) {
		r := TransferReference{Token: token}
		err := row.Scan(&r.Plan, &r.Object, &r.State, &r.Role)
		return r, err
	}, query, pool, token)
}

// HandoffsByToken finds handoff rows that reference a physical token on either
// side of the move.
func HandoffsByToken(ctx context.Context, q Queryer, pool, token string) ([]Handoff, error) {
	result := []Handoff{}
	rows, err := collect(ctx, q, scanHandoff, "SELECT "+handoffFields+" FROM reservation_handoffs "+
		"WHERE (source_pool=$1 AND source_token=$2) OR (target_pool=$1 AND target_token=$2) ORDER BY request_id", pool, token)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		result = append(result, row)
	}
	return result, nil
}
