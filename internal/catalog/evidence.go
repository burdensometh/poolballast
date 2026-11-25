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
