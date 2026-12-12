package catalog

import (
	"context"
	"time"
)

const reservationFields = "request_id,object_name,pool,token,size_bytes,expected_generation,status,expires_at,COALESCE(generation,0),COALESCE(digest,''),COALESCE(block_count,0),updated_at"

func scanReservation(s Scanner) (Reservation, error) {
	var r Reservation
	err := s.Scan(&r.ID, &r.Object, &r.Pool, &r.Token, &r.Size, &r.ExpectedGeneration, &r.Status,
		&r.ExpiresAt, &r.Generation, &r.Digest, &r.Blocks, &r.UpdatedAt)
	return r, err
}

func GetReservation(ctx context.Context, q Queryer, id string) (Reservation, error) {
	return scanOne(q.QueryRowContext(ctx, "SELECT "+reservationFields+" FROM reservations WHERE request_id=$1", id), scanReservation, "reservation")
}

func StartReservation(ctx context.Context, q Queryer, r Reservation) (Reservation, error) {
	query := "INSERT INTO reservations(request_id,object_name,pool,token,size_bytes,expected_generation,status,expires_at) " +
		"VALUES($1,$2,$3,$4,$5,$6,'allocating',$7) ON CONFLICT(request_id) DO NOTHING RETURNING " + reservationFields
	return scanOne(q.QueryRowContext(ctx, query, r.ID, r.Object, r.Pool, r.Token, r.Size, r.ExpectedGeneration, r.ExpiresAt), scanReservation, "new reservation")
}

func OpenReservation(ctx context.Context, q Queryer, id string, blocks int64) (Reservation, error) {
	query := "UPDATE reservations SET status='open',block_count=$2,updated_at=now() WHERE request_id=$1 AND status='allocating' RETURNING " + reservationFields
	return scanOne(q.QueryRowContext(ctx, query, id, blocks), scanReservation, "allocating reservation")
}

func DeliverReservation(ctx context.Context, q Queryer, id string, o Object) (Reservation, error) {
	query := "UPDATE reservations SET status='delivered',generation=$2,digest=$3,updated_at=now() WHERE request_id=$1 AND status='open' RETURNING " + reservationFields
	return scanOne(q.QueryRowContext(ctx, query, id, o.Generation, o.Digest), scanReservation, "open reservation")
}

func ExpireReservation(ctx context.Context, q Queryer, id string) (Reservation, error) {
	query := "UPDATE reservations SET status='expiring',updated_at=now() WHERE request_id=$1 AND status IN ('open','allocating') RETURNING " + reservationFields
	return scanOne(q.QueryRowContext(ctx, query, id), scanReservation, "active reservation")
}

func ReleaseReservation(ctx context.Context, q Queryer, id string) (Reservation, error) {
	query := "UPDATE reservations SET status='released',updated_at=now() WHERE request_id=$1 AND status='expiring' RETURNING " + reservationFields
	return scanOne(q.QueryRowContext(ctx, query, id), scanReservation, "releasing reservation")
}

func ReapReservations(ctx context.Context, q Queryer, now time.Time, limit int64) ([]Reservation, error) {
	query := "SELECT " + reservationFields + " FROM reservations WHERE status='expiring' " +
		"OR (status IN ('open','allocating') AND expires_at<=$1) ORDER BY expires_at,request_id LIMIT $2"
	return collect(ctx, q, scanReservation, query, now, limit)
}

func PoolReservations(ctx context.Context, q Queryer, pool string) ([]Reservation, error) {
	query := "SELECT " + reservationFields + " FROM reservations WHERE pool=$1 AND status IN ('allocating','open','expiring') ORDER BY request_id"
	return collect(ctx, q, scanReservation, query, pool)
}

// SourceOpenReservations lists uploads still being written on a pool. A merge
// uses it to find in-progress uploads that should follow the move.
func SourceOpenReservations(ctx context.Context, q Queryer, pool string) ([]Reservation, error) {
	query := "SELECT " + reservationFields + " FROM reservations WHERE pool=$1 AND status='open' ORDER BY request_id"
	return collect(ctx, q, scanReservation, query, pool)
}
