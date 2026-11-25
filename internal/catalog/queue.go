package catalog

import (
	"context"
	"time"
)

type ReservationQuery struct {
	Pool   string
	Status string
	Before *time.Time
	After  string
	Limit  int64
}

const reservationFilter = `
WHERE ($1='' OR pool=$1)
  AND ($2='' OR status=$2 OR ($2='active' AND status IN('allocating','open','expiring')))
  AND ($3::timestamptz IS NULL OR expires_at<=$3)`

func ReservationPage(ctx context.Context, q Queryer, input ReservationQuery) ([]Reservation, error) {
	query := `SELECT ` + reservationFields + ` FROM reservations ` + reservationFilter +
		` AND request_id COLLATE "C" > $4 ORDER BY request_id COLLATE "C" LIMIT $5`
	return collect(ctx, q, scanReservation, query, input.Pool, input.Status, input.Before, input.After, input.Limit)
}

type ReservationCount struct {
	Pool           string
	Status         string
	Count          int64
	Bytes          int64
	RecordedBlocks int64
	NextExpiry     time.Time
}

func ReservationCounts(ctx context.Context, q Queryer, input ReservationQuery) ([]ReservationCount, error) {
	query := `SELECT pool,status,count(*),sum(size_bytes),COALESCE(sum(block_count),0),min(expires_at) FROM reservations ` +
		reservationFilter + ` GROUP BY pool,status ORDER BY pool,status`
	return collect(ctx, q, func(row Scanner) (ReservationCount, error) {
		var c ReservationCount
		err := row.Scan(&c.Pool, &c.Status, &c.Count, &c.Bytes, &c.RecordedBlocks, &c.NextExpiry)
		return c, err
	}, query, input.Pool, input.Status, input.Before)
}
