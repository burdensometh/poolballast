package catalog

import (
	"context"
	"time"

	"github.com/lib/pq"

	"poolballast/internal/wire"
)

const groupFields = "group_id,spec,status,expires_at,failure_status,failure_code,failure_message,created_at,updated_at"

func scanGroup(s Scanner) (Group, error) {
	var g Group
	err := s.Scan(&g.ID, &g.Spec, &g.Status, &g.ExpiresAt, &g.FailureStatus, &g.FailureCode,
		&g.FailureMessage, &g.CreatedAt, &g.UpdatedAt)
	return g, err
}

func GetGroup(ctx context.Context, q Queryer, id string) (Group, error) {
	return scanOne(q.QueryRowContext(ctx, "SELECT "+groupFields+" FROM reservation_groups WHERE group_id=$1", id), scanGroup, "reservation group")
}

func StartGroup(ctx context.Context, q Queryer, g Group) error {
	query := "INSERT INTO reservation_groups(group_id,spec,status,expires_at) VALUES($1,$2::jsonb,'allocating',$3) ON CONFLICT(group_id) DO NOTHING"
	result, err := q.ExecContext(ctx, query, g.ID, g.Spec, g.ExpiresAt)
	return Changed(result, err, "reservation group already exists")
}

func OpenGroup(ctx context.Context, q Queryer, id string) (Group, error) {
	query := "UPDATE reservation_groups SET status='open',updated_at=now() WHERE group_id=$1 AND status='allocating' RETURNING " + groupFields
	return scanOne(q.QueryRowContext(ctx, query, id), scanGroup, "allocating reservation group")
}

func RejectGroup(ctx context.Context, q Queryer, id string, status int64, code, message string) (Group, error) {
	query := "UPDATE reservation_groups SET status='rejected',failure_status=$2,failure_code=$3,failure_message=$4,updated_at=now() " +
		"WHERE group_id=$1 AND status='allocating' RETURNING " + groupFields
	return scanOne(q.QueryRowContext(ctx, query, id, status, code, message), scanGroup, "allocating reservation group")
}

// GroupItems loads the reservations owned by a group. The caller supplies the
// derived request IDs so no name pattern is matched against other requests.
func GroupItems(ctx context.Context, q Queryer, ids []string) ([]Reservation, error) {
	query := "SELECT " + reservationFields + " FROM reservations WHERE request_id = ANY($1) ORDER BY request_id"
	return collect(ctx, q, scanReservation, query, pq.Array(ids))
}

// StartGroupItem inserts one group-owned reservation. A request ID claimed by
// any other request rejects the whole group instead of being reused.
func StartGroupItem(ctx context.Context, q Queryer, r Reservation) error {
	query := "INSERT INTO reservations(request_id,object_name,pool,token,size_bytes,expected_generation,status,expires_at) " +
		"VALUES($1,$2,$3,$4,$5,$6,'allocating',$7) ON CONFLICT(request_id) DO NOTHING"
	result, err := q.ExecContext(ctx, query, r.ID, r.Object, r.Pool, r.Token, r.Size, r.ExpectedGeneration, r.ExpiresAt)
	return Changed(result, err, "a group reservation id is already claimed by another request")
}

// ReleaseGroupItems drops every catalog placeholder the group still holds. The
// guard fails when a member is mid-transition so the caller retries instead of
// recording a rejection over an in-flight sweep.
func ReleaseGroupItems(ctx context.Context, q Queryer, ids []string) error {
	query := "UPDATE reservations SET status='released',updated_at=now() WHERE request_id = ANY($1) AND status='allocating'"
	if _, err := q.ExecContext(ctx, query, pq.Array(ids)); err != nil {
		return err
	}
	var active int64
	err := q.QueryRowContext(ctx,
		"SELECT count(*) FROM reservations WHERE request_id = ANY($1) AND status IN ('allocating','open','expiring')",
		pq.Array(ids)).Scan(&active)
	if err != nil {
		return err
	}
	if active != 0 {
		return wire.Conflict("group reservation items are still transitioning")
	}
	return nil
}

func ExpiredAllocatingGroups(ctx context.Context, q Queryer, now time.Time, limit int64) ([]Group, error) {
	query := "SELECT " + groupFields + " FROM reservation_groups WHERE status='allocating' AND expires_at<=$1 ORDER BY expires_at,group_id LIMIT $2"
	return collect(ctx, q, scanGroup, query, now, limit)
}
