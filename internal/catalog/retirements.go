package catalog

import (
	"context"
	"time"
)

const retirementFields = "token,pool,reason,object_name,created_at,freed_at,COALESCE(blocks,0),attempts,last_error,retain_until"

func scanRetirement(s Scanner) (Retirement, error) {
	var r Retirement
	err := s.Scan(&r.Token, &r.Pool, &r.Reason, &r.Object, &r.CreatedAt, &r.FreedAt, &r.Blocks, &r.Attempts, &r.LastError, &r.RetainUntil)
	return r, err
}

func Retire(ctx context.Context, q Queryer, token, pool, object, reason string) error {
	_, err := q.ExecContext(ctx, "INSERT INTO retirements(token,pool,reason,object_name) VALUES($1,$2,$3,$4) ON CONFLICT(token) DO NOTHING",
		token, pool, reason, object)
	return err
}

// RetireAfter records a physical release that must wait until retainUntil.
// It never shortens an existing deferral.
func RetireAfter(ctx context.Context, q Queryer, token, pool, object, reason string, retainUntil time.Time) error {
	_, err := q.ExecContext(ctx,
		"INSERT INTO retirements(token,pool,reason,object_name,retain_until) VALUES($1,$2,$3,$4,$5) "+
			"ON CONFLICT(token) DO UPDATE SET retain_until=GREATEST(COALESCE(retirements.retain_until,$5),$5) "+
			"WHERE retirements.freed_at IS NULL",
		token, pool, reason, object, retainUntil)
	return err
}

func GetRetirement(ctx context.Context, q Queryer, token string) (Retirement, error) {
	return scanOne(q.QueryRowContext(ctx, "SELECT "+retirementFields+" FROM retirements WHERE token=$1", token), scanRetirement, "retirement")
}

// DueRetirements lists unreleased tokens whose retention window has ended. Rows
// still inside their retention window are deliberately excluded so a caller can
// keep reading an older generation until then.
func DueRetirements(ctx context.Context, q Queryer, now time.Time, limit int64) ([]Retirement, error) {
	return collect(ctx, q, scanRetirement, "SELECT "+retirementFields+" FROM retirements WHERE freed_at IS NULL "+
		"AND (retain_until IS NULL OR retain_until<=$1) ORDER BY attempts,created_at,token LIMIT $2", now, limit)
}

func PoolRetirements(ctx context.Context, q Queryer, pool string) ([]Retirement, error) {
	return collect(ctx, q, scanRetirement, "SELECT "+retirementFields+
		" FROM retirements WHERE pool=$1 AND freed_at IS NULL ORDER BY created_at,token", pool)
}

func Retired(ctx context.Context, q Queryer, token string, at time.Time, blocks int64) error {
	res, err := q.ExecContext(ctx, "UPDATE retirements SET freed_at=$2,blocks=$3,attempts=attempts+1,last_error='' WHERE token=$1 AND freed_at IS NULL",
		token, at, blocks)
	return Changed(res, err, "retirement already complete")
}

func RetirementFailed(ctx context.Context, q Queryer, token, message string) error {
	_, err := q.ExecContext(ctx, "UPDATE retirements SET attempts=attempts+1,last_error=$2 WHERE token=$1 AND freed_at IS NULL", token, message)
	return err
}
