package catalog

import (
	"context"
	"time"
)

const retirementFields = "token,pool,reason,object_name,created_at,freed_at,COALESCE(blocks,0),attempts,last_error"

func scanRetirement(s Scanner) (Retirement, error) {
	var r Retirement
	err := s.Scan(&r.Token, &r.Pool, &r.Reason, &r.Object, &r.CreatedAt, &r.FreedAt, &r.Blocks, &r.Attempts, &r.LastError)
	return r, err
}

func Retire(ctx context.Context, q Queryer, token, pool, object, reason string) error {
	_, err := q.ExecContext(ctx, "INSERT INTO retirements(token,pool,reason,object_name) VALUES($1,$2,$3,$4) ON CONFLICT(token) DO NOTHING",
		token, pool, reason, object)
	return err
}

func GetRetirement(ctx context.Context, q Queryer, token string) (Retirement, error) {
	return scanOne(q.QueryRowContext(ctx, "SELECT "+retirementFields+" FROM retirements WHERE token=$1", token), scanRetirement, "retirement")
}

func PendingRetirements(ctx context.Context, q Queryer, limit int64) ([]Retirement, error) {
	return collect(ctx, q, scanRetirement, "SELECT "+retirementFields+" FROM retirements WHERE freed_at IS NULL "+
		"ORDER BY attempts,created_at,token LIMIT $1", limit)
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
