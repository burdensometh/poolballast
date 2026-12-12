package catalog

import (
	"context"
	"time"
)

const historyFields = "token,name,generation,pool,size_bytes,digest,state,retained_until,created_at,reclaimed_at"

func scanHistory(r Scanner) (ObjectHistory, error) {
	var h ObjectHistory
	err := r.Scan(&h.Token, &h.Name, &h.Generation, &h.Pool, &h.Size, &h.Digest, &h.State,
		&h.RetainedUntil, &h.CreatedAt, &h.ReclaimedAt)
	return h, err
}

// RecordHistory durably remembers a generation that is ceasing to be current.
// The row is independent of the objects table, so a later overwrite, deletion or
// merge of the same name cannot remove the old generation's identity.
func RecordHistory(ctx context.Context, q Queryer, o Object, retainedUntil time.Time) error {
	_, err := q.ExecContext(ctx,
		"INSERT INTO object_history(token,name,generation,pool,size_bytes,digest,state,retained_until) "+
			"VALUES($1,$2,$3,$4,$5,$6,'retained',$7) ON CONFLICT(token) DO NOTHING",
		o.Token, o.Name, o.Generation, o.Pool, o.Size, o.Digest, retainedUntil)
	return err
}

func HistoryByToken(ctx context.Context, q Queryer, token string) (ObjectHistory, error) {
	return scanOne(q.QueryRowContext(ctx, "SELECT "+historyFields+" FROM object_history WHERE token=$1", token), scanHistory, "object history")
}

// HistoryObject resolves a generation that is no longer current. Reads are
// permitted only while the retention window is open; once it has ended the
// identifier is treated as gone even if the physical release has not run yet.
func HistoryObject(ctx context.Context, q Queryer, name string, generation int64, now time.Time) (Object, error) {
	h, err := scanOne(q.QueryRowContext(ctx,
		"SELECT "+historyFields+" FROM object_history WHERE name=$1 AND generation=$2 AND state='retained' AND retained_until>$3",
		name, generation, now), scanHistory, "object generation")
	if err != nil {
		return Object{}, err
	}
	return h.object(), nil
}

func (h ObjectHistory) object() Object {
	retained := h.RetainedUntil
	return Object{
		Name: h.Name, Generation: h.Generation, Pool: h.Pool, Token: h.Token,
		Size: h.Size, Digest: h.Digest, UpdatedAt: h.CreatedAt, RetainedUntil: &retained,
	}
}

// HistoryPage lists remembered generations with a keyset cursor on token. An
// empty name spans every object; an empty state includes retained and reclaimed.
func HistoryPage(ctx context.Context, q Queryer, name, state, after string, limit int64) ([]ObjectHistory, error) {
	query := "SELECT " + historyFields + " FROM object_history " +
		"WHERE ($1='' OR name=$1) AND ($2='' OR state=$2) AND token COLLATE \"C\" > $3 " +
		"ORDER BY token COLLATE \"C\" LIMIT $4"
	return collect(ctx, q, scanHistory, query, name, state, after, limit)
}

// MarkHistoryReclaimed flips a retained generation exactly once. A second call
// is a no-op so a successful physical release is never double-counted.
func MarkHistoryReclaimed(ctx context.Context, q Queryer, token string, at time.Time) error {
	_, err := q.ExecContext(ctx,
		"UPDATE object_history SET state='reclaimed',reclaimed_at=$2 WHERE token=$1 AND state='retained'", token, at)
	return err
}

// GenerationPublished reports whether a token is published as the current
// object of some name. It guards physical reclamation so a retained history row
// can never cause the current generation's extent to be freed.
func GenerationPublished(ctx context.Context, q Queryer, token string) (bool, error) {
	var count int64
	err := q.QueryRowContext(ctx, "SELECT count(*) FROM objects WHERE token=$1", token).Scan(&count)
	return count > 0, err
}
