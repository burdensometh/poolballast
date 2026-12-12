package catalog

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"poolballast/internal/wire"
)

const objectFields = "name,generation,pool,token,size_bytes,digest,updated_at"

func scanObject(r Scanner) (Object, error) {
	var o Object
	err := r.Scan(&o.Name, &o.Generation, &o.Pool, &o.Token, &o.Size, &o.Digest, &o.UpdatedAt)
	return o, err
}

func GetObject(ctx context.Context, q Queryer, name string) (Object, error) {
	return scanOne(q.QueryRowContext(ctx, "SELECT "+objectFields+" FROM objects WHERE name=$1", name), scanObject, "object")
}

func ObjectForUpdate(ctx context.Context, q Queryer, name string) (Object, error) {
	return scanOne(q.QueryRowContext(ctx, "SELECT "+objectFields+" FROM objects WHERE name=$1 FOR UPDATE", name), scanObject, "object")
}

func Objects(ctx context.Context, q Queryer, pool, after string, limit int64) ([]Object, error) {
	const query = "SELECT " + objectFields + " FROM objects WHERE ($1='' OR pool=$1) AND name COLLATE \"C\" > $2 ORDER BY name COLLATE \"C\" LIMIT $3"
	return collect(ctx, q, scanObject, query, pool, after, limit)
}

func AllPoolObjects(ctx context.Context, q Queryer, pool string) ([]Object, error) {
	return collect(ctx, q, scanObject, "SELECT "+objectFields+" FROM objects WHERE pool=$1 ORDER BY name COLLATE \"C\"", pool)
}

func Replace(ctx context.Context, tx *sql.Tx, r Reservation, digest string, retainUntil time.Time) (Object, error) {
	// Row exists even when the object is deleted, so an old generation cannot
	// accidentally match a later incarnation of the same object.
	if _, err := tx.ExecContext(ctx, "INSERT INTO generations(name,sequence) VALUES($1,1) ON CONFLICT DO NOTHING", r.Object); err != nil {
		return Object{}, err
	}
	var generation int64
	if err := tx.QueryRowContext(ctx, "SELECT sequence FROM generations WHERE name=$1 FOR UPDATE", r.Object).Scan(&generation); err != nil {
		return Object{}, err
	}
	old, err := ObjectForUpdate(ctx, tx, r.Object)
	if err != nil && !wire.Is(err, "missing") {
		return Object{}, err
	}
	if old.Generation != r.ExpectedGeneration {
		return Object{}, wire.Conflict("object generation changed")
	}
	if old.Token != "" {
		// Preserve the replaced generation's identity and defer its physical
		// release so a caller that already holds the old token can still read
		// the bytes for the retention window.
		if err := RecordHistory(ctx, tx, old, retainUntil); err != nil {
			return Object{}, err
		}
		if err := RetireAfter(ctx, tx, old.Token, old.Pool, old.Name, "object_replaced", retainUntil); err != nil {
			return Object{}, err
		}
	}
	if _, err = tx.ExecContext(ctx, "UPDATE generations SET sequence=sequence+1 WHERE name=$1", r.Object); err != nil {
		return Object{}, err
	}
	query := "INSERT INTO objects(name,generation,pool,token,size_bytes,digest) VALUES($1,$2,$3,$4,$5,$6) " +
		"ON CONFLICT(name) DO UPDATE SET generation=excluded.generation,pool=excluded.pool,token=excluded.token,size_bytes=excluded.size_bytes,digest=excluded.digest,updated_at=now() RETURNING " + objectFields
	return scanObject(tx.QueryRowContext(ctx, query, r.Object, generation, r.Pool, r.Token, r.Size, digest))
}

func Delete(ctx context.Context, tx *sql.Tx, name string, generation int64) (Object, error) {
	var available int64
	err := tx.QueryRowContext(ctx, "SELECT sequence FROM generations WHERE name=$1 FOR UPDATE", name).Scan(&available)
	if errors.Is(err, sql.ErrNoRows) {
		return Object{}, wire.Missing("object not found")
	}
	if err != nil {
		return Object{}, err
	}
	o, err := ObjectForUpdate(ctx, tx, name)
	if err != nil {
		return Object{}, err
	}
	if generation != o.Generation {
		return Object{}, wire.Conflict("object generation changed")
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM objects WHERE name=$1", name); err != nil {
		return Object{}, err
	}
	if err = Retire(ctx, tx, o.Token, o.Pool, o.Name, "object_deleted"); err != nil {
		return Object{}, err
	}
	return o, EventAt(ctx, tx, "object_deleted", name, map[string]any{"generation": o.Generation, "token": o.Token})
}

func Switch(ctx context.Context, tx *sql.Tx, p MergePlan, item MergeItem) error {
	result, err := tx.ExecContext(ctx,
		"UPDATE objects SET pool=$1,token=$2,updated_at=now() WHERE name=$3 AND generation=$4 AND pool=$5 AND token=$6 AND digest=$7",
		p.Target, item.TargetToken, item.Object, item.Generation, p.Source, item.SourceToken, item.Digest)
	if err = Changed(result, err, "source object changed before cutover"); err != nil {
		return err
	}
	if err = Retire(ctx, tx, item.SourceToken, p.Source, item.Object, "merge_source"); err != nil {
		return err
	}
	return EventAt(ctx, tx, "object_moved", item.Object, map[string]any{
		"generation": item.Generation, "source": p.Source, "target": p.Target, "plan": p.ID,
		"source_token": item.SourceToken, "target_token": item.TargetToken,
	})
}
