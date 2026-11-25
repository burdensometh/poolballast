package catalog

import (
	"context"
	"database/sql"
	"database/sql/driver"
	_ "embed"
	"encoding/json"
	"errors"
	"time"

	_ "github.com/lib/pq"

	"poolballast/internal/wire"
)

//go:embed schema.sql
var schema string

type Store struct{ db *sql.DB }

type Queryer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type Scanner interface{ Scan(...any) error }

func Open(dsn string) (*Store, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(48)
	db.SetMaxIdleConns(8)
	db.SetConnMaxIdleTime(2 * time.Minute)
	return &Store{db: db}, nil
}

func (s *Store) Close() error                   { return s.db.Close() }
func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }
func (s *Store) SQL() Queryer                   { return s.db }

func (s *Store) Migrate(ctx context.Context) error {
	return s.Tx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(53789324)"); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, schema)
		return err
	})
}

func (s *Store) Tx(ctx context.Context, fn func(*sql.Tx) error) error {
	return s.transaction(ctx, nil, fn)
}

func (s *Store) ReadTx(ctx context.Context, fn func(*sql.Tx) error) error {
	return s.transaction(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}, fn)
}

func (s *Store) transaction(ctx context.Context, options *sql.TxOptions, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Locked serializes a resource across control processes while an operation makes
// both SQL and node requests. Session locks are released before reusing a connection.
func (s *Store) Locked(ctx context.Context, key string, fn func() error) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var locked bool
	for !locked {
		err = conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock(hashtextextended($1, 164))", key).Scan(&locked)
		if err != nil {
			discard(conn)
			return err
		}
		if !locked {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	defer func() {
		release, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if _, err := conn.ExecContext(release, "SELECT pg_advisory_unlock(hashtextextended($1, 164))", key); err != nil {
			discard(conn)
		}
	}()
	return fn()
}

func discard(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}

func scanOne[T any](row Scanner, scan func(Scanner) (T, error), entity string) (T, error) {
	result, err := scan(row)
	if errors.Is(err, sql.ErrNoRows) {
		return result, wire.Missing(entity + " not found")
	}
	return result, err
}

func collect[T any](ctx context.Context, q Queryer, scan func(Scanner) (T, error), query string, args ...any) ([]T, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]T, 0)
	for rows.Next() {
		value, err := scan(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, value)
	}
	return result, rows.Err()
}

func EventAt(ctx context.Context, q Queryer, kind, subject string, detail any) error {
	data, err := json.Marshal(detail)
	if err != nil {
		return err
	}
	_, err = q.ExecContext(ctx, "INSERT INTO journal(kind,subject,detail) VALUES ($1,$2,$3::jsonb)", kind, subject, string(data))
	return err
}

func Events(ctx context.Context, q Queryer, after, limit int64, subject string) ([]Event, error) {
	return collect(ctx, q, scanEvent,
		"SELECT sequence,kind,subject,detail,happened_at FROM journal WHERE sequence>$1 AND ($2='' OR subject=$2) ORDER BY sequence LIMIT $3",
		after, subject, limit)
}

func scanEvent(row Scanner) (Event, error) {
	var e Event
	err := row.Scan(&e.Sequence, &e.Kind, &e.Subject, &e.Detail, &e.HappenedAt)
	return e, err
}

func Changed(result sql.Result, err error, message string) error {
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return wire.Conflict(message)
	}
	return nil
}
