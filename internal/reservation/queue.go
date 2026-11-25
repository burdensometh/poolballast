package reservation

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"poolballast/internal/catalog"
	"poolballast/internal/wire"
)

type QueueArgs struct {
	Pool   string
	Status string
	Before *time.Time
	After  string
	Limit  int64
}

type Queue struct {
	CapturedAt time.Time             `json:"captured_at"`
	Next       string                `json:"next,omitempty"`
	Items      []catalog.Reservation `json:"items"`
	Buckets    []QueueBucket         `json:"buckets"`
}

type QueueBucket struct {
	Pool           string    `json:"pool"`
	Status         string    `json:"status"`
	Count          int64     `json:"count"`
	Bytes          int64     `json:"bytes"`
	RecordedBlocks int64     `json:"recorded_blocks"`
	NextExpiry     time.Time `json:"next_expiry"`
}

func validStatus(status string) bool {
	switch status {
	case "", "active", "open", "allocating", "expiring", "delivered", "released":
		return true
	default:
		return false
	}
}

func (s *Service) Queue(ctx context.Context, q QueueArgs) (Queue, error) {
	if q.Limit < 1 || q.Limit > 250 || (q.Pool != "" && !wire.Name(q.Pool)) ||
		(q.After != "" && !wire.Name(q.After)) || !validStatus(q.Status) {
		return Queue{}, wire.Bad("invalid reservation queue filter")
	}
	result := Queue{
		CapturedAt: s.Now().UTC(), Items: []catalog.Reservation{}, Buckets: []QueueBucket{},
	}
	err := s.Store.ReadTx(ctx, func(tx *sql.Tx) error {
		query := catalog.ReservationQuery{
			Pool: q.Pool, Status: q.Status, Before: q.Before, After: q.After, Limit: q.Limit + 1,
		}
		items, err := catalog.ReservationPage(ctx, tx, query)
		if err != nil {
			return err
		}
		if int64(len(items)) > q.Limit {
			result.Next = items[q.Limit-1].ID
			items = items[:q.Limit]
		}
		result.Items = items
		source, err := catalog.ReservationCounts(ctx, tx, query)
		if err != nil {
			return err
		}
		for _, entry := range source {
			result.Buckets = append(result.Buckets, QueueBucket{
				Pool: entry.Pool, Status: entry.Status, Count: entry.Count, Bytes: entry.Bytes,
				RecordedBlocks: entry.RecordedBlocks, NextExpiry: entry.NextExpiry,
			})
		}
		return nil
	})
	return result, err
}

func Before(text string) (*time.Time, error) {
	if strings.TrimSpace(text) == "" {
		return nil, nil
	}
	timestamp, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return nil, wire.Bad("before must be an RFC3339 deadline")
	}
	return &timestamp, nil
}
