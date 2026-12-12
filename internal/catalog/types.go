package catalog

import (
	"encoding/json"
	"time"
)

// DefaultRetention bounds how long a generation superseded by a same-name
// overwrite stays readable through its old identifier before it may be freed.
const DefaultRetention = 10 * time.Minute

type Pool struct {
	Name      string    `json:"name"`
	Endpoint  string    `json:"endpoint"`
	CreatedAt time.Time `json:"created_at"`
}

type Object struct {
	Name       string    `json:"name"`
	Generation int64     `json:"generation"`
	Pool       string    `json:"pool"`
	Token      string    `json:"token"`
	Size       int64     `json:"size"`
	Digest     string    `json:"digest"`
	UpdatedAt  time.Time `json:"updated_at"`
	// RetainedUntil is set only for a non-current generation served from
	// history; it marks how long the caller may keep reading those bytes.
	RetainedUntil *time.Time `json:"retained_until,omitempty"`
}

type Reservation struct {
	ID                 string    `json:"request_id"`
	Object             string    `json:"object"`
	Pool               string    `json:"pool"`
	Token              string    `json:"token"`
	Size               int64     `json:"size"`
	ExpectedGeneration int64     `json:"expected_generation"`
	Status             string    `json:"status"`
	ExpiresAt          time.Time `json:"expires_at"`
	Generation         int64     `json:"generation,omitempty"`
	Digest             string    `json:"digest,omitempty"`
	Blocks             int64     `json:"blocks,omitempty"`
	// RetentionSeconds optionally overrides how long the generation this
	// reservation supersedes must stay readable. Zero uses the default.
	RetentionSeconds int64     `json:"retention_seconds,omitempty"`
	UpdatedAt        time.Time `json:"updated_at"`
}

type MergePlan struct {
	ID        string    `json:"id"`
	Source    string    `json:"source"`
	Target    string    `json:"target"`
	State     string    `json:"state"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type MergeItem struct {
	PlanID      string    `json:"plan_id"`
	Object      string    `json:"object"`
	Generation  int64     `json:"generation"`
	SourceToken string    `json:"source_token"`
	TargetToken string    `json:"target_token"`
	Size        int64     `json:"size"`
	Digest      string    `json:"digest"`
	State       string    `json:"state"`
	LastError   string    `json:"last_error,omitempty"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type Retirement struct {
	Token     string     `json:"token"`
	Pool      string     `json:"pool"`
	Reason    string     `json:"reason"`
	Object    string     `json:"object"`
	CreatedAt time.Time  `json:"created_at"`
	FreedAt   *time.Time `json:"freed_at,omitempty"`
	Blocks    int64      `json:"blocks,omitempty"`
	Attempts  int64      `json:"attempts"`
	LastError string     `json:"last_error,omitempty"`
	// RetainUntil defers the physical release so a caller that still holds an
	// older generation identifier can read its bytes. Nil means release now.
	RetainUntil *time.Time `json:"retain_until,omitempty"`
}

// ObjectHistory is the durable identity of a published generation that is no
// longer current. It is independent of the current object row so a subsequent
// overwrite, deletion or merge of the current generation cannot erase it.
type ObjectHistory struct {
	Token         string     `json:"token"`
	Name          string     `json:"name"`
	Generation    int64      `json:"generation"`
	Pool          string     `json:"pool"`
	Size          int64      `json:"size"`
	Digest        string     `json:"digest"`
	State         string     `json:"state"`
	RetainedUntil time.Time  `json:"retained_until"`
	CreatedAt     time.Time  `json:"created_at"`
	ReclaimedAt   *time.Time `json:"reclaimed_at,omitempty"`
}

type Event struct {
	Sequence   int64           `json:"sequence"`
	Kind       string          `json:"kind"`
	Subject    string          `json:"subject"`
	Detail     json.RawMessage `json:"detail"`
	HappenedAt time.Time       `json:"happened_at"`
}

type PoolSnapshot struct {
	Pool         Pool
	Objects      []Object
	Reservations []Reservation
	Transfers    []TransferReference
	Retirements  []Retirement
}

type TransferReference struct {
	Plan   string
	Object string
	Token  string
	State  string
	Role   string
}
