package catalog

import (
	"encoding/json"
	"time"
)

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
	UpdatedAt          time.Time `json:"updated_at"`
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

type Handoff struct {
	RequestID   string    `json:"request_id"`
	PlanID      string    `json:"plan_id"`
	SourcePool  string    `json:"source_pool"`
	SourceToken string    `json:"source_token"`
	TargetPool  string    `json:"target_pool"`
	TargetToken string    `json:"target_token"`
	CopiedBytes int64     `json:"copied_bytes"`
	State       string    `json:"state"`
	LastError   string    `json:"last_error,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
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
	Handoffs     []Handoff
}

type TransferReference struct {
	Plan   string
	Object string
	Token  string
	State  string
	Role   string
}
