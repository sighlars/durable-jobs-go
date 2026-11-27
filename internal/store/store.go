package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

var (
	// ErrNotFound is returned when a job id does not exist.
	ErrNotFound = errors.New("not found")
	// ErrNoJobAvailable is returned when no pending or expired-lease job is ready to claim.
	ErrNoJobAvailable = errors.New("no job available")
	// ErrLeaseLost is returned when a worker attempts to update a job whose lease it no longer holds.
	ErrLeaseLost = errors.New("lease lost")
)

const (
	StatusPending = "pending"
	StatusRunning = "running"
	StatusDone    = "done"
	StatusFailed  = "failed"
)

func nowUTC() time.Time { return time.Now().UTC() }

// Job is one unit of durable work.
// Status transitions: pending -> running -> done | failed (or back to pending on retry).
type Job struct {
	ID             string          `json:"id"`
	Title          string          `json:"title"`
	Status         string          `json:"status"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey *string         `json:"idempotency_key,omitempty"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	LastError      *string         `json:"last_error,omitempty"`
	LeaseOwner     *string         `json:"lease_owner,omitempty"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty"`
	NextRunAt      time.Time       `json:"next_run_at"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

// CreateJobParams holds validated input for creating a job.
type CreateJobParams struct {
	Title          string
	Payload        json.RawMessage
	IdempotencyKey *string
	MaxAttempts    int
}

// Store is the persistence contract written in the app's language.
// Handlers and workers depend on this interface; they never see SQL, pgx, or Postgres.
type Store interface {
	Ping(ctx context.Context) error
	ListJobs(ctx context.Context, status string, limit int) ([]Job, error)
	GetJob(ctx context.Context, id string) (Job, error)
	// CreateJob inserts a new job or returns the existing one when IdempotencyKey matches.
	// The boolean return value is true when a new job was created, false on idempotent replay.
	CreateJob(ctx context.Context, params CreateJobParams) (Job, bool, error)
	UpdateJob(ctx context.Context, id string, title, status *string) (Job, error)
	DeleteJob(ctx context.Context, id string) error

	// Worker lease & lifecycle operations
	ClaimJob(ctx context.Context, workerID string, leaseDuration time.Duration) (Job, error)
	CompleteJob(ctx context.Context, id, workerID string) error
	FailJob(ctx context.Context, id, workerID, errMsg string, retryDelay time.Duration) (finalStatus string, err error)
	RenewLease(ctx context.Context, id, workerID string, leaseDuration time.Duration) error
}
