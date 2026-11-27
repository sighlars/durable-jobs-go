package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresStore is the real implementation over a bounded connection pool.
type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool}
}

func (s *PostgresStore) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

const jobColumns = `id, title, status, payload, idempotency_key, attempts, max_attempts,
	last_error, lease_owner, lease_expires_at, next_run_at, created_at, updated_at`

func scanJob(row pgx.Row) (Job, error) {
	var j Job
	err := row.Scan(
		&j.ID,
		&j.Title,
		&j.Status,
		&j.Payload,
		&j.IdempotencyKey,
		&j.Attempts,
		&j.MaxAttempts,
		&j.LastError,
		&j.LeaseOwner,
		&j.LeaseExpiresAt,
		&j.NextRunAt,
		&j.CreatedAt,
		&j.UpdatedAt,
	)
	return j, err
}

func (s *PostgresStore) ListJobs(ctx context.Context, status string, limit int) ([]Job, error) {
	var (
		rows pgx.Rows
		err  error
	)
	if status != "" {
		rows, err = s.pool.Query(ctx,
			`SELECT `+jobColumns+` FROM jobs WHERE status = $1 ORDER BY created_at DESC LIMIT $2`,
			status, limit)
	} else {
		rows, err = s.pool.Query(ctx,
			`SELECT `+jobColumns+` FROM jobs ORDER BY created_at DESC LIMIT $1`,
			limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	jobs := []Job{} // empty slice, not nil: JSON encodes as [] not null
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

func (s *PostgresStore) GetJob(ctx context.Context, id string) (Job, error) {
	row := s.pool.QueryRow(ctx,
		`SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id)
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	return j, err
}

func (s *PostgresStore) CreateJob(ctx context.Context, params CreateJobParams) (Job, bool, error) {
	payload := params.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	maxAttempts := params.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}

	if params.IdempotencyKey == nil {
		row := s.pool.QueryRow(ctx,
			`INSERT INTO jobs (id, title, payload, max_attempts)
			 VALUES (gen_random_uuid(), $1, $2, $3)
			 RETURNING `+jobColumns,
			params.Title, payload, maxAttempts)
		j, err := scanJob(row)
		return j, err == nil, err
	}

	row := s.pool.QueryRow(ctx,
		`INSERT INTO jobs (id, title, payload, idempotency_key, max_attempts)
		 VALUES (gen_random_uuid(), $1, $2, $3, $4)
		 ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
		 RETURNING `+jobColumns,
		params.Title, payload, *params.IdempotencyKey, maxAttempts)
	j, err := scanJob(row)
	if err == nil {
		return j, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Job{}, false, err
	}

	// Idempotent replay: fetch existing row.
	existing := s.pool.QueryRow(ctx,
		`SELECT `+jobColumns+` FROM jobs WHERE idempotency_key = $1`,
		*params.IdempotencyKey)
	j, err = scanJob(existing)
	return j, false, err
}

func (s *PostgresStore) UpdateJob(ctx context.Context, id string, title, status *string) (Job, error) {
	row := s.pool.QueryRow(ctx,
		`UPDATE jobs
		    SET title = COALESCE($2, title),
		        status = COALESCE($3, status),
		        updated_at = now()
		  WHERE id = $1
		  RETURNING `+jobColumns, id, title, status)
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	return j, err
}

func (s *PostgresStore) DeleteJob(ctx context.Context, id string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *PostgresStore) ClaimJob(ctx context.Context, workerID string, leaseDuration time.Duration) (Job, error) {
	row := s.pool.QueryRow(ctx, `
		WITH candidate AS (
			SELECT id
			  FROM jobs
			 WHERE (status = 'pending' AND next_run_at <= now())
			    OR (status = 'running' AND lease_expires_at < now())
			 ORDER BY next_run_at ASC, created_at ASC
			 LIMIT 1
			 FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs
		   SET status = 'running',
		       lease_owner = $1,
		       lease_expires_at = now() + ($2 * interval '1 microsecond'),
		       updated_at = now()
		  FROM candidate
		 WHERE jobs.id = candidate.id
		 RETURNING `+`jobs.id, jobs.title, jobs.status, jobs.payload, jobs.idempotency_key,
			jobs.attempts, jobs.max_attempts, jobs.last_error, jobs.lease_owner,
			jobs.lease_expires_at, jobs.next_run_at, jobs.created_at, jobs.updated_at`,
		workerID, leaseDuration.Microseconds())
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNoJobAvailable
	}
	return j, err
}

func (s *PostgresStore) CompleteJob(ctx context.Context, id, workerID string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs
		   SET status = 'done',
		       lease_owner = NULL,
		       lease_expires_at = NULL,
		       updated_at = now()
		 WHERE id = $1
		   AND status = 'running'
		   AND lease_owner = $2`,
		id, workerID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

func (s *PostgresStore) FailJob(ctx context.Context, id, workerID, errMsg string, retryDelay time.Duration) (string, error) {
	var finalStatus string
	err := s.pool.QueryRow(ctx, `
		UPDATE jobs
		   SET attempts = attempts + 1,
		       last_error = $3,
		       lease_owner = NULL,
		       lease_expires_at = NULL,
		       status = CASE WHEN attempts + 1 >= max_attempts THEN 'failed' ELSE 'pending' END,
		       next_run_at = CASE WHEN attempts + 1 >= max_attempts THEN next_run_at ELSE now() + ($4 * interval '1 microsecond') END,
		       updated_at = now()
		 WHERE id = $1
		   AND status = 'running'
		   AND lease_owner = $2
		 RETURNING status`,
		id, workerID, errMsg, retryDelay.Microseconds()).Scan(&finalStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrLeaseLost
	}
	return finalStatus, err
}

func (s *PostgresStore) RenewLease(ctx context.Context, id, workerID string, leaseDuration time.Duration) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs
		   SET lease_expires_at = now() + ($3 * interval '1 microsecond'),
		       updated_at = now()
		 WHERE id = $1
		   AND status = 'running'
		   AND lease_owner = $2`,
		id, workerID, leaseDuration.Microseconds())
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Ensure PostgresStore satisfies the contract at compile time.
var _ Store = (*PostgresStore)(nil)
