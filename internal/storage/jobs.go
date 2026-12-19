package storage

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"relay/internal/jobs"
)

// ErrNotFound is returned when a job does not exist.
var ErrNotFound = errors.New("job not found")

// JobStore saves and loads jobs in PostgreSQL.
type JobStore struct {
	db *pgxpool.Pool
}

func NewJobStore(db *pgxpool.Pool) *JobStore {
	return &JobStore{db: db}
}

// Create saves a new job.
func (s *JobStore) Create(ctx context.Context, job *jobs.Job) error {
	_, err := s.db.Exec(ctx, `
		INSERT INTO jobs (id, queue, type, status, payload, max_attempts, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		job.ID, job.Queue, job.Type, job.Status, job.Payload, job.MaxAttempts, job.CreatedAt, job.UpdatedAt,
	)
	return err
}

// Get loads one job by ID.
func (s *JobStore) Get(ctx context.Context, id string) (*jobs.Job, error) {
	var job jobs.Job
	err := s.db.QueryRow(ctx, `
		SELECT id, queue, type, status, payload, attempts, max_attempts,
		       last_error, worker_id, created_at, updated_at, started_at, completed_at
		FROM jobs
		WHERE id = $1`, id,
	).Scan(
		&job.ID, &job.Queue, &job.Type, &job.Status, &job.Payload, &job.Attempts, &job.MaxAttempts,
		&job.LastError, &job.WorkerID, &job.CreatedAt, &job.UpdatedAt, &job.StartedAt, &job.CompletedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &job, nil
}

// MarkRunning moves a job from "queued" to "running" and records which worker has it.
// It returns false if the job was not in "queued" state,
// so two workers cannot run the same job at the same time.
func (s *JobStore) MarkRunning(ctx context.Context, id string, workerID string) (bool, error) {
	tag, err := s.db.Exec(ctx, `
		UPDATE jobs
		SET status = 'running', worker_id = $2, attempts = attempts + 1,
		    started_at = NOW(), updated_at = NOW()
		WHERE id = $1 AND status = 'queued'`, id, workerID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// MarkSucceeded records that the job finished without error.
func (s *JobStore) MarkSucceeded(ctx context.Context, id string) error {
	_, err := s.db.Exec(ctx, `
		UPDATE jobs
		SET status = 'succeeded', last_error = NULL, completed_at = NOW(), updated_at = NOW()
		WHERE id = $1`, id)
	return err
}

// MarkFailed records that the job failed, and why.
func (s *JobStore) MarkFailed(ctx context.Context, id string, reason string) error {
	_, err := s.db.Exec(ctx, `
		UPDATE jobs
		SET status = 'failed', last_error = $2, completed_at = NOW(), updated_at = NOW()
		WHERE id = $1`, id, reason)
	return err
}

// Requeue puts a running job back to "queued", so another worker can pick it up.
// Used when a worker stops a job during shutdown.
func (s *JobStore) Requeue(ctx context.Context, id string) error {
	_, err := s.db.Exec(ctx, `
		UPDATE jobs
		SET status = 'queued', worker_id = NULL, started_at = NULL, updated_at = NOW()
		WHERE id = $1 AND status = 'running'`, id)
	return err
}
