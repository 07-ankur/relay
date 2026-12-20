package storage

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// WorkerLostAfter is how long a worker can go without a heartbeat
// before we treat it as lost (crashed, or cut off from the network).
const WorkerLostAfter = 15 * time.Second

// WorkerInfo is one row of the workers table.
type WorkerInfo struct {
	ID            string     `json:"id"`
	Hostname      string     `json:"hostname"`
	Queue         string     `json:"queue"`
	Concurrency   int        `json:"concurrency"`
	Status        string     `json:"status"` // "active", "stopped" or "lost"
	ActiveJobs    int        `json:"active_jobs"`
	LastHeartbeat time.Time  `json:"last_heartbeat"`
	RegisteredAt  time.Time  `json:"registered_at"`
	StoppedAt     *time.Time `json:"stopped_at,omitempty"`
}

// WorkerStore saves and loads workers in PostgreSQL.
type WorkerStore struct {
	db *pgxpool.Pool
}

func NewWorkerStore(db *pgxpool.Pool) *WorkerStore {
	return &WorkerStore{db: db}
}

// Register adds a new worker when it starts.
func (s *WorkerStore) Register(ctx context.Context, w WorkerInfo) error {
	_, err := s.db.Exec(ctx, `
		INSERT INTO workers (id, hostname, queue, concurrency, status)
		VALUES ($1, $2, $3, $4, 'active')`,
		w.ID, w.Hostname, w.Queue, w.Concurrency,
	)
	return err
}

// Heartbeat tells the database "this worker is still alive".
func (s *WorkerStore) Heartbeat(ctx context.Context, id string, activeJobs int) error {
	_, err := s.db.Exec(ctx, `
		UPDATE workers
		SET last_heartbeat = NOW(), active_jobs = $2
		WHERE id = $1`, id, activeJobs)
	return err
}

// MarkStopped records a clean shutdown.
func (s *WorkerStore) MarkStopped(ctx context.Context, id string) error {
	_, err := s.db.Exec(ctx, `
		UPDATE workers
		SET status = 'stopped', active_jobs = 0, stopped_at = NOW()
		WHERE id = $1`, id)
	return err
}

// List returns the 100 most recent workers, newest first.
func (s *WorkerStore) List(ctx context.Context) ([]WorkerInfo, error) {
	rows, err := s.db.Query(ctx, `
		SELECT id, hostname, queue, concurrency, status, active_jobs,
		       last_heartbeat, registered_at, stopped_at
		FROM workers
		ORDER BY registered_at DESC
		LIMIT 100`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	// Start with an empty list, not nil, so the JSON is [] instead of null.
	workers := []WorkerInfo{}
	for rows.Next() {
		var w WorkerInfo
		err := rows.Scan(&w.ID, &w.Hostname, &w.Queue, &w.Concurrency, &w.Status, &w.ActiveJobs,
			&w.LastHeartbeat, &w.RegisteredAt, &w.StoppedAt)
		if err != nil {
			return nil, err
		}

		// A worker that says "active" but has gone quiet is probably dead.
		if w.Status == "active" && time.Since(w.LastHeartbeat) > WorkerLostAfter {
			w.Status = "lost"
		}
		workers = append(workers, w)
	}
	return workers, rows.Err()
}