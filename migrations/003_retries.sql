-- When a waiting job may run next. A failed job waits here until its
-- retry time comes.
ALTER TABLE jobs ADD COLUMN run_at TIMESTAMPTZ NOT NULL DEFAULT now();

-- The sweeper asks "which retrying jobs are due?" every second.
-- This index answers that fast. It also covers searches by status
-- alone, so the old status index is no longer needed.
CREATE INDEX jobs_status_run_at_idx ON jobs (status, run_at);
DROP INDEX jobs_status_idx;

-- "failed" is now called "dead": the job is in the dead-letter queue.
UPDATE jobs SET status = 'dead' WHERE status = 'failed';