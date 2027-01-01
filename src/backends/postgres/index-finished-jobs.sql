CREATE INDEX IF NOT EXISTS jobs_finished ON kiq.jobs (queue, state, finished_at, seq)
WHERE finished_at IS NOT NULL;
