WITH RECURSIVE priorities AS (
  SELECT min(priority) AS priority
  FROM kiq.jobs
  WHERE queue = $1 AND state IN ('waiting', 'delayed')
  UNION ALL
  SELECT (
    SELECT min(jobs.priority)
    FROM kiq.jobs
    WHERE queue = $1 AND state IN ('waiting', 'delayed') AND jobs.priority > priorities.priority
  )
  FROM priorities
  WHERE priorities.priority IS NOT NULL
),
pending AS MATERIALIZED (
  SELECT due_at_priority.*
  FROM priorities
  CROSS JOIN LATERAL (
    SELECT id, state, jobs.priority, run_at, created_at, seq
    FROM kiq.jobs
    WHERE queue = $1
      AND state IN ('waiting', 'delayed')
      AND jobs.priority = priorities.priority
      AND run_at <= $2
    ORDER BY run_at, created_at, seq
    LIMIT $3
    FOR UPDATE SKIP LOCKED
  ) AS due_at_priority
  LIMIT $3
),
stalled AS MATERIALIZED (
  SELECT id, state, priority, run_at, created_at, seq
  FROM kiq.jobs
  WHERE queue = $1 AND state = 'active' AND lease_until <= $2
  ORDER BY priority, run_at, created_at, seq
  LIMIT $3
  FOR UPDATE SKIP LOCKED
),
due AS (
  SELECT * FROM pending
  UNION ALL
  SELECT * FROM stalled
  ORDER BY priority, run_at, created_at, seq
  LIMIT $3
),
claimed AS (
  UPDATE kiq.jobs SET
    state = 'active',
    token = $4,
    lease_until = $5,
    started_at = $2,
    attempts_made = attempts_made + 1,
    stalled_count = stalled_count + (due.state = 'active')::integer
  FROM due
  WHERE jobs.queue = $1 AND jobs.id = due.id
  RETURNING jobs.*, due.state = 'active' AS stalled
),
expired_jobs AS MATERIALIZED (
  SELECT queue, id
  FROM kiq.jobs
  WHERE expires_at <= $2
  ORDER BY expires_at
  LIMIT $3 + 100
  FOR UPDATE SKIP LOCKED
),
deleted_jobs AS (
  DELETE FROM kiq.jobs USING expired_jobs
  WHERE jobs.queue = expired_jobs.queue AND jobs.id = expired_jobs.id
),
closed_windows AS MATERIALIZED (
  SELECT key
  FROM kiq.rate_limits
  WHERE ends_at <= $2
  ORDER BY ends_at
  LIMIT 100
  FOR UPDATE SKIP LOCKED
),
deleted_windows AS (
  DELETE FROM kiq.rate_limits USING closed_windows
  WHERE rate_limits.key = closed_windows.key
)
SELECT * FROM claimed
ORDER BY priority, run_at, created_at, seq;
