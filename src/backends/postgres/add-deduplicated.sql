WITH same_id AS (
  SELECT id
  FROM kiq.jobs
  WHERE queue = $1 AND id = $2 AND (expires_at IS NULL OR expires_at > $11)
),
known AS (
  SELECT job_id, created_at, COALESCE(ends_at <= $11, NOT EXISTS (
    SELECT FROM kiq.jobs
    WHERE jobs.queue = $1
      AND jobs.id = known.job_id
      AND jobs.created_at = known.created_at
      AND state IN ('waiting', 'delayed', 'active')
  )) AS is_free
  FROM kiq.deduplications AS known
  WHERE queue = $1 AND key = $12
),
holder AS (
  INSERT INTO kiq.deduplications AS held (queue, key, job_id, created_at, ends_at)
  SELECT $1, $12, $2, $10, $13
  WHERE NOT EXISTS (SELECT FROM same_id) AND NOT EXISTS (SELECT FROM known WHERE NOT is_free)
  ON CONFLICT (queue, key) DO UPDATE SET
    job_id = CASE WHEN (held.job_id, held.created_at) IN (SELECT job_id, created_at FROM known)
      THEN excluded.job_id ELSE held.job_id END,
    created_at = CASE WHEN (held.job_id, held.created_at) IN (SELECT job_id, created_at FROM known)
      THEN excluded.created_at ELSE held.created_at END,
    ends_at = CASE WHEN (held.job_id, held.created_at) IN (SELECT job_id, created_at FROM known)
      THEN excluded.ends_at ELSE held.ends_at END
  RETURNING job_id, created_at
),
added AS (
  INSERT INTO kiq.jobs AS existing
    (queue, id, name, data, meta, opts, priority, state, run_at, created_at)
  SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10
  FROM holder
  WHERE job_id = $2 AND created_at = $10
  ON CONFLICT (queue, id) DO UPDATE SET
    seq = excluded.seq,
    name = excluded.name,
    data = excluded.data,
    meta = excluded.meta,
    opts = excluded.opts,
    priority = excluded.priority,
    state = excluded.state,
    run_at = excluded.run_at,
    created_at = excluded.created_at,
    attempts_made = 0,
    stalled_count = 0,
    started_at = NULL,
    finished_at = NULL,
    expires_at = NULL,
    result = NULL,
    progress = NULL,
    error = NULL,
    parent = NULL,
    children = NULL
  WHERE existing.expires_at <= $11
  RETURNING id
)
SELECT
  COALESCE(
    (SELECT id FROM same_id),
    (SELECT job_id FROM holder),
    (SELECT job_id FROM known)
  ) AS id,
  EXISTS (SELECT FROM added) AS created;
