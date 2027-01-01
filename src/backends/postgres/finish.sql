WITH finished AS (
  UPDATE kiq.jobs SET
    state = $4,
    finished_at = $5,
    expires_at = $6,
    result = $7,
    error = COALESCE($8, error),
    token = NULL,
    lease_until = NULL
  WHERE queue = $1 AND id = $2 AND CASE
    WHEN $10::text IS NULL THEN token = $3
    ELSE state = 'delayed' AND run_at = $11 AND EXISTS (
      SELECT FROM kiq.children
      WHERE children.queue = $1 AND parent_id = $2 AND child = $10 AND children.result IS NULL
    )
  END
  RETURNING id
),
first_surplus AS (
  SELECT finished_at, seq
  FROM kiq.jobs
  WHERE $9::bigint IS NOT NULL
    AND queue = $1
    AND state = $4
    AND id <> $2
    AND finished_at IS NOT NULL
    AND expires_at > $5
  ORDER BY finished_at DESC, seq DESC
  OFFSET $9 - 1
  LIMIT 1
),
deleted AS (
  DELETE FROM kiq.jobs
  WHERE ctid = ANY (ARRAY(
    SELECT ctid
    FROM kiq.jobs
    WHERE queue = $1
      AND state = $4
      AND id <> $2
      AND finished_at IS NOT NULL
      AND (finished_at, seq) <= (SELECT finished_at, seq FROM first_surplus)
      AND EXISTS (SELECT FROM finished)
    ORDER BY finished_at, seq
    LIMIT 1000
    FOR UPDATE SKIP LOCKED
  ))
)
SELECT id FROM finished;
