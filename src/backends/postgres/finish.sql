WITH finished AS (
  UPDATE kiq.jobs SET
    state = $4,
    finished_at = $5,
    expires_at = $6,
    result = $7,
    error = COALESCE($8, error),
    token = NULL,
    lease_until = NULL
  WHERE queue = $1 AND id = $2 AND token = $3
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
