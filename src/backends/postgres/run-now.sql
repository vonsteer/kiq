UPDATE kiq.jobs SET
  state = 'waiting',
  run_at = $3,
  attempts_made = CASE state WHEN 'failed' THEN 0 ELSE attempts_made END,
  stalled_count = CASE state WHEN 'failed' THEN 0 ELSE stalled_count END,
  error = CASE state WHEN 'failed' THEN NULL ELSE error END,
  finished_at = NULL,
  expires_at = NULL
WHERE queue = $1
  AND id = $2
  AND state IN ('waiting', 'delayed', 'failed')
  AND (expires_at IS NULL OR expires_at > $3)
  AND CASE run_at
    WHEN $4 THEN NOT EXISTS (
      SELECT FROM kiq.children
      WHERE children.queue = $1 AND parent_id = $2 AND children.result IS NULL
    )
    ELSE NOT $5::boolean
  END
RETURNING opts -> 'deduplication' AS deduplication, created_at;
