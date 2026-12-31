INSERT INTO kiq.jobs AS existing
  (queue, id, name, data, meta, opts, priority, state, run_at, created_at, parent)
VALUES
  ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $12)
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
  parent = excluded.parent,
  children = NULL
WHERE existing.expires_at <= $11;
