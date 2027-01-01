WITH added AS (
  INSERT INTO kiq.jobs
    (queue, id, name, data, meta, opts, priority, state, run_at, created_at, parent, children)
  VALUES
    ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
  ON CONFLICT DO NOTHING
  RETURNING queue, id
),
waits_for AS (
  INSERT INTO kiq.children (queue, parent_id, child)
  SELECT queue, id, unnest($13::text[])
  FROM added
)
SELECT FROM added;
