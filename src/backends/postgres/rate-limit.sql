INSERT INTO kiq.rate_limits AS open (key, ends_at, used)
VALUES ($1, $3, 1)
ON CONFLICT (key) DO UPDATE SET
  ends_at = CASE WHEN open.ends_at > $2 THEN open.ends_at ELSE excluded.ends_at END,
  used = CASE WHEN open.ends_at > $2 THEN LEAST(open.used, $4) + 1 ELSE 1 END
RETURNING ends_at, used;
