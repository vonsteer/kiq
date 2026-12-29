UPDATE kiq.jobs SET
  state = $4,
  finished_at = $5,
  expires_at = $6,
  result = $7,
  error = COALESCE($8, error),
  token = NULL,
  lease_until = NULL
WHERE queue = $1 AND id = $2 AND token = $3;
