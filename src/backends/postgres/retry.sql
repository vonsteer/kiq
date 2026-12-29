UPDATE kiq.jobs SET
  state = 'delayed',
  run_at = $4,
  error = $5,
  token = NULL,
  lease_until = NULL
WHERE queue = $1 AND id = $2 AND token = $3;
