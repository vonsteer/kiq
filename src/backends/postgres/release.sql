UPDATE kiq.jobs SET
  state = 'waiting',
  attempts_made = attempts_made - 1,
  token = NULL,
  lease_until = NULL
WHERE queue = $1 AND id = $2 AND token = $3;
