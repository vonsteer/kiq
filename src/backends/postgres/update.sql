UPDATE kiq.jobs SET
  data = COALESCE($4, data),
  progress = COALESCE($5, progress)
WHERE queue = $1 AND id = $2 AND token = $3;
