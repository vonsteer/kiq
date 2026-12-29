SELECT
  count(*) FILTER (WHERE state = 'waiting')::integer AS waiting,
  count(*) FILTER (WHERE state = 'delayed')::integer AS delayed,
  count(*) FILTER (WHERE state = 'active')::integer AS active,
  count(*) FILTER (WHERE state = 'completed')::integer AS completed,
  count(*) FILTER (WHERE state = 'failed')::integer AS failed
FROM kiq.jobs
WHERE queue = $1 AND (expires_at IS NULL OR expires_at > $2);
