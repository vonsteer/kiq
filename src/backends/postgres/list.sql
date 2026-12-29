SELECT * FROM kiq.jobs
WHERE queue = $1 AND state = $2 AND (expires_at IS NULL OR expires_at > $3)
ORDER BY created_at, seq
LIMIT $4;
