DELETE FROM kiq.jobs
WHERE queue = $1 AND id = $2 AND expires_at <= $3;
