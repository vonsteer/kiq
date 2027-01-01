INSERT INTO kiq.deduplications (queue, key, job_id, created_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT DO NOTHING;
