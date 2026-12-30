INSERT INTO kiq.paused_queues (queue) VALUES ($1)
ON CONFLICT DO NOTHING;
