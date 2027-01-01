CREATE TABLE IF NOT EXISTS kiq.deduplications (
  queue text NOT NULL,
  key text NOT NULL,
  job_id text NOT NULL,
  created_at double precision NOT NULL,
  ends_at double precision,
  PRIMARY KEY (queue, key)
);

CREATE INDEX IF NOT EXISTS deduplications_expiry ON kiq.deduplications (ends_at)
WHERE ends_at IS NOT NULL;
