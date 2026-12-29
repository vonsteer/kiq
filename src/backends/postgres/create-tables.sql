CREATE SCHEMA IF NOT EXISTS kiq;

CREATE TABLE kiq.jobs (
  queue text NOT NULL,
  id text NOT NULL,
  seq bigserial NOT NULL,
  name text NOT NULL,
  data json NOT NULL,
  meta json NOT NULL,
  opts json NOT NULL,
  priority double precision NOT NULL,
  state text NOT NULL,
  run_at double precision NOT NULL,
  created_at double precision NOT NULL,
  attempts_made integer NOT NULL DEFAULT 0,
  stalled_count integer NOT NULL DEFAULT 0,
  started_at double precision,
  token text,
  lease_until double precision,
  finished_at double precision,
  expires_at double precision,
  result json,
  error json,
  PRIMARY KEY (queue, id)
);

CREATE INDEX jobs_pending ON kiq.jobs (queue, priority, run_at, created_at, seq)
WHERE state IN ('waiting', 'delayed');

CREATE INDEX jobs_active ON kiq.jobs (queue, lease_until)
WHERE state = 'active';

CREATE INDEX jobs_by_state ON kiq.jobs (queue, state, created_at);

CREATE INDEX jobs_expiry ON kiq.jobs (expires_at)
WHERE expires_at IS NOT NULL;

CREATE TABLE kiq.rate_limits (
  key text PRIMARY KEY,
  ends_at double precision NOT NULL,
  used integer NOT NULL
);

CREATE INDEX rate_limits_expiry ON kiq.rate_limits (ends_at);
