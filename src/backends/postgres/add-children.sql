ALTER TABLE kiq.jobs
  ADD COLUMN IF NOT EXISTS parent json,
  ADD COLUMN IF NOT EXISTS children json;

CREATE TABLE IF NOT EXISTS kiq.children (
  queue text NOT NULL,
  parent_id text NOT NULL,
  child text NOT NULL,
  result json,
  PRIMARY KEY (queue, parent_id, child),
  FOREIGN KEY (queue, parent_id) REFERENCES kiq.jobs (queue, id) ON DELETE CASCADE
);
