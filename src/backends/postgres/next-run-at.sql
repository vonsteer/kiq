WITH RECURSIVE priorities AS (
  SELECT min(priority) AS priority
  FROM kiq.jobs
  WHERE queue = $1 AND state IN ('waiting', 'delayed')
  UNION ALL
  SELECT (
    SELECT min(jobs.priority)
    FROM kiq.jobs
    WHERE queue = $1 AND state IN ('waiting', 'delayed') AND jobs.priority > priorities.priority
  )
  FROM priorities
  WHERE priorities.priority IS NOT NULL
)
SELECT min(first.run_at) AS run_at
FROM priorities
CROSS JOIN LATERAL (
  SELECT run_at
  FROM kiq.jobs
  WHERE queue = $1 AND state IN ('waiting', 'delayed') AND jobs.priority = priorities.priority
  ORDER BY run_at
  LIMIT 1
) AS first;
