DELETE FROM kiq.jobs
WHERE queue = $1 AND id = $2 AND state IN ('waiting', 'delayed');
