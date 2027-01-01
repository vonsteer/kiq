DELETE FROM kiq.deduplications
WHERE ctid = ANY (ARRAY(
  SELECT ctid
  FROM kiq.deduplications
  WHERE queue = $1 AND key = $2 AND job_id = $3 AND created_at = $4
  FOR UPDATE SKIP LOCKED
));
