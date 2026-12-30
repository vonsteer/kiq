DELETE FROM kiq.deduplications
WHERE ctid = ANY (ARRAY(
  SELECT ctid
  FROM kiq.deduplications
  WHERE ends_at <= $1
  ORDER BY ends_at
  LIMIT 100
  FOR UPDATE SKIP LOCKED
));
