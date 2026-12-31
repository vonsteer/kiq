UPDATE kiq.children SET result = $4
WHERE queue = $1 AND parent_id = $2 AND child = $3 AND result IS NULL;
