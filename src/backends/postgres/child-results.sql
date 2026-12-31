SELECT child, result
FROM kiq.children
WHERE queue = $1 AND parent_id = $2 AND result IS NOT NULL;
