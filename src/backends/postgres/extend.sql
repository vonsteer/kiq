UPDATE kiq.jobs SET lease_until = $4
WHERE queue = $1 AND id = $2 AND token = $3;
