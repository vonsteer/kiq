SELECT pg_notify('kiq_jobs', address)
FROM unnest($1::text[]) AS address;
