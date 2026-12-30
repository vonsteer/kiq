SELECT pg_notify(split_part(event, ' ', 1), substr(event, strpos(event, ' ') + 1))
FROM unnest($1::text[]) AS event;
