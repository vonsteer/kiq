local now = ARGV[1]
return {
  redis.call('ZCARD', base .. 'waiting'),
  redis.call('ZCARD', base .. 'delayed'),
  redis.call('ZCARD', base .. 'active'),
  redis.call('ZCOUNT', base .. 'completed', '(' .. now, '+inf'),
  redis.call('ZCOUNT', base .. 'failed', '(' .. now, '+inf'),
}
