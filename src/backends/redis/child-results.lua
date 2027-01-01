return redis.call('HGETALL', childrenKey(ARGV[1]))
