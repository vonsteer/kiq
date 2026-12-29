local state, limit, now = unpack(ARGV)
if state == 'completed' or state == 'failed' then
  repeat
    local pruned = pruneExpired(state, now)
  until pruned < BATCH
end

local jobs = {}
local oldest = redis.call('ZRANGEBYSCORE', base .. 'age:' .. state, 0, 0, 'LIMIT', 0, limit)
for _, member in ipairs(oldest) do
  local id = string.match(member, '^[^:]*:[^:]*:(.*)$')
  local job = redis.call('HGETALL', jobKey(id))
  if #job > 0 then
    table.insert(jobs, job)
  end
end
return jobs
