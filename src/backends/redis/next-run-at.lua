local function firstRunAt(state)
  local member = redis.call('ZRANGE', base .. state, 0, 0)[1]
  return member and tonumber(string.match(member, '^[^:]*'))
end

local waiting = firstRunAt('waiting')
local delayed = firstRunAt('delayed')
if waiting and delayed then
  return pad(math.min(waiting, delayed))
end
return (waiting or delayed) and pad(waiting or delayed)
