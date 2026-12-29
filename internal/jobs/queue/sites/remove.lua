-- Removes a claimed source that no workspace subscribes to. Every publication
-- writes a different payload, so any other payload than the claimed one means a
-- workspace subscribed again since the claim, and the source must stay queued.
local payload = redis.call('GET', KEYS[1])
if payload and payload ~= ARGV[2] then
  return 0
end
redis.call('DEL', KEYS[1], KEYS[2], KEYS[3])
for i = 4, #KEYS do
  redis.call('ZREM', KEYS[i], ARGV[1])
end
return 1
