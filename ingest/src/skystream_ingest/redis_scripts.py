"""The two Lua scripts that keep the live state consistent.

Redis runs a script as one uninterrupted step, so "is this report newer?" and the writes that
follow can never be split by another client. Tested against a real Redis (see
tests/test_redis_state_store.py).
"""

# Apply one position report, but only if it is newer than the stored one.
#   KEYS[1] aircraft:{icao24} (hash)   KEYS[2] aircraft:geo (GEO set)   KEYS[3] aircraft:seen
#   ARGV[1] icao24   ARGV[2] t_position in ms   ARGV[3] hash expiry in seconds
#   ARGV[4] lon      ARGV[5] lat                ARGV[6..] field, value, field, value, ...
# Returns 1 if applied, 0 if the report was not newer. The hash is replaced as a whole, so a
# field missing from a newer report disappears; only `callsign` is carried over.
APPLY_POSITION = """
local current = redis.call('ZSCORE', KEYS[3], ARGV[1])
if current and tonumber(current) >= tonumber(ARGV[2]) then
  return 0
end

local old_callsign = redis.call('HGET', KEYS[1], 'callsign')
redis.call('DEL', KEYS[1])

local fields = {}
local has_callsign = false
for i = 6, #ARGV, 2 do
  fields[#fields + 1] = ARGV[i]
  fields[#fields + 1] = ARGV[i + 1]
  if ARGV[i] == 'callsign' then
    has_callsign = true
  end
end
if (not has_callsign) and old_callsign then
  fields[#fields + 1] = 'callsign'
  fields[#fields + 1] = old_callsign
end
fields[#fields + 1] = 't_position_ms'
fields[#fields + 1] = ARGV[2]

redis.call('HSET', KEYS[1], unpack(fields))
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]))
redis.call('GEOADD', KEYS[2], ARGV[4], ARGV[5], ARGV[1])
redis.call('ZADD', KEYS[3], ARGV[2], ARGV[1])
return 1
"""

# Remove aircraft last seen before the cutoff from both sorted sets, atomically, so an aircraft
# that was updated a moment ago cannot be removed by mistake.
#   KEYS[1] aircraft:geo   KEYS[2] aircraft:seen   ARGV[1] cutoff in ms
# Returns how many aircraft were removed.
CLEANUP_STALE = """
local stale = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', '(' .. ARGV[1])
local total = #stale
for first = 1, total, 1000 do
  local chunk = {}
  for i = first, math.min(first + 999, total) do
    chunk[#chunk + 1] = stale[i]
  end
  redis.call('ZREM', KEYS[1], unpack(chunk))
  redis.call('ZREM', KEYS[2], unpack(chunk))
end
return total
"""
