-- register: create-if-absent for a logical job whose dependencies have all committed.
-- KEYS[1]=job hash  KEYS[2]=ready zset (role)  KEYS[3]=run job-index set  KEYS[4]=event stream
-- ARGV[1]=job_id ARGV[2]=role ARGV[3]=run_id ARGV[4]=payload_json ARGV[5]=payload_hash
-- ARGV[6]=max_attempts ARGV[7]=deps_json (JSON array of job ids) ARGV[8]=key prefix
-- Returns {status, detail}: created|exists|conflict|deps_not_ready|invalid
-- All validation happens before the first write (scripts do not roll back partial writes).
local max_attempts = tonumber(ARGV[6])
if not max_attempts or max_attempts < 1 or max_attempts ~= math.floor(max_attempts) then
  return {'invalid', 'max_attempts'}
end
if ARGV[1] == '' or ARGV[2] == '' or ARGV[3] == '' or string.len(ARGV[5]) ~= 64 then
  return {'invalid', 'empty_field'}
end
local existing = redis.call('HGET', KEYS[1], 'payload_hash')
if existing then
  if existing == ARGV[5] then
    return {'exists', redis.call('HGET', KEYS[1], 'state')}
  end
  return {'conflict', existing}
end
local deps = cjson.decode(ARGV[7])
for _, dep in ipairs(deps) do
  local st = redis.call('HGET', ARGV[8] .. ':job:' .. dep, 'state')
  if st ~= 'completed' then
    return {'deps_not_ready', dep}
  end
end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
-- ---- writes start here ----
redis.call('HSET', KEYS[1],
  'id', ARGV[1], 'role', ARGV[2], 'run_id', ARGV[3], 'payload', ARGV[4], 'payload_hash', ARGV[5],
  'deps', ARGV[7], 'state', 'pending', 'attempt_count', 0, 'max_attempts', max_attempts,
  'token', '', 'owner', '', 'lease_until_ms', 0, 'next_run_at_ms', now,
  'created_at_ms', now, 'updated_at_ms', now)
redis.call('ZADD', KEYS[2], now, ARGV[1])
redis.call('SADD', KEYS[3], ARGV[1])
redis.call('XADD', KEYS[4], '*', 'type', 'registered', 'job_id', ARGV[1], 'role', ARGV[2], 'run_id', ARGV[3],
  'state', 'pending', 'payload_hash', ARGV[5], 'ts_ms', now)
return {'created', 'pending'}
