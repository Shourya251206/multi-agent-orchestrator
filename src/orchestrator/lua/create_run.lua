-- create_run: durable, create-if-absent record of a workflow run's input.
-- KEYS[1]=run hash KEYS[2]=runs set KEYS[3]=event stream
-- ARGV[1]=run_id ARGV[2]=input_json ARGV[3]=input_hash ARGV[4]=policy_json
local existing = redis.call('HGET', KEYS[1], 'input_hash')
if existing then
  if existing == ARGV[3] then return {'exists', redis.call('HGET', KEYS[1], 'status')} end
  return {'conflict', existing}
end
if ARGV[1] == '' or string.len(ARGV[3]) ~= 64 then return {'invalid', 'empty_field'} end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('HSET', KEYS[1], 'run_id', ARGV[1], 'input', ARGV[2], 'input_hash', ARGV[3], 'policy', ARGV[4],
  'status', 'running', 'created_at_ms', now, 'updated_at_ms', now)
redis.call('SADD', KEYS[2], ARGV[1])
redis.call('XADD', KEYS[3], '*', 'type', 'run_created', 'run_id', ARGV[1], 'input_hash', ARGV[3], 'ts_ms', now)
return {'created', 'running'}
