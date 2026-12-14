-- finish_run: move a run from running to a terminal derived status exactly once.
-- KEYS[1]=run hash KEYS[2]=event stream
-- ARGV[1]=run_id ARGV[2]=status (succeeded|failed) ARGV[3]=reason ARGV[4]=deciding job id
if ARGV[2] ~= 'succeeded' and ARGV[2] ~= 'failed' then return redis.error_reply('invalid run status') end
local cur = redis.call('HGET', KEYS[1], 'status')
if not cur then return {'missing', ''} end
if cur ~= 'running' then
  if cur == ARGV[2] and redis.call('HGET', KEYS[1], 'final_job_id') == ARGV[4] then return {'exists', cur} end
  return {'conflict', cur}
end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('HSET', KEYS[1], 'status', ARGV[2], 'reason', ARGV[3], 'final_job_id', ARGV[4], 'finished_at_ms', now,
  'updated_at_ms', now)
redis.call('XADD', KEYS[2], '*', 'type', 'run_finished', 'run_id', ARGV[1], 'status', ARGV[2], 'reason', ARGV[3],
  'final_job_id', ARGV[4], 'ts_ms', now)
return {'finished', ARGV[2]}
