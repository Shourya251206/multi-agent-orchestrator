-- complete: commit the result of the CURRENT attempt exactly once.
-- KEYS[1]=job hash KEYS[2]=running zset KEYS[3]=event stream
-- ARGV[1]=job_id ARGV[2]=token ARGV[3]=result_json ARGV[4]=result_hash ARGV[5]=max_result_bytes
-- Preconditions for commit: state == running AND token == current token AND now_ms < lease_until_ms (strict).
-- Returns {status, detail}: committed|already_completed|conflict_terminal|not_running|stale_token|lease_expired|missing|too_large
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
if string.len(ARGV[3]) > tonumber(ARGV[5]) then
  return {'too_large', tostring(string.len(ARGV[3]))}
end
if redis.call('EXISTS', KEYS[1]) == 0 then
  return {'missing', ''}
end
local f = redis.call('HMGET', KEYS[1], 'state', 'token', 'lease_until_ms', 'result_hash', 'attempt_count', 'committed_token', 'run_id')
local state, cur_token, lease_until, stored_hash, attempt, committed_token = f[1], f[2], tonumber(f[3]), f[4], f[5], f[6]
local function reject(reason)
  redis.call('XADD', KEYS[3], '*', 'type', 'commit_rejected', 'job_id', ARGV[1], 'reason', reason,
    'token_digest', string.sub(redis.sha1hex(ARGV[2]), 1, 12), 'state', tostring(state), 'ts_ms', now)
end
if state == 'completed' then
  if committed_token == ARGV[2] and stored_hash == ARGV[4] then
    return {'already_completed', attempt}
  end
  reject('conflict_terminal')
  return {'conflict_terminal', attempt}
end
if state ~= 'running' then
  reject('not_running')
  return {'not_running', tostring(state)}
end
-- MUTATION-BEGIN:token_check
if cur_token ~= ARGV[2] then
  reject('stale_token')
  return {'stale_token', attempt}
end
-- MUTATION-END:token_check
-- MUTATION-BEGIN:lease_check
if now >= lease_until then
  reject('lease_expired')
  return {'lease_expired', tostring(lease_until)}
end
-- MUTATION-END:lease_check
-- ---- writes start here ----
redis.call('HSET', KEYS[1], 'state', 'completed', 'result', ARGV[3], 'result_hash', ARGV[4],
  'committed_token', ARGV[2], 'committed_attempt', attempt, 'completed_at_ms', now, 'updated_at_ms', now,
  'token', '', 'owner', '', 'lease_until_ms', 0)
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('XADD', KEYS[3], '*', 'type', 'committed', 'job_id', ARGV[1], 'run_id', f[7], 'attempt', attempt,
  'result_hash', ARGV[4], 'token_digest', string.sub(redis.sha1hex(ARGV[2]), 1, 12), 'state', 'completed', 'ts_ms', now)
return {'committed', attempt}
