-- retry_or_fail: the current attempt reports an error. Retry with capped exponential backoff if the error is
-- retryable and attempts remain; otherwise terminal failure (+ failed index).
-- KEYS[1]=job hash KEYS[2]=running zset KEYS[3]=ready zset (role) KEYS[4]=failed zset KEYS[5]=event stream
-- ARGV[1]=job_id ARGV[2]=token ARGV[3]=error_class (retryable|permanent) ARGV[4]=error_code ARGV[5]=detail
-- ARGV[6]=base_ms ARGV[7]=cap_ms ARGV[8]=jitter_ms (precomputed, seeded, >=0)
-- delay after failed attempt k = min(cap_ms, base_ms * 2^(k-1)) + jitter_ms   (cap applies to the base part)
-- Same token + strict lease preconditions as complete.
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local cls = ARGV[3]
local base, cap, jitter = tonumber(ARGV[6]), tonumber(ARGV[7]), tonumber(ARGV[8])
if (cls ~= 'retryable' and cls ~= 'permanent') or not base or not cap or not jitter or base < 0 or cap < base or jitter < 0 then
  return redis.error_reply('invalid retry_or_fail args')
end
if redis.call('EXISTS', KEYS[1]) == 0 then
  return {'missing', ''}
end
local f = redis.call('HMGET', KEYS[1], 'state', 'token', 'lease_until_ms', 'attempt_count', 'max_attempts', 'run_id')
local state, cur_token, lease_until, k, maxa = f[1], f[2], tonumber(f[3]), tonumber(f[4]), tonumber(f[5])
if state ~= 'running' then
  return {'not_running', tostring(state)}
end
-- MUTATION-BEGIN:token_check
if cur_token ~= ARGV[2] then
  redis.call('XADD', KEYS[5], '*', 'type', 'error_rejected', 'job_id', ARGV[1], 'reason', 'stale_token', 'ts_ms', now)
  return {'stale_token', tostring(k)}
end
-- MUTATION-END:token_check
if now >= lease_until then
  redis.call('XADD', KEYS[5], '*', 'type', 'error_rejected', 'job_id', ARGV[1], 'reason', 'lease_expired', 'ts_ms', now)
  return {'lease_expired', tostring(lease_until)}
end
local detail = string.sub(ARGV[5], 1, 300)
-- ---- writes start here ----
if cls == 'permanent' or k >= maxa then
  local reason = (cls == 'permanent') and ('permanent:' .. ARGV[4]) or ('exhausted:' .. ARGV[4])
  redis.call('HSET', KEYS[1], 'state', 'failed', 'failure_reason', reason, 'last_error_code', ARGV[4],
    'last_error_detail', detail, 'failed_at_ms', now, 'updated_at_ms', now, 'token', '', 'owner', '', 'lease_until_ms', 0)
  redis.call('ZREM', KEYS[2], ARGV[1])
  redis.call('ZADD', KEYS[4], now, ARGV[1])
  redis.call('XADD', KEYS[5], '*', 'type', 'failed', 'job_id', ARGV[1], 'run_id', f[6], 'attempt', k, 'reason', reason,
    'error_class', cls, 'error_code', ARGV[4], 'state', 'failed', 'ts_ms', now)
  return {'failed', reason}
end
local delay = math.min(cap, base * (2 ^ (k - 1))) + jitter
delay = math.floor(delay)
local next_at = now + delay
redis.call('HSET', KEYS[1], 'state', 'pending', 'next_run_at_ms', next_at, 'last_error_code', ARGV[4],
  'last_error_detail', detail, 'updated_at_ms', now, 'token', '', 'owner', '', 'lease_until_ms', 0)
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('ZADD', KEYS[3], next_at, ARGV[1])
redis.call('XADD', KEYS[5], '*', 'type', 'retry_scheduled', 'job_id', ARGV[1], 'run_id', f[6], 'attempt', k,
  'error_class', cls, 'error_code', ARGV[4], 'delay_ms', delay, 'next_run_at_ms', next_at, 'state', 'pending', 'ts_ms', now)
return {'retry', tostring(next_at), tostring(delay)}
