-- reap_expired: recover attempts whose lease has expired (lease_until_ms <= now), at most ARGV[2] per call.
-- KEYS[1]=running zset KEYS[2]=failed zset KEYS[3]=event stream
-- ARGV[1]=key prefix ARGV[2]=batch ARGV[3]=base_ms ARGV[4]=cap_ms
-- Each expired attempt becomes a delayed retry (retryable error 'lease_expired') or, if its attempts are
-- exhausted, a terminal failure. Acts only on the CURRENT token: it re-reads the authoritative hash.
-- Expiry boundary matches complete: an attempt is expired iff now_ms >= lease_until_ms.
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local batch, base, cap = tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
if not batch or batch < 1 or not base or not cap or cap < base then
  return redis.error_reply('invalid reap args')
end
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, batch)
local out = {}
for _, id in ipairs(ids) do
  local jk = ARGV[1] .. ':job:' .. id
  local f = redis.call('HMGET', jk, 'state', 'lease_until_ms', 'attempt_count', 'max_attempts', 'role', 'run_id', 'token')
  local state, lease_until, k, maxa, role = f[1], tonumber(f[2]), tonumber(f[3]), tonumber(f[4]), f[5]
  if state ~= 'running' then
    redis.call('ZREM', KEYS[1], id)
    redis.call('XADD', KEYS[3], '*', 'type', 'anomaly', 'job_id', id, 'detail', 'running_index_inconsistent',
      'state', tostring(state), 'ts_ms', now)
  elseif lease_until > now then
    redis.call('ZADD', KEYS[1], lease_until, id) -- index score was stale; fix it, do not reap
  else
    local token_digest = string.sub(redis.sha1hex(f[7]), 1, 12)
    if k >= maxa then
      local reason = 'exhausted:lease_expired'
      redis.call('HSET', jk, 'state', 'failed', 'failure_reason', reason, 'last_error_code', 'lease_expired',
        'failed_at_ms', now, 'updated_at_ms', now, 'token', '', 'owner', '', 'lease_until_ms', 0)
      redis.call('ZREM', KEYS[1], id)
      redis.call('ZADD', KEYS[2], now, id)
      redis.call('XADD', KEYS[3], '*', 'type', 'failed', 'job_id', id, 'run_id', f[6], 'attempt', k, 'reason', reason,
        'error_class', 'retryable', 'error_code', 'lease_expired', 'by', 'reaper', 'token_digest', token_digest,
        'state', 'failed', 'ts_ms', now)
      table.insert(out, {id, 'failed'})
    else
      local delay = math.floor(math.min(cap, base * (2 ^ (k - 1))))
      local next_at = now + delay
      redis.call('HSET', jk, 'state', 'pending', 'next_run_at_ms', next_at, 'last_error_code', 'lease_expired',
        'updated_at_ms', now, 'token', '', 'owner', '', 'lease_until_ms', 0)
      redis.call('ZREM', KEYS[1], id)
      redis.call('ZADD', ARGV[1] .. ':ready:' .. role, next_at, id)
      redis.call('XADD', KEYS[3], '*', 'type', 'retry_scheduled', 'job_id', id, 'run_id', f[6], 'attempt', k,
        'error_class', 'retryable', 'error_code', 'lease_expired', 'by', 'reaper', 'token_digest', token_digest,
        'delay_ms', delay, 'next_run_at_ms', next_at, 'state', 'pending', 'ts_ms', now)
      table.insert(out, {id, 'retry'})
    end
  end
end
return out
