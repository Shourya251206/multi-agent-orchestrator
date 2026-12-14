-- claim: atomically move ONE due pending job of a role to running under a fresh attempt token.
-- KEYS[1]=ready zset (role) KEYS[2]=running zset KEYS[3]=event stream
-- ARGV[1]=key prefix ARGV[2]=worker_id ARGV[3]=token (unpredictable, per attempt) ARGV[4]=lease_ms ARGV[5]=scan limit
-- Returns false, or {job_id, attempt, token, lease_until_ms, now_ms, payload, run_id, role}
-- Due means ready score (= next_run_at_ms) <= Redis TIME. Ties are ordered by member (lexicographic).
local lease_ms = tonumber(ARGV[4])
local limit = tonumber(ARGV[5])
if not lease_ms or lease_ms < 0 or not limit or limit < 1 or ARGV[3] == '' then
  return redis.error_reply('invalid claim args')
end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local cands = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, limit)
for _, id in ipairs(cands) do
  local jk = ARGV[1] .. ':job:' .. id
  local f = redis.call('HMGET', jk, 'state', 'next_run_at_ms', 'attempt_count', 'max_attempts', 'payload', 'run_id', 'role')
  local state, due, attempts, maxa = f[1], tonumber(f[2]), tonumber(f[3]), tonumber(f[4])
  if state ~= 'pending' then
    -- index entry disagrees with the authoritative hash (which is in another state): drop the index entry only
    redis.call('ZREM', KEYS[1], id)
    redis.call('XADD', KEYS[3], '*', 'type', 'anomaly', 'job_id', id, 'detail', 'ready_index_inconsistent',
      'state', tostring(state), 'ts_ms', now)
  elseif not due or due > now then
    redis.call('ZADD', KEYS[1], due or now, id) -- stale score: re-index at the authoritative due time
  elseif attempts >= maxa then
    -- should be unreachable (retry_or_fail/reap terminalise at max); never leave it pending without an index
    redis.call('HSET', jk, 'state', 'failed', 'failure_reason', 'exhausted:inconsistent', 'failed_at_ms', now, 'updated_at_ms', now)
    redis.call('ZREM', KEYS[1], id)
    redis.call('ZADD', ARGV[1] .. ':failed', now, id)
    redis.call('XADD', KEYS[3], '*', 'type', 'failed', 'job_id', id, 'run_id', f[6], 'attempt', attempts,
      'reason', 'exhausted:inconsistent', 'state', 'failed', 'ts_ms', now)
  else
    local attempt = attempts + 1
    local lease_until = now + lease_ms
    redis.call('HSET', jk, 'state', 'running', 'attempt_count', attempt, 'token', ARGV[3], 'owner', ARGV[2],
      'lease_until_ms', lease_until, 'claimed_at_ms', now, 'updated_at_ms', now)
    redis.call('ZREM', KEYS[1], id)
    redis.call('ZADD', KEYS[2], lease_until, id)
    redis.call('XADD', KEYS[3], '*', 'type', 'claimed', 'job_id', id, 'run_id', f[6], 'attempt', attempt,
      'owner', ARGV[2], 'token_digest', string.sub(redis.sha1hex(ARGV[3]), 1, 12), 'lease_until_ms', lease_until,
      'state', 'running', 'ts_ms', now)
    return {id, attempt, ARGV[3], lease_until, now, f[5], f[6], f[7]}
  end
end
return false
