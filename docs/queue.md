# Redis queue: key schema, Lua contracts, state machine

Implementation: `src/orchestrator/lua/*.lua` (transitions), `src/orchestrator/queue.py` (wrapper, key names),
`src/orchestrator/audit.py` (independent checker). Single Redis instance only: scripts read job keys
that are not declared in `KEYS` (e.g. claim reads `<P>:job:<id>` for an id found in the ready set), which is
legal on standalone Redis 7 and NOT Redis-Cluster compatible. No hash-slot claims are made.

## Keys (`<P>` = `mao:<namespace>`, one namespace per test/run batch)

| Key | Type | Content |
|---|---|---|
| `<P>:job:<job_id>` | HASH | **authoritative**: id, role, run_id, payload (canonical JSON), payload_hash (sha256), deps (JSON), state, attempt_count, max_attempts, token, owner, lease_until_ms, next_run_at_ms, result, result_hash, committed_token, committed_attempt, failure_reason, last_error_code/detail, *_at_ms timestamps |
| `<P>:ready:<role>` | ZSET | pending jobs; score = next_run_at_ms |
| `<P>:running` | ZSET | running jobs; score = lease_until_ms |
| `<P>:failed` | ZSET | dead-letter index of terminally failed jobs (an index, not a fifth state) |
| `<P>:run:<run_id>` | HASH | durable run input, input_hash, policy, derived status, reason, final_job_id |
| `<P>:run:<run_id>:jobs` | SET | logical job ids of the run |
| `<P>:runs` | SET | run ids |
| `<P>:events` | STREAM | append-only transition log, written inside the same script as each transition |

Records never expire; Redis runs with `maxmemory-policy noeviction`. Test namespaces are deleted only
after evidence (snapshots) has been written.

## States and transitions

```
            register (deps committed)
                 |
                 v
   +-------> pending --claim (atomic, due, fresh token, attempt+1)--> running
   |                                                                   |   |   |
   |  retry_or_fail(retryable, attempts left)  /  reap (lease expired) |   |   | complete(token ok, now < lease)
   +-------------------------------------------------------------------+   |   v
                                                                           |  completed (terminal, immutable)
            retry_or_fail(permanent) / attempts exhausted / reap at max    v
                                                                         failed (terminal) + <P>:failed
```

## Script contracts (preconditions checked BEFORE the first write)

Time is always `redis.call('TIME')` in ms. Redis runs each script atomically with respect to other clients,
but does **not** roll back writes made before a runtime error, so every script validates arguments, key
existence and state first and only then writes; the write section uses only HSET/ZADD/ZREM/SADD/XADD on keys
of known type (assumption: a healthy single Redis with our schema; a foreign key of the wrong type would cause a
WRONGTYPE error and could leave a partial write — documented, not defended).

| Script | Preconditions | Effect | Returns |
|---|---|---|---|
| `register` | max_attempts integer ≥1; non-empty ids; 64-hex hash; job absent (else `exists` if same payload hash, `conflict` otherwise); every dep `state == completed` | job hash (pending, attempt 0, next_run_at=now), ready ZADD, run index SADD, `registered` event | `created/exists/conflict/deps_not_ready/invalid` |
| `claim` | some ready member with score ≤ now; its hash `state == pending`, `next_run_at_ms ≤ now`, `attempt_count < max_attempts` (mismatches repaired + `anomaly` event) | attempt+1 (fencing generation), new random 128-bit token, owner, `lease_until = now + lease_ms`, ready→running, `claimed` event | claim tuple or nil |
| `complete` | result ≤ 64 KiB; job exists; if completed: same committed token + same result hash ⇒ `already_completed`, else `conflict_terminal`; `state == running`; `token == current`; `now < lease_until` (strict) | completed + result + result_hash + committed_token, ZREM running, `committed` event | `committed/already_completed/conflict_terminal/not_running/stale_token/lease_expired/missing/too_large` |
| `retry_or_fail` | class ∈ {retryable, permanent}; base ≤ cap; `state == running`; token current; `now < lease_until` | permanent or `attempt_count ≥ max_attempts` ⇒ failed + failed index; else pending with `next_run_at = now + min(cap, base·2^(k-1)) + jitter` | `retry/failed/stale_token/lease_expired/not_running` |
| `reap_expired` | members of running with score ≤ now (batch-bounded, ties by member name); re-reads hash: `state == running` and `lease_until ≤ now` | same as retryable error `lease_expired` (retry with backoff, or failed at max) | list of (job_id, retry/failed) |
| `create_run` | run absent (same input hash ⇒ `exists`, else `conflict`) | run hash status running, runs SADD, `run_created` | |
| `finish_run` | status ∈ {succeeded, failed}; run currently `running` | terminal run status once | `finished/exists/conflict` |

**Lease boundary:** an attempt may commit iff `now_ms < lease_until_ms`; the reaper treats it as expired iff
`lease_until_ms ≤ now_ms`. The two predicates are exact complements, tested with `lease_ms = 0`.

**Backoff convention:** after failed attempt *k* (k = 1 for the first attempt),
`delay = min(cap_ms, base_ms · 2^(k−1)) + jitter_ms` — the cap bounds the exponential part; jitter (seeded,
0..jitter_max_ms, off by default) is added after the cap. Default 200 ms / 2000 ms ⇒ 200, 400 (then failure at
attempt 3). Observed in Redis TIME by `test_retry_schedule_exact_then_terminal` (test config 100/1000 ms ⇒
delays 100, 200; claim happened 1–3 ms after due with 5 ms polling).

## Heartbeat: deliberately omitted

MVP has **no heartbeat/renewal**. The worker's hard RPC deadline (2 s) is shorter than the lease (5 s), so a
healthy worker always finishes or gives up inside its lease; a dead or hung worker is recovered by the reaper
after ≤ lease + reaper interval. Trade-off: a legitimately slow call cannot be extended (it times out and retries
instead), and recovery latency is bounded by the lease rather than by a shorter heartbeat interval. Because
there is no renewal path, a permanently hung attempt cannot hold a job forever: it is reaped at most
`max_attempts` times and then failed (`test_reaper_exhausts_no_infinite_renewal`).

## What fencing does and does not guarantee

Fencing (token + strict lease check in `complete`) guarantees that only the current attempt can write the
authoritative result, and at most once. It does **not** stop an expired worker from continuing to execute,
and it cannot fence side effects outside Redis. Remote agent calls may therefore run more than once; this is safe
here only because tools are read-only and the only effect is the Redis commit.
