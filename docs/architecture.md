# Architecture and process boundaries

```
                        ┌──────────────────────────── host / private network ────────────────────────────┐
 mao submit (CLI) ─────>│ Coordinator process  (orchestrator.coordinator)                                 │
                        │   reconcile loop (500 ms): durable run -> deterministic successors (idempotent)  │
                        │   reaper loop (100 ms):    expired leases -> delayed retry / terminal failure    │
                        │              │ Lua scripts (atomic)                                              │
                        │              v                                                                   │
                        │   Redis 7 (single instance, AOF everysec, noeviction)                            │
                        │     mao:<ns>:job:<id>  ready:<role>  running  failed  run:<id>  events (stream)  │
                        │              ^ claim / complete / retry_or_fail (Lua, fenced)                    │
                        │ Worker processes x2 (orchestrator.worker) — transport glue, NOT an agent         │
                        │    │ A2A JSON-RPC SendMessage (a2a-sdk ClientFactory, non-streaming)             │
                        │    ├─> Planner service    :8101  AgentCard + JSON-RPC, InMemoryTaskStore         │
                        │    ├─> Researcher service :8102 ─┐                                               │
                        │    ├─> Coder service      :8103  │ MCP Streamable HTTP (official client)         │
                        │    └─> Verifier service   :8104 ─┴─> MCP tool server :8110 (read-only fixtures)  │
                        └──────────────────────────────────────────────────────────────────────────────────┘
```

## Processes (each its own OS process / container)

| Process | Module | Owns | Never does |
|---|---|---|---|
| redis-server | – | authoritative job/run state, indexes, event stream | – |
| Coordinator | `orchestrator.coordinator` | run reconciliation, successor registration, run status, reaper | call agents |
| Worker (×N) | `orchestrator.worker` | claim → A2A call → validate → fenced commit → fast-path reconcile | reason about the task |
| Planner/Researcher/Coder/Verifier | `orchestrator.agents.<role>` | role logic behind an A2A endpoint; local A2A task store (protocol bookkeeping only) | touch Redis |
| MCP tool server | `orchestrator.protocols.tools_server` | `search_reference`, `get_reference`, `check_artifact` over fixtures | network, writes, code execution |

## Identity and correlation

* Logical job id (Redis): `<run_id>:<role>:<revision>` — deterministic, immutable payload hash checked on registration.
* Attempt: `attempt_count` (fencing generation) + random 128-bit token per claim (only a 12-hex SHA-1 digest
  appears in events).
* A2A ids: `a2a_message_id` (worker-generated), `a2a_task_id`, `a2a_context_id` (agent SDK-generated) — recorded in
  worker traces (`remote_ok`) and agent traces; never used as the job identity. An agent restart loses its local
  A2A task store; recovery is by logical job id + fresh attempt.
* Remote A2A task completion ≠ Redis commit: a completed A2A task whose commit is rejected (stale/expired) is discarded.

## Workflow DAG (sequential MVP)

`planner:0 → researcher:0 → coder:0 → verifier:0`, and if `verifier:r` is a completed job with `accepted=false` and
`r < max_revisions (2)`: `coder:r+1 (deps: planner:0, researcher:0, verifier:r) → verifier:r+1`. A run succeeds only
on a committed verifier result with `accepted=true`; any failed job fails the run; rejection at revision 2 fails the
run with `revision_cap:2`. Successors are registered only after all dependencies committed (checked inside the
register script), so cycles and dangling dependencies cannot be registered.

## Crash windows and who repairs them

| Window | Repair |
|---|---|
| Worker dies after claim / during remote call / after remote reply | lease expires → reaper → retry (or failed at max attempts) |
| Worker dies after commit, before successor registration | coordinator reconcile loop (also on restart) re-derives successors from committed results; create-if-absent |
| Commit reply lost | worker replays the identical commit → `already_completed` |
| Coordinator dies | stateless; restart scan of all running runs |
| Agent process dies | worker gets `connection` error → retry with backoff; card cache dropped and re-fetched |
| Redis dies | workers/coordinator fail closed and reconnect with bounded backoff; state from AOF on restart |
