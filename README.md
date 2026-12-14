# Multi-Agent Task Orchestrator (reconstruction prototype)

A small, reproducible Python prototype of a reliable multi-agent task pipeline:
**four separate A2A agent services** (Planner, Researcher, Coder, Verifier), a **Redis-backed job queue**
implemented as atomic Lua state transitions with leases and fencing tokens, an **MCP tool server** over
Streamable HTTP, a coordinator/reaper, workers, seeded fault injection, and an independent auditor.

> **Provenance.** This is a December 2026 reconstruction of a project described in an earlier dossier. The original
> code, Redis structures and evaluation results are not available; nothing here is historical evidence, and the old
> informal "50%→80%" and "12/20 recoveries" figures are neither reproduced nor supported. Every result below comes
> from the runs recorded in `results/`.

The focus is orchestration reliability, not model intelligence. Agents use a deterministic **ScriptedBackend**;
an optional `GeminiBackend` exists but was **never called** (no credentials/budget authorised).

## Architecture in one picture

```
 CLI / test ──submit──> Coordinator (reconciler + reaper) ──Lua──> Redis 7 (authoritative jobs, indexes, event stream, AOF)
                                                                    ^
 Worker x2 ──claim/complete/retry_or_fail (Lua, fenced)────────────┘
     │ A2A 1.0 JSON-RPC "SendMessage" (official a2a-sdk 1.4.1), typed DataPart, hard deadline < lease
     ├──> Planner    :8101  (own process, AgentCard at /.well-known/agent-card.json)
     ├──> Researcher :8102 ──MCP (mcp 2.3.0, Streamable HTTP, initialize 2025-11-25)──> Tool server :8110
     ├──> Coder      :8103                                                           (read-only fixtures)
     └──> Verifier   :8104 ──MCP check_artifact (deterministic rubric)──────────────────┘
```

Details: [docs/architecture.md](docs/architecture.md) · [docs/queue.md](docs/queue.md) · [docs/protocol.md](docs/protocol.md)
· [docs/testing.md](docs/testing.md) · [docs/acceptance-matrix.md](docs/acceptance-matrix.md) · [docs/evidence.md](docs/evidence.md)
· [docs/bugs.md](docs/bugs.md) · [docs/audit.md](docs/audit.md) · [docs/dependencies.md](docs/dependencies.md)

## Quick start (Linux, Python 3.12, `uv`, `redis-server`; Docker optional)

```bash
uv sync --frozen                                   # exact pinned deps from uv.lock
.venv/bin/python -m pytest tests -q                # 63 tests: unit, real-Redis integration, real-process e2e
.venv/bin/python scripts/smoke_gate0.py            # protocol smoke: 4 agent cards, A2A calls, MCP calls, Redis
.venv/bin/python scripts/mutation_check.py         # negative controls: weakened queue must fail the tests
.venv/bin/python scripts/run_fault_matrix.py       # 18-case crash/fault matrix -> results/gate3/fault_matrix.md
scripts/compose_e2e.sh gate2                        # full stack under Docker Compose (builds image offline)
scripts/clean_verify.sh                             # fresh clone + new venv + everything above
```

Run the stack by hand (local processes; ports 6390 / 8101-8104 / 8110):

```bash
redis-server --port 6390 --appendonly yes --appendfsync everysec --maxmemory-policy noeviction &
.venv/bin/python -m orchestrator.protocols.tools_server &
for r in planner researcher coder verifier; do .venv/bin/python -m orchestrator.agents.$r & done
.venv/bin/python -m orchestrator.coordinator --namespace demo &
.venv/bin/python -m orchestrator.worker --namespace demo --worker-id w1 &
.venv/bin/mao submit --namespace demo --task dev-002 --run-id demo-1
.venv/bin/mao wait   --namespace demo --run-id demo-1
.venv/bin/mao result --namespace demo --run-id demo-1     # verdict + committed artifact
.venv/bin/mao audit  --namespace demo                    # independent invariant check
```

## What the evidence shows (all executed; see `results/gate*/SUMMARY.md`)

| Gate | Outcome |
|---|---|
| 0 Protocol smoke | PASS — real cards, A2A `SendMessage` across 4 processes, MCP initialize/list/call with bounds, Redis AOF; also under Compose |
| 1 Queue correctness | PASS — 26 tests on real Redis; 20-way and 2-process claim races; fencing; observed backoff; 3/3 mutation controls killed |
| 2 Workflow | PASS — every role via A2A, Researcher/Verifier via MCP, revision loop + cap, permanent failures, coordinator restart |
| 3 Fault matrix | 18/18 PASS (after fixing 1 flaky harness assertion, history kept); real SIGKILLs; 0 duplicate commits, 0 lost jobs |
| 4 Evaluation | held-out, frozen definition: workflow success **2/12 (no-retry ablation) vs 10/12 (reliable)**; recoverable faults 0/8 vs 16/16; 0 lost/stuck/duplicate in both |
| 5 Audit + clean checkout | fresh clone: 63/63 tests, smoke, mutation controls, Compose all PASS; 5 real bugs found and fixed in total |

Not run: live Gemini (no authorisation), power-loss durability, multi-host/cluster Redis, network partitions.

## Guarantees and non-guarantees

* **At-least-once execution, at-most-one authoritative commit per logical job.** Remote agent work can run more than
  once (measured: hung or killed attempts re-execute); the fenced Lua commit admits only the current attempt's token
  before its lease deadline. Safe here only because tools are read-only and the sole effect is the Redis commit.
* **Not exactly-once.** No external side effects are protected; that would need idempotency keys or fencing honoured
  by the downstream system.
* **Single Redis instance = single point of failure.** AOF `everysec` can lose ~1 s of writes on host failure; the
  restart test is a process SIGKILL on one host, not a power-loss test.
* **No auth/TLS** between services; everything binds to loopback or a private Compose network with no published ports.

## Layout

```
src/orchestrator/   config, models, queue (+ lua/), coordinator, worker, faults, audit, cli, stack, smoke, wire
  agents/           common (A2A server scaffolding) + planner/researcher/coder/verifier services
  protocols/        a2a_client (official SDK ClientFactory), mcp_client, tools_server (MCPServer)
  backends/         scripted (default), gemini (optional, never called)
configs/            default.toml, test.toml (short timings), live.toml (unused, for Gemini)
fixtures/           catalog.json, dev/tasks.json, eval/tasks.json (held-out)
eval/               definition_v1.json (frozen before the measured run)
scripts/            smoke, mutation check, fault matrix, eval + summariser, compose e2e, clean verify, wire capture
tests/              unit/, integration/ (real redis-server), e2e/ (real processes)
results/gate0..5/   raw evidence, logs with exit codes, per-gate SUMMARY.md
```
