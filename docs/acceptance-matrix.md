# Acceptance matrix

PASS = executed and passed with evidence. FAIL = executed and failed. NOT RUN = not executed (reason given).
All PASS entries were executed on 2026-12-14 in one Linux container; the candidate has not re-run them yet.

| Requirement | Status | Evidence |
|---|---|---|
| Official SDKs (a2a-sdk 1.4.1, mcp 2.3.0) + locked dependencies | PASS | `uv.lock`, `requirements.lock`, `docs/dependencies.md`, `results/gate0/smoke_report.json#versions` |
| Four separate agent services, cross-process A2A with real AgentCards | PASS | `results/gate0/`, `results/gate2/test_clean_pipeline_*/agent_traces.jsonl` (4 PIDs) |
| Real MCP over Streamable HTTP (initialize/list/call, bounds) | PASS | `results/gate0/smoke_report.json#mcp`, `results/gate5/wire/wire-mcp.jsonl` |
| Real Redis four-state transitions in Lua with Redis TIME | PASS | `src/orchestrator/lua/`, `results/gate1/pytest_unit_integration.log` |
| Concurrent claim exclusivity | PASS | Gate 1 (20 connections; 2 OS processes × 1000 jobs) |
| Registered job idempotency / conflicting payload rejected | PASS | `test_register_idempotent_and_conflict`, `test_duplicate_submission` |
| Fencing and late completion | PASS | Gate 1 stale/expired tests; Gate 3 cases 8, 8b |
| Timeout/backoff with observed timing | PASS | `OBSERVED_BACKOFF` (100/200 ms, claimed 1–3 ms after due); Gate 3 case 3 (100 ms scheduled, 104 ms observed) |
| Bounded retries + failed index | PASS | Gate 1 exhaustion tests; Gate 3 case 12 |
| Worker death recovery (real SIGKILL) | PASS | Gate 3 cases 4, 5 (`processes.json` rc −9) |
| Post-commit coordinator restart / reconciliation | PASS | Gate 2 restart test; Gate 3 case 6 |
| Verifier revision cap | PASS | `test_revision_cap_terminates_run` |
| Fault-plan replay (same seed → same choices) | PASS | Gate 3 case 16 |
| Independent negative controls (audit + mutation) | PASS | Gate 1 `mutation_check.json` (3/3), Gate 3 case 17 (8/8), Gate 4 summariser (3/3) |
| Actual test counts | PASS | 63/63 in clean checkout (`results/gate5/clean_checkout/junit.xml`) |
| Clean-checkout reproducibility | PASS (2nd attempt) | `results/gate5/clean_checkout/`; 1st attempt exposed bug #5 (stale image) — log kept |
| Compose execution | PASS | `results/gate2/compose/`, `results/gate5/clean_checkout/compose/` |
| Redis persistence restart (same AOF, process SIGKILL) | PASS (process-level only) | Gate 3 case 15 (`always`, `everysec`); power loss NOT RUN |
| Agent service kill/restart | PASS | Gate 3 case 14 (with documented max_attempts=6 override) |
| Baseline (no-retry ablation) experiment | PASS (descriptive) | `results/gate4/heldout/summary.md` |
| Optional live Gemini | NOT RUN | no credentials or approved budget; backend refuses to start without them |
| Power-loss durability, multi-host Redis, network partitions | NOT RUN | out of scope; single host |
| Candidate personally re-ran / reviewed | NOT RUN | to be done by the candidate |
| External (non-AI) code review | NOT RUN | only same-AI self-review (`docs/audit.md`) |
