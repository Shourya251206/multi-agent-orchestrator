# Gate 2 — four-agent workflow with real A2A/MCP

Executed 2026-12-14 (UTC). Real processes: redis-server, MCP server, 4 agent services,
coordinator/reaper, 1–2 workers per test (each its own OS process, own Redis namespace).
Backend: **ScriptedBackend** (deterministic, labelled `backend: scripted` in every planner/coder artifact).

| Check | Result | Evidence |
|---|---|---|
| Clean run dev-001: every role executed by its own A2A service process (4 PIDs), A2A task ids ≠ job ids, Researcher/Verifier MCP calls over HTTP (initialize 2025-11-25), artifact equals independent expected table, each successor registered once | PASS | `test_clean_pipeline_all_roles_via_a2a_and_mcp/` (timeline, worker/agent traces, snapshot, audit) |
| Two concurrent submissions, 2 workers, both succeed, both workers committed work | PASS | `test_two_concurrent_submissions/` |
| Verifier rejection (completed job, accepted=false) → coder:1 (deps include verifier:0) → verifier:1 accepted | PASS | `test_verifier_rejection_then_revision_accepted/` |
| Revision cap: 3 candidates (rev 0..2) all rejected → run failed `revision_cap:2`, no coder:3 even after extra reconcile passes | PASS | `test_revision_cap_terminates_run/` |
| Malformed agent result (injected) → `permanent:malformed_result` on attempt 1, run failed, no retry | PASS | `test_permanent_invalid_result_fails_without_retry/` |
| Agent rejects input (injected permanent) → `permanent:agent_rejected`, attempt 1 | PASS | `test_agent_rejects_permanent_input/` |
| Duplicate submission same input → `exists`, no new actions; same run id different input → rejected; one `run_created` | PASS | `test_duplicate_submission/` |
| Coordinator restart: worker commits planner:0, stops at barrier before successor registration, SIGKILL (rc −9); nothing advances without reconciler; restarted coordinator registers researcher:0 exactly once; run succeeds | PASS | `test_coordinator_restart_recovers_commit_before_successor/` (`processes.json` rc −9) |
| Independent audit after every e2e test (states/indexes/events/runs) | PASS | `*/audit.json` |
| Docker Compose: redis + mcp + 4 agents + coordinator + 2 worker replicas; CLI submit dev-001 & dev-002; both succeed (dev-002 at revision 1); audit OK; AOF enabled | PASS | `compose/`, `compose_e2e.log` |

Test counts (whole suite at this gate): **36 passed, 0 failed, 0 skipped** (`pytest_all.log`; 12 unit, 16 integration, 8 e2e).

GeminiBackend: implemented (lazy import, refuses without key + model + positive call cap; unit-tested refusal).
**LIVE GEMINI NOT RUN** — no credentials/budget authorised.

Limitations: workers and coordinator have no Compose healthcheck (they are long-running loops; liveness is
visible through progress); runs are short synthetic fixtures; DAG is sequential; no auth/TLS between services.
