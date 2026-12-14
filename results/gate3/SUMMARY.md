# Gate 3 — crash recovery and deterministic fault injection

Executed 2026-12-14 (UTC). Matrix generated from this run's JUnit XML:
`fault_matrix.md` / `fault_matrix.json` — **18 PASS, 0 FAIL, 0 NOT RUN** (61 tests in the mapped files passed).

History (kept, not hidden): the first matrix run (`history/run1_*`) had **1 FAIL** in case 9:
`test_two_os_processes_race_every_job_claimed_once` asserted that both processes claimed *something*; under load
one spawned process finished all 200 jobs before the other started. The correctness property (every job claimed
exactly once) held; the harness was fixed to start both claimers behind a shared start event with 1000 jobs
(split observed ≈ 500/500 on 3 reruns). Mutation controls re-run after the change: 3/3 mutants still killed.

## Measured outcomes of the controlled crash cases (this run; test config: RPC 600 ms, lease 1500 ms, backoff 100/1000 ms)

| Case | What actually happened | Remote executions of affected job | Authoritative commits |
|---|---|---|---|
| 2 hung agent (2 s > 0.6 s deadline) | attempt 1 timed out (`retry_scheduled`, code `timeout`), attempt 2 committed; hung execution finished later in the agent | 2 | 1 |
| 3 transient agent error | scheduled delay 100 ms; next claim observed 104 ms after the error event (Redis TIME) | 2 | 1 |
| 4 worker SIGKILL after claim (rc −9) | reaper `retry_scheduled by=reaper code=lease_expired`; attempt 2 committed by a new worker; kill→commit 1649 ms | 1 | 1 |
| 5 worker SIGKILL after remote reply, before commit | attempt 2 re-executed remotely and committed | 2 | 1 |
| 6 worker SIGKILL after commit, before successor | (a) no reconciler running: nothing advanced until a restarted coordinator registered the successor once; (b) live reconciler registered it once | 1 | 1 |
| 7 lost commit reply (SIMULATED after real commit) | replayed commit returned `already_completed`; single commit event | 1 | 1 |
| 8 stale attempt after replacement committed | stale commit → `conflict_terminal`, result hash and committed_attempt=2 unchanged | 2 | 1 |
| 8b late result after lease expiry, before reaper | commit → `lease_expired`, job stayed running until reaper; then attempt 2 committed | 2 | 1 |
| 12 repeated timeouts (hang ×3) | exactly 3 claims, `exhausted:timeout`, in failed index, no running entry, run failed | 3 | 0 |
| 14 coder agent SIGKILL + restart (new PID) | first error classified `connection`; succeeded on attempt 3 after restart (override max_attempts=6, base 400 ms — documented) | 1 | 1 |
| 15 redis-server SIGKILL + restart on same AOF (`always` and `everysec`) | completed/pending/running states identical after restart; running job reaped → retry; audit OK | – | – |
| 16 same seed twice (separate namespaces, same run ids) | identical plan, identical observed fault set (4 faults planned = 4 observed), identical final states/attempts | – | – |
| 17 audit negative controls | 8/8 mutated snapshot copies rejected (duplicate commit, missing job, stale-token commit, inconsistent index, success without accepted verdict ×2, pending after terminal run, never-registered expected id) | – | – |

Duplicate authoritative commits across all executed cases: **0**. Lost registered jobs: **0**.

## Real bugs found in this gate (see `docs/bugs.md`)
* #3 JSON-RPC error objects / empty results from an agent escaped the gateway as `A2AError`/`ValueError` and would
  have terminated a worker process. Fixed + regression tests (`tests/integration/test_a2a_malformed.py`).
* #4 Agent-down errors were classified by substring matching. Replaced with exception-chain classification.

## Limitations
* Case 7 is a simulated reply loss (exception raised after a real commit), not a network fault.
* Case 15 is a process SIGKILL on one host. It says nothing about power loss, disk failure or fsync durability guarantees
  of the host filesystem; `everysec` can lose up to ~1 s of writes on host failure.
* Case 14 used a documented config override (6 attempts, 400 ms base) because the agent restart takes ~1–2 s; with the
  default 3 attempts the job would likely exhaust while the agent is down (not measured).
* Timings are from one shared 4-vCPU container; they are illustrations, not benchmarks.
