# Gate 4 — reproducible reliability evaluation (scripted backend)

Executed 2026-12-14 (UTC). Definition frozen in `eval/definition_v1.json`
(sha256 `679ecf26…70d8`) and committed in `666ce8b` **before** the held-out run; the held-out manifest records
git SHA `666ce8b`, `git_dirty_src=false`. No code, fixture or definition changes after viewing results.

* **Comparison:** no-retry ablation (`max_attempts=1`) vs reliable config (`max_attempts=3`, reaper, fencing). Same code,
  scripted backend, held-out fixtures `eval-001..010`, seeded first-attempt fault schedules, default timings
  (RPC 2 s, lease 5 s, backoff 200/2000 ms), 2 workers, one run in flight. The baseline is an ablation, not a competing system.
* **Workload:** 10 seeded recoverable scenarios + 2 permanent-fault scenarios per arm = 12 workflow runs per arm, 24 total.
* **Evidence:** raw per-run snapshots, event streams, fault plans, observed faults, agent/worker traces in `heldout/raw/`;
  `heldout/summary.{md,json}` and `per_case.json` are recomputed from raw by `scripts/summarize_eval.py`.
* A harness dry run on DEV fixtures (`dev_dryrun/`) preceded the freeze; it is not a result.

## Results (held-out, exact numerators/denominators)

| Metric | baseline (no retry) | reliable |
|---|---|---|
| Workflow success, all submitted | 2/12 | 10/12 |
| … recoverable scenarios | 2/10 | 10/10 |
| … permanent-fault scenarios (expected to fail) | 0/2 | 0/2 |
| Recoverable fault recovery (per observed fault event) | 0/8 | 16/16 |
| Permanent faults terminal as `permanent:*` | 2/2 | 2/2 |
| Planned / observed / untriggered faults | 26 / 10 / 16 | 26 / 18 / 8 |
| Lost registered jobs · stuck jobs · non-terminal runs | 0 · 0 · 0 | 0 · 0 · 0 |
| Duplicate authoritative commits | 0 | 0 |
| Remote executions (beyond one per job, incl. retries) | 28 (0) | 64 (15) |
| Attempts / retries | 28 / 0 | 65 / 16 |
| Time to recovery (ms) | n=0 (8 non-recovered excluded) | n=16, min 214, median 262, max 5314 (worker kill → lease) |
| Run duration (ms, median [min–max]) | 667 [583–2688] | 853.5 [594–6413] |
| Audits OK · oracle negative controls | 12/12 · PASS | 12/12 · PASS |

Observed fault mix, reliable arm: 13 transient errors, 2 hangs (2.5 s > 2 s deadline), 1 worker SIGKILL. The baseline
observed fewer faults (10) because each failed run stopped before later planned faults could trigger (16 untriggered).

## How to read this honestly
* The gap is largely **determined by construction**: every injected recoverable fault hits attempt 1 only, so a retrying
  queue recovers it and a non-retrying one cannot. The value of the run is that the recovery path actually executed
  across real processes (16/16 observed faults recovered) **without** lost jobs, stuck jobs or duplicate commits, and
  that permanent faults still terminated in both arms without retry storms.
* 15 extra remote executions in the reliable arm are the price of at-least-once execution (13 retries after transient
  errors are intended; hung executions kept running after the deadline). Fencing kept commits at exactly one per job.
* 24 correlated runs on one host: descriptive only. No throughput claim. Nothing here measures LLM reasoning quality.
* The old informal "50%→80%" / "12/20" claims were not used as targets and are not comparable to these numbers.

## LIVE GEMINI NOT RUN
No credentials or budget were authorised. `GeminiBackend` exists (lazy import, hard call cap, refuses to start without
`GEMINI_API_KEY`, `MAO_GEMINI_MODEL` and `MAO_GEMINI_MAX_CALLS>0`). Before any paid call: verify model ID and current
official pricing, give a cost estimate, wait for explicit approval.
