# Testing

All counts below are from the clean-checkout run (`results/gate5/clean_checkout/junit.xml`, fresh clone, new venv,
prior results deleted): **63 tests collected, 63 passed, 0 failed, 0 skipped, 0 errors** (46.9 s).

| Layer | Tests | What is real | Files |
|---|---|---|---|
| Unit | 14 | pure Python: config guards, fault-plan determinism, schemas, rubric checks, scripted backend, Gemini refusal, verdict consistency | `tests/unit/` |
| Integration | 27 (17 queue + 10 A2A protocol) | a real `redis-server` child process per session; a real uvicorn HTTP server for malformed-A2A cases | `tests/integration/` |
| End-to-end | 22 (8 workflow + 14 fault) | real processes: redis-server, MCP server, 4 agent services, coordinator, workers; real SIGKILLs | `tests/e2e/` |

No fakeredis, no mocked transports for integration evidence. Unit tests import MCP tool functions directly; the
integration/e2e paths always go over HTTP.

## Commands

```bash
.venv/bin/python -m pytest tests -q                  # everything (needs redis-server on PATH, ports 6390/8101-8110 free)
.venv/bin/python -m pytest tests/unit -q             # fast, no services
.venv/bin/python -m pytest tests/integration -q      # real Redis
.venv/bin/python -m pytest tests/e2e -q              # real processes, evidence -> results/gate2|gate3/<test>/
.venv/bin/python scripts/mutation_check.py           # weakened queue must FAIL targeted tests, restored must PASS
.venv/bin/python scripts/run_fault_matrix.py         # cases 1-18 -> results/gate3/fault_matrix.md
.venv/bin/python scripts/run_eval.py --label <new>   # Gate 4 evaluation (refuses to overwrite an existing label)
.venv/bin/python scripts/summarize_eval.py results/gate4/<label>
scripts/clean_verify.sh                               # fresh clone + new venv + all of the above + Compose
```

## Oracles and negative controls

* **Independent auditor** (`orchestrator/audit.py`) re-derives per-job histories from the event stream and checks them
  against final hashes and indexes; it does not import the queue code. Used after every integration/e2e test.
* **Mutation controls** (Gate 1): stripping the token check, the lease check, or replacing the atomic claim with a racy
  check-then-set makes the targeted real-Redis tests fail (3/3 killed, re-run in the clean checkout).
* **Audit negative controls** (Gate 3 case 17, Gate 4 summariser): duplicate commit event, missing job record, stale-token
  commit, inconsistent index, success without an accepted verdict, pending job after terminal run, never-registered
  expected id — each must make the audit fail (8/8 and 3/3).
* **Independent expected output**: e2e tests compute the expected delay table with their own loop, separate from both the
  scripted coder and the MCP rubric.

## Timing tolerances
Retry-delay assertions use Redis TIME from the scripts plus a 250 ms tolerance (claims are polled every 5–50 ms).
The e2e suite uses `configs/test.toml` (RPC 600 ms, lease 1500 ms) — intentionally short, not comparable to
`default.toml`. Gate 4 used `default.toml`.

## Known flake history
Gate 3 first run: `test_two_os_processes_race_every_job_claimed_once` failed its harness assertion "both processes claimed
something" (one process finished 200 jobs before the other started). Fixed with a shared start event and 1000 jobs;
the original failing run is kept in `results/gate3/history/`.
