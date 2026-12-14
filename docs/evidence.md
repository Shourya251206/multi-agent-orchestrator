# Evidence index

Every log produced by `scripts/run_logged.sh` starts with the command, UTC start time and git SHA and ends with the
UTC end time and exit code.

| Gate | Summary | Key raw evidence |
|---|---|---|
| 0 | `results/gate0/SUMMARY.md` | `smoke_report.json` (versions, cards, A2A traces, MCP bounds, Redis config), `smoke_local.log`, `compose_smoke.json`, `agent_traces/` |
| 1 | `results/gate1/SUMMARY.md` | `pytest_unit_integration.log` (incl. `OBSERVED_BACKOFF`), `mutation_check.{json,log}` |
| 2 | `results/gate2/SUMMARY.md` | per test: `snapshot.json`, `timeline.jsonl`, `audit.json`, `worker_traces.jsonl`, `agent_traces.jsonl`, `processes.json`; `compose/`; `pytest_all.log` |
| 3 | `results/gate3/SUMMARY.md` | `fault_matrix.{md,json}`, `fault_matrix_junit.xml`, `history/run1_*` (first, failing run), per-case dirs with `fault_plan.json`, `fault_observed.jsonl`, `recovery.json`, `redis_restart.json`, `negative_controls.json` |
| 4 | `results/gate4/SUMMARY.md` | `heldout/manifest.json` (git SHA, definition hash, config, planned faults), `heldout/raw/<arm>/<scenario>/*`, `heldout/{summary.md,summary.json,per_case.json}`, `dev_dryrun/` (not a result) |
| 5 | this file, `docs/audit.md` | `clean_checkout/` (junit.xml, logs, compose), `wire/` (real HTTP bodies), `capture_wire.log` |

Timestamps: `ts_ms` in Redis events = Redis TIME (host clock); `ts_unix_ms` in traces = host clock (same host).
Durations inside processes use monotonic clocks.
