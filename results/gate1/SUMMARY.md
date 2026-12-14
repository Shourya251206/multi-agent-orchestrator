# Gate 1 — Redis queue and concurrency correctness

Executed 2026-12-14 (UTC), real redis-server 7.0.15 child process per test session (no fakeredis).

| Check | Result | Evidence |
|---|---|---|
| Lua register/claim/complete/retry_or_fail/reap_expired (+ run create/finish), Redis TIME for deadlines | PASS | `src/orchestrator/lua/`, `docs/queue.md` |
| Idempotent registration; conflicting payload rejected; deps must be committed | PASS | `test_register_*` |
| 20 concurrent claimers on one job → exactly one winner | PASS | `test_concurrent_claim_single_job_one_winner` |
| 2 OS processes racing over 200 jobs → each claimed exactly once, both participated | PASS | `test_two_os_processes_race_every_job_claimed_once` |
| Current-token commit; identical replay → already_completed; conflicting result → rejected, original kept | PASS | `test_complete_current_token_then_replay_and_conflict` |
| Stale token rejected after reap + new attempt (before and after the new commit) | PASS | `test_stale_token_rejected_after_reap_and_new_attempt` |
| Expired lease rejected before reaper runs; strict boundary identical for commit and reaper | PASS | `test_expired_lease_rejected_even_before_reaper_runs`, `test_lease_boundary_is_strict` |
| Observed retry delays in Redis TIME (100, 200 ms with test config), claimed 1–3 ms after due; exhaustion → failed + failed index, no running entry | PASS | `test_retry_schedule_exact_then_terminal`, `OBSERVED_BACKOFF` line in `pytest_unit_integration.log` |
| Permanent error → failed on attempt 1, no retry | PASS | `test_permanent_error_fails_first_attempt` |
| Hung attempts: reaped max_attempts times then failed (no infinite renewal; no heartbeat exists) | PASS | `test_reaper_exhausts_no_infinite_renewal` |
| Result size bound 64 KiB | PASS | `test_result_size_bound` |
| Independent audit over snapshot after each test (indexes vs hash, events vs state) | PASS | `assert_consistent` in tests |
| **Mutation negative controls**: removing token check, lease check, or atomic claim makes targeted tests FAIL; restored code PASSES | PASS (3/3 mutants killed) | `mutation_check.json`, `mutation_check.log` |

Test counts: 26 passed, 0 failed, 0 skipped (10 unit + 16 integration), `pytest_unit_integration.log`.

Real bug found: `max_attempts=0` silently became the default (see `docs/bugs.md` #2).

Limitations: single Redis instance; scripts assume our key schema (a foreign key of wrong type could cause a
partial write); retry-delay tolerance is 250 ms because claiming is polled; 2-process race is on one host.
