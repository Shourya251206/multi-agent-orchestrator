# Gate 4 summary — heldout (recomputed from raw/ by scripts/summarize_eval.py)

| Metric | baseline_no_retry | reliable |
|---|---|---|
| workflow_success_all | 2/12 | 10/12 |
| workflow_success_recoverable_scenarios | 2/10 | 10/10 |
| workflow_success_permanent_scenarios | 0/2 | 0/2 |
| recoverable_fault_recovery | 0/8 | 16/16 |
| permanent_faults_terminal_as_expected | 2/2 | 2/2 |
| planned_faults | 26 | 26 |
| observed_faults | 10 | 18 |
| untriggered_planned_faults | 16 | 8 |
| lost_registered_jobs | 0 | 0 |
| stuck_jobs | 0 | 0 |
| runs_not_terminal | 0 | 0 |
| duplicate_authoritative_commits | 0 | 0 |
| remote_executions | 28 | 64 |
| remote_duplicate_executions | 0 | 15 |
| attempts | 28 | 65 |
| retries | 0 | 16 |
| stale_rejections | 0 | 0 |
| audits_ok | 12/12 | 12/12 |
| time_to_recovery_ms | `{"n": 0, "min": null, "median": null, "max": null, "excluded_nonrecovered": 8}` | `{"n": 16, "min": 214, "median": 262.0, "max": 5314, "excluded_nonrecovered": 0}` |
| run_duration_ms | `{"n": 12, "median": 667.0, "min": 583, "max": 2688}` | `{"n": 12, "median": 853.5, "min": 594, "max": 6413}` |
| error_taxonomy | `{"agent_rejected": 2, "agent_failed": 7, "timeout": 1}` | `{"agent_rejected": 2, "agent_failed": 13, "timeout": 2, "lease_expired": 1}` |
| recoverable_faults_by_action | `{"transient_error": 7, "hang": 1}` | `{"transient_error": 13, "hang": 2, "barrier": 1}` |
| recovered_by_action | `{}` | `{"transient_error": 13, "hang": 2, "barrier": 1}` |

## Per scenario

| scenario | task | arm | run | observed faults (action:recovered) | attempts | remote dup | audit |
|---|---|---|---|---|---|---|---|
| p01 | eval-001 | baseline_no_retry | failed (job_failed:ev-p01:coder:0:permanent:agent_rejected) | permanent_error->permanent:agent_rejected | 3 | 0 | ok |
| p01 | eval-001 | reliable | failed (job_failed:ev-p01:coder:0:permanent:agent_rejected) | permanent_error->permanent:agent_rejected | 3 | 0 | ok |
| p02 | eval-004 | baseline_no_retry | failed (job_failed:ev-p02:researcher:0:permanent:agent_rejected) | permanent_error->permanent:agent_rejected | 2 | 0 | ok |
| p02 | eval-004 | reliable | failed (job_failed:ev-p02:researcher:0:permanent:agent_rejected) | permanent_error->permanent:agent_rejected | 2 | 0 | ok |
| s01 | eval-001 | baseline_no_retry | failed (job_failed:ev-s01:coder:0:exhausted:agent_failed) | transient_error:N | 3 | 0 | ok |
| s01 | eval-001 | reliable | succeeded (accepted_at_revision:0) | transient_error:Y | 5 | 1 | ok |
| s02 | eval-002 | baseline_no_retry | failed (job_failed:ev-s02:planner:0:exhausted:timeout) | hang:N | 1 | 0 | ok |
| s02 | eval-002 | reliable | succeeded (accepted_at_revision:0) | hang:Y, hang:Y, transient_error:Y | 7 | 3 | ok |
| s03 | eval-003 | baseline_no_retry | failed (job_failed:ev-s03:researcher:0:exhausted:agent_failed) | transient_error:N | 2 | 0 | ok |
| s03 | eval-003 | reliable | succeeded (accepted_at_revision:1) | transient_error:Y, barrier:Y, transient_error:Y | 9 | 2 | ok |
| s04 | eval-004 | baseline_no_retry | failed (job_failed:ev-s04:planner:0:exhausted:agent_failed) | transient_error:N | 1 | 0 | ok |
| s04 | eval-004 | reliable | succeeded (accepted_at_revision:0) | transient_error:Y, transient_error:Y, transient_error:Y | 7 | 3 | ok |
| s05 | eval-005 | baseline_no_retry | failed (job_failed:ev-s05:researcher:0:exhausted:agent_failed) | transient_error:N | 2 | 0 | ok |
| s05 | eval-005 | reliable | succeeded (accepted_at_revision:0) | transient_error:Y, transient_error:Y | 6 | 2 | ok |
| s06 | eval-006 | baseline_no_retry | failed (job_failed:ev-s06:researcher:0:exhausted:agent_failed) | transient_error:N | 2 | 0 | ok |
| s06 | eval-006 | reliable | succeeded (accepted_at_revision:1) | transient_error:Y, transient_error:Y | 8 | 2 | ok |
| s07 | eval-007 | baseline_no_retry | failed (job_failed:ev-s07:coder:0:exhausted:agent_failed) | transient_error:N | 3 | 0 | ok |
| s07 | eval-007 | reliable | succeeded (accepted_at_revision:0) | transient_error:Y | 5 | 1 | ok |
| s08 | eval-008 | baseline_no_retry | failed (job_failed:ev-s08:planner:0:exhausted:agent_failed) | transient_error:N | 1 | 0 | ok |
| s08 | eval-008 | reliable | succeeded (accepted_at_revision:0) | transient_error:Y | 5 | 1 | ok |
| s09 | eval-009 | baseline_no_retry | succeeded (accepted_at_revision:0) | - | 4 | 0 | ok |
| s09 | eval-009 | reliable | succeeded (accepted_at_revision:0) | - | 4 | 0 | ok |
| s10 | eval-010 | baseline_no_retry | succeeded (accepted_at_revision:0) | - | 4 | 0 | ok |
| s10 | eval-010 | reliable | succeeded (accepted_at_revision:0) | - | 4 | 0 | ok |

Oracle negative controls: PASS

Scripted backend; no-retry ablation vs reliable config; small synthetic sample, correlated runs on one host: descriptive only, not production reliability or LLM quality evidence.
