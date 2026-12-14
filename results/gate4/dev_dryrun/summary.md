# Gate 4 summary — dev_dryrun (recomputed from raw/ by scripts/summarize_eval.py)

| Metric | baseline_no_retry | reliable |
|---|---|---|
| workflow_success_all | 0/3 | 2/3 |
| workflow_success_recoverable_scenarios | 0/2 | 2/2 |
| workflow_success_permanent_scenarios | 0/1 | 0/1 |
| recoverable_fault_recovery | 0/2 | 6/6 |
| permanent_faults_terminal_as_expected | 1/1 | 1/1 |
| planned_faults | 12 | 12 |
| observed_faults | 3 | 7 |
| untriggered_planned_faults | 9 | 5 |
| lost_registered_jobs | 0 | 0 |
| stuck_jobs | 0 | 0 |
| runs_not_terminal | 0 | 0 |
| duplicate_authoritative_commits | 0 | 0 |
| remote_executions | 6 | 18 |
| remote_duplicate_executions | 0 | 5 |
| attempts | 6 | 19 |
| retries | 0 | 6 |
| stale_rejections | 0 | 0 |
| audits_ok | 3/3 | 3/3 |
| time_to_recovery_ms | `{"n": 0, "min": null, "median": null, "max": null, "excluded_nonrecovered": 2}` | `{"n": 6, "min": 218, "median": 322.5, "max": 5330, "excluded_nonrecovered": 0}` |
| run_duration_ms | `{"n": 3, "median": 677, "min": 675, "max": 683}` | `{"n": 3, "median": 3341, "min": 676, "max": 6503}` |
| error_taxonomy | `{"agent_failed": 2, "agent_rejected": 1}` | `{"agent_failed": 4, "lease_expired": 1, "timeout": 1, "agent_rejected": 1}` |
| recoverable_faults_by_action | `{"transient_error": 2}` | `{"transient_error": 4, "barrier": 1, "hang": 1}` |
| recovered_by_action | `{}` | `{"transient_error": 4, "barrier": 1, "hang": 1}` |

## Per scenario

| scenario | task | arm | run | observed faults (action:recovered) | attempts | remote dup | audit |
|---|---|---|---|---|---|---|---|
| d01 | dev-001 | baseline_no_retry | failed (job_failed:evdev-d01:researcher:0:exhausted:agent_failed) | transient_error:N | 2 | 0 | ok |
| d01 | dev-001 | reliable | succeeded (accepted_at_revision:0) | transient_error:Y, barrier:Y, transient_error:Y | 7 | 2 | ok |
| d02 | dev-002 | baseline_no_retry | failed (job_failed:evdev-d02:planner:0:exhausted:agent_failed) | transient_error:N | 1 | 0 | ok |
| d02 | dev-002 | reliable | succeeded (accepted_at_revision:1) | transient_error:Y, transient_error:Y, hang:Y | 9 | 3 | ok |
| dp1 | dev-001 | baseline_no_retry | failed (job_failed:evdev-dp1:coder:0:permanent:agent_rejected) | permanent_error->permanent:agent_rejected | 3 | 0 | ok |
| dp1 | dev-001 | reliable | failed (job_failed:evdev-dp1:coder:0:permanent:agent_rejected) | permanent_error->permanent:agent_rejected | 3 | 0 | ok |

Oracle negative controls: PASS

Scripted backend; no-retry ablation vs reliable config; small synthetic sample, correlated runs on one host: descriptive only, not production reliability or LLM quality evidence.
