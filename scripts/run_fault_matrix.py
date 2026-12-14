"""Run the fault/crash matrix (master context section 8, cases 1-18) and write results/gate3/fault_matrix.{json,md}.

Each case maps to one or more real tests; status comes from the pytest JUnit XML of THIS run:
PASS = all mapped tests passed, FAIL = any failed/errored, NOT RUN = no mapped test executed.
"""

from __future__ import annotations

import json
import subprocess
import sys
import xml.etree.ElementTree as ET
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "results" / "gate3"
Q, W, F, M = ("tests/integration/test_queue.py", "tests/e2e/test_workflow.py", "tests/e2e/test_faults.py",
              "tests/integration/test_a2a_malformed.py")
CASES = [
    (1, "clean pipeline, all 4 roles, real A2A/MCP", [f"{W}::test_clean_pipeline_all_roles_via_a2a_and_mcp"], "real processes"),
    (2, "agent hangs > RPC deadline; retry succeeds", [f"{F}::test_c02_hung_agent_timeout_then_retry_succeeds"], "injected hang in real agent"),
    (3, "transient agent error; backoff observed; next attempt succeeds", [f"{F}::test_c03_transient_error_backoff_then_success"], "injected error in real agent"),
    (4, "worker SIGKILL after claim before remote call; reaper recovers", [f"{F}::test_c04_worker_sigkill_after_claim_reaper_recovers"], "real SIGKILL of owned worker process"),
    (5, "worker SIGKILL after remote success before commit; remote twice, one commit", [f"{F}::test_c05_worker_sigkill_after_remote_before_commit"], "real SIGKILL"),
    (6, "worker SIGKILL after commit before successor; reconciler creates successor once",
     [f"{W}::test_coordinator_restart_recovers_commit_before_successor", f"{F}::test_c06_worker_sigkill_after_commit_live_reconciler_creates_successor_once"], "real SIGKILL + coordinator (re)start"),
    (7, "lost commit reply after durable commit; replay sees existing result", [f"{F}::test_c07_lost_commit_reply_replay_sees_existing_result"], "SIMULATED reply loss (exception after real commit)"),
    (8, "stale attempt returns after replacement; fencing rejects; valid result intact",
     [f"{F}::test_c08_stale_attempt_after_replacement_is_fenced", f"{F}::test_c08b_stale_attempt_before_reaper_lease_expired", f"{Q}::test_stale_token_rejected_after_reap_and_new_attempt"], "paused real worker process"),
    (9, "two workers race to claim; one wins",
     [f"{Q}::test_concurrent_claim_single_job_one_winner", f"{Q}::test_two_os_processes_race_every_job_claimed_once"], "real Redis, 20 connections / 2 OS processes"),
    (10, "duplicate submission identical -> existing; conflicting -> rejected",
     [f"{Q}::test_register_idempotent_and_conflict", f"{W}::test_duplicate_submission"], "real"),
    (11, "permanent invalid payload / nonretryable response -> failed, no retry storm",
     [f"{W}::test_permanent_invalid_result_fails_without_retry", f"{W}::test_agent_rejects_permanent_input", f"{Q}::test_permanent_error_fails_first_attempt"], "injected"),
    (12, "repeated timeouts -> exactly max attempts, failed + dead-letter, no dangling running",
     [f"{F}::test_c12_repeated_timeouts_exhaust_to_failed", f"{Q}::test_reaper_exhausts_no_infinite_renewal"], "injected hang x3"),
    (13, "verifier rejects then accepts revision; cap terminates",
     [f"{W}::test_verifier_rejection_then_revision_accepted", f"{W}::test_revision_cap_terminates_run"], "scripted flawed revisions (fixture knob)"),
    (14, "kill/restart a real agent service; worker retries after recovery", [f"{F}::test_c14_agent_service_sigkill_and_restart"], "real SIGKILL + restart of agent process; max_attempts=6 override"),
    (15, "Redis process restart on same AOF storage",
     [f"{F}::test_c15_redis_sigkill_restart_same_aof[always]", f"{F}::test_c15_redis_sigkill_restart_same_aof[everysec]"], "real SIGKILL of owned redis-server; queue level"),
    (16, "same seed -> same normalised fault choices", [f"{F}::test_c16_same_seed_same_normalised_choices"], "two full executions"),
    (17, "independent audit negative controls fail", [f"{F}::test_c17_audit_negative_controls"], "mutated snapshot copies"),
    (18, "unauthorised tools, malformed A2A, invalid graph, bounded artifacts",
     [f"{M}::test_malformed_a2a_responses_are_classified", f"{M}::test_agent_down_is_retryable_connection_error",
      f"{M}::test_role_not_in_allowlist_is_permanent", f"{Q}::test_graph_guard_self_or_unknown_dependency_never_registers",
      f"{Q}::test_result_size_bound", "tests/unit/test_policy_and_models.py::test_agent_request_schema_bounds",
      "tests/unit/test_policy_and_models.py::test_mcp_tool_bounds"], "real HTTP fake agent + unit"),
]


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    junit = OUT / "fault_matrix_junit.xml"
    files = sorted({t.split("::")[0] for _, _, ts, _ in CASES for t in ts})
    p = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", f"--junitxml={junit}", *files],
                       cwd=ROOT, capture_output=True, text=True, timeout=1800)
    (OUT / "fault_matrix_pytest.log").write_text(p.stdout + p.stderr)
    results = {}
    for tc in ET.parse(junit).getroot().iter("testcase"):
        path = tc.get("classname").replace(".", "/") + ".py"
        node = f"{path}::{tc.get('name')}"
        bad = tc.find("failure") is not None or tc.find("error") is not None
        skip = tc.find("skipped") is not None
        results[node] = "FAIL" if bad else ("SKIP" if skip else "PASS")
    rows = []
    for cid, desc, tests, kind in CASES:
        st = []
        for t in tests:
            matches = [v for k, v in results.items() if k == t or k.startswith(t + "[")]
            st.append(("NOT RUN" if not matches else "FAIL" if "FAIL" in matches else "NOT RUN" if "SKIP" in matches else "PASS"))
        status = "FAIL" if "FAIL" in st else "NOT RUN" if "NOT RUN" in st else "PASS"
        rows.append({"case": cid, "description": desc, "status": status, "mechanism": kind,
                     "tests": dict(zip(tests, st))})
    summary = {"utc": datetime.now(UTC).isoformat(), "pytest_exit_code": p.returncode,
               "pytest_tail": p.stdout.strip().splitlines()[-1] if p.stdout.strip() else "",
               "cases": rows, "counts": {s: sum(r["status"] == s for r in rows) for s in ("PASS", "FAIL", "NOT RUN")}}
    (OUT / "fault_matrix.json").write_text(json.dumps(summary, indent=1))
    md = ["# Fault matrix (generated by scripts/run_fault_matrix.py from this run's JUnit XML)", "",
          f"Run: {summary['utc']} · pytest: `{summary['pytest_tail']}` · exit {p.returncode}", "",
          "| # | Case | Status | Mechanism | Tests |", "|---|---|---|---|---|"]
    for r in rows:
        md.append(f"| {r['case']} | {r['description']} | **{r['status']}** | {r['mechanism']} | "
                  + "<br>".join(f"`{t.split('::')[-1]}` {s}" for t, s in r["tests"].items()) + " |")
    (OUT / "fault_matrix.md").write_text("\n".join(md) + "\n")
    print(json.dumps(summary["counts"]), summary["pytest_tail"])
    return 0 if summary["counts"]["FAIL"] == 0 and p.returncode == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
