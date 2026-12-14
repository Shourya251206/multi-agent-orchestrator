"""Recompute Gate 4 metrics from RAW evidence only (results/gate4/<label>/raw/<arm>/<scenario>/*).

  python scripts/summarize_eval.py results/gate4/heldout

Writes summary.json, per_case.json and summary.md next to raw/. Also runs the independent auditor on every
snapshot and audit negative controls on one snapshot (must fail).
"""

from __future__ import annotations

import copy
import json
import statistics
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from orchestrator.audit import audit  # noqa: E402

RECOVERABLE = {"transient_error", "hang", "barrier"}
PERMANENT = {"permanent_error", "malformed_result"}


def jl(p: Path) -> list[dict]:
    return [json.loads(x) for x in p.read_text().splitlines() if x.strip()] if p.exists() else []


def case_metrics(d: Path) -> dict:
    snap = json.loads((d / "snapshot.json").read_text())
    meta = json.loads((d / "run_meta.json").read_text())
    plan = json.loads((d / "fault_plan.json").read_text())
    obs = jl(d / "fault_observed.jsonl")
    agent = jl(d / "agent_traces.jsonl")
    run_id = meta["run_id"]
    run = snap["runs"].get(run_id, {})
    jobs = snap["jobs"]
    ev = snap["events"]
    rep = audit(snap)
    commits = Counter(e["job_id"] for e in ev if e["type"] == "committed")
    commit_ts = {e["job_id"]: int(e["ts_ms"]) for e in ev if e["type"] == "committed"}
    registered = {e["job_id"] for e in ev if e["type"] == "registered"}
    remote = Counter(t["job_id"] for t in agent if t.get("job_id"))
    planned = {k: v["action"] for k, v in plan["entries"].items()}
    observed_keys = {f"{o['job_id']}|{o['attempt']}|{o['boundary']}": o for o in obs}
    rec_faults = []
    for k, o in observed_keys.items():
        if o["action"] in RECOVERABLE:
            j = jobs.get(o["job_id"], {})
            ok = j.get("state") == "completed"
            rec_faults.append({"fault": k, "action": o["action"], "job_final_state": j.get("state"), "recovered": ok,
                               "time_to_recovery_ms": (commit_ts[o["job_id"]] - int(o["ts_unix_ms"])) if ok else None})
    perm_faults = [{"fault": k, "action": o["action"], "job_final_state": jobs.get(o["job_id"], {}).get("state"),
                    "failure_reason": jobs.get(o["job_id"], {}).get("failure_reason")}
                   for k, o in observed_keys.items() if o["action"] in PERMANENT]
    taxonomy = Counter(e.get("error_code") for e in ev if e["type"] in ("retry_scheduled", "failed"))
    created = next((int(e["ts_ms"]) for e in ev if e["type"] == "run_created"), None)
    finished = next((int(e["ts_ms"]) for e in ev if e["type"] == "run_finished"), None)
    return {
        "arm": meta["arm"], "scenario": meta["scenario"], "kind": meta["kind"], "task_id": meta["task_id"], "seed": meta["seed"],
        "run_status": run.get("status", "missing"), "run_reason": run.get("reason"),
        "planned_faults": len(planned), "observed_faults": len(observed_keys),
        "untriggered_planned_faults": sorted(set(planned) - set(observed_keys)),
        "recoverable_faults": rec_faults, "permanent_faults": perm_faults,
        "jobs_registered": len(registered), "lost_registered_jobs": sorted(registered - set(jobs)),
        "stuck_jobs": sorted(j for j, v in jobs.items() if v["state"] in ("pending", "running")),
        "duplicate_authoritative_commits": sum(max(0, c - 1) for c in commits.values()),
        "remote_executions": sum(remote.values()),
        "remote_duplicate_executions": sum(c - 1 for c in remote.values() if c > 1),  # incl. legitimate retries
        "retries": sum(int(v.get("attempt_count", 0)) - 1 for v in jobs.values() if int(v.get("attempt_count", 0)) > 0),
        "attempts": sum(int(v.get("attempt_count", 0)) for v in jobs.values()),
        "stale_rejections": sum(1 for e in ev if e["type"] == "commit_rejected"),
        "run_duration_ms": (finished - created) if created and finished else None,
        "error_taxonomy": dict(taxonomy), "audit_ok": rep["ok"], "audit_violations": rep["violations"],
    }


def frac(n: int, d: int) -> str:
    return f"{n}/{d}" if d else "N/A (0 denominator)"


def summarize_arm(rows: list[dict]) -> dict:
    rec = [r for r in rows if r["kind"] == "recoverable"]
    perm = [r for r in rows if r["kind"] == "permanent"]
    faults = [f for r in rows for f in r["recoverable_faults"]]
    ttr = [f["time_to_recovery_ms"] for f in faults if f["recovered"]]
    durs = [r["run_duration_ms"] for r in rows if r["run_duration_ms"] is not None]
    return {
        "submitted_workflows": len(rows),
        "workflow_success_all": frac(sum(r["run_status"] == "succeeded" for r in rows), len(rows)),
        "workflow_success_recoverable_scenarios": frac(sum(r["run_status"] == "succeeded" for r in rec), len(rec)),
        "workflow_success_permanent_scenarios": frac(sum(r["run_status"] == "succeeded" for r in perm), len(perm)),
        "recoverable_fault_recovery": frac(sum(f["recovered"] for f in faults), len(faults)),
        "recoverable_faults_by_action": dict(Counter(f["action"] for f in faults)),
        "recovered_by_action": dict(Counter(f["action"] for f in faults if f["recovered"])),
        "permanent_faults_terminal_as_expected": frac(
            sum(1 for r in rows for f in r["permanent_faults"] if (f["failure_reason"] or "").startswith("permanent:")),
            sum(len(r["permanent_faults"]) for r in rows)),
        "planned_faults": sum(r["planned_faults"] for r in rows),
        "observed_faults": sum(r["observed_faults"] for r in rows),
        "untriggered_planned_faults": sum(len(r["untriggered_planned_faults"]) for r in rows),
        "lost_registered_jobs": sum(len(r["lost_registered_jobs"]) for r in rows),
        "stuck_jobs": sum(len(r["stuck_jobs"]) for r in rows),
        "runs_not_terminal": sum(r["run_status"] not in ("succeeded", "failed") for r in rows),
        "duplicate_authoritative_commits": sum(r["duplicate_authoritative_commits"] for r in rows),
        "remote_executions": sum(r["remote_executions"] for r in rows),
        "remote_duplicate_executions": sum(r["remote_duplicate_executions"] for r in rows),
        "attempts": sum(r["attempts"] for r in rows),
        "retries": sum(r["retries"] for r in rows),
        "stale_rejections": sum(r["stale_rejections"] for r in rows),
        "time_to_recovery_ms": {"n": len(ttr), "min": min(ttr, default=None), "median": statistics.median(ttr) if ttr else None,
                                "max": max(ttr, default=None), "excluded_nonrecovered": len(faults) - len(ttr)},
        "run_duration_ms": {"n": len(durs), "median": statistics.median(durs) if durs else None,
                            "min": min(durs, default=None), "max": max(durs, default=None)},
        "error_taxonomy": dict(sum((Counter(r["error_taxonomy"]) for r in rows), Counter())),
        "audits_ok": frac(sum(r["audit_ok"] for r in rows), len(rows)),
    }


def negative_controls(snap: dict) -> dict:
    jid = next(j for j, v in snap["jobs"].items() if v["state"] == "completed")
    out = {}
    s = copy.deepcopy(snap)
    e = next(x for x in s["events"] if x["type"] == "committed" and x["job_id"] == jid)
    s["events"].append(dict(e))
    out["duplicate_commit"] = audit(s)["ok"]
    s = copy.deepcopy(snap)
    del s["jobs"][jid]
    out["missing_job"] = audit(s)["ok"]
    s = copy.deepcopy(snap)
    next(x for x in s["events"] if x["type"] == "committed" and x["job_id"] == jid)["token_digest"] = "0" * 12
    out["stale_commit"] = audit(s)["ok"]
    return {"audit_ok_on_mutated_copies (must all be false)": out, "pass": not any(out.values())}


def main() -> int:
    root = Path(sys.argv[1])
    rows = [case_metrics(d) for d in sorted((root / "raw").glob("*/*")) if (d / "snapshot.json").exists()]
    arms = sorted({r["arm"] for r in rows})
    summary = {a: summarize_arm([r for r in rows if r["arm"] == a]) for a in arms}
    any_snap = next((root / "raw").glob("reliable/s*/snapshot.json"), None) or next((root / "raw").glob("*/*/snapshot.json"))
    summary["_oracle_negative_controls"] = negative_controls(json.loads(any_snap.read_text()))
    summary["_note"] = ("Scripted backend; no-retry ablation vs reliable config; small synthetic sample, correlated runs on "
                        "one host: descriptive only, not production reliability or LLM quality evidence.")
    (root / "per_case.json").write_text(json.dumps(rows, indent=1))
    (root / "summary.json").write_text(json.dumps(summary, indent=1))
    keys = ["workflow_success_all", "workflow_success_recoverable_scenarios", "workflow_success_permanent_scenarios",
            "recoverable_fault_recovery", "permanent_faults_terminal_as_expected", "planned_faults", "observed_faults",
            "untriggered_planned_faults", "lost_registered_jobs", "stuck_jobs", "runs_not_terminal",
            "duplicate_authoritative_commits", "remote_executions", "remote_duplicate_executions", "attempts", "retries",
            "stale_rejections", "audits_ok"]
    md = [f"# Gate 4 summary — {root.name} (recomputed from raw/ by scripts/summarize_eval.py)", "",
          "| Metric | " + " | ".join(arms) + " |", "|---|" + "---|" * len(arms)]
    for k in keys:
        md.append(f"| {k} | " + " | ".join(str(summary[a][k]) for a in arms) + " |")
    for k in ("time_to_recovery_ms", "run_duration_ms", "error_taxonomy", "recoverable_faults_by_action", "recovered_by_action"):
        md.append(f"| {k} | " + " | ".join(f"`{json.dumps(summary[a][k])}`" for a in arms) + " |")
    md += ["", "## Per scenario", "", "| scenario | task | arm | run | observed faults (action:recovered) | attempts | remote dup | audit |",
           "|---|---|---|---|---|---|---|---|"]
    for r in sorted(rows, key=lambda r: (r["scenario"], r["arm"])):
        f = ", ".join(f"{x['action']}:{'Y' if x['recovered'] else 'N'}" for x in r["recoverable_faults"])
        f += ", ".join(f"{x['action']}->{x['failure_reason']}" for x in r["permanent_faults"])
        md.append(f"| {r['scenario']} | {r['task_id']} | {r['arm']} | {r['run_status']} ({r['run_reason']}) | {f or '-'} | "
                  f"{r['attempts']} | {r['remote_duplicate_executions']} | {'ok' if r['audit_ok'] else 'VIOLATIONS'} |")
    md += ["", f"Oracle negative controls: {'PASS' if summary['_oracle_negative_controls']['pass'] else 'FAIL'}", "",
           summary["_note"]]
    (root / "summary.md").write_text("\n".join(md) + "\n")
    print("\n".join(md[:len(keys) + 9]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
