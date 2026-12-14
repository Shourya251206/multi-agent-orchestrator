"""Independent auditor. Works ONLY on an exported snapshot dict (RedisQueue.snapshot() / JSON file),
does not import the queue/transition code, and re-derives per-job histories from the event stream.

    python -m orchestrator.audit <snapshot.json> [--expected expected.json]

Exit code 0 = no violations. Negative controls mutate a COPY of a snapshot and must make this fail.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from typing import Any

STATES = {"pending", "running", "completed", "failed"}


def _role_of(job: dict[str, str]) -> str:
    return job.get("role", "?")


def audit(snap: dict[str, Any], expected_job_ids: list[str] | None = None,
          expected_runs: dict[str, dict[str, Any]] | None = None) -> dict[str, Any]:
    v: list[str] = []
    jobs: dict[str, dict[str, str]] = snap["jobs"]
    idx: dict[str, Any] = snap["indexes"]
    running = idx.get("running", {})
    failed_idx = idx.get("failed", {})
    ready = {k.split(":", 1)[1]: m for k, m in idx.items() if k.startswith("ready:")}

    # ---------------------------------------------------------------- per-job state vs indexes
    for jid, j in jobs.items():
        st = j.get("state")
        if st not in STATES:
            v.append(f"{jid}: unknown state {st!r}")
            continue
        in_ready = jid in ready.get(_role_of(j), {})
        in_running = jid in running
        in_failed = jid in failed_idx
        if st == "pending":
            if not in_ready:
                v.append(f"{jid}: pending but not in ready index (stranded)")
            elif int(ready[_role_of(j)][jid]) != int(j.get("next_run_at_ms", -1)):
                v.append(f"{jid}: ready score != next_run_at_ms")
        if st == "running":
            if not in_running:
                v.append(f"{jid}: running without lease index entry")
            elif int(running[jid]) != int(j.get("lease_until_ms", -1)):
                v.append(f"{jid}: running score != lease_until_ms")
            if not j.get("token"):
                v.append(f"{jid}: running without token")
        if st == "completed" and not (j.get("result") and j.get("result_hash")):
            v.append(f"{jid}: completed without result")
        if st == "failed":
            if not in_failed:
                v.append(f"{jid}: failed but not in failed index")
            if not j.get("failure_reason"):
                v.append(f"{jid}: failed without reason")
        if st != "pending" and in_ready:
            v.append(f"{jid}: in ready index while {st}")
        if st != "running" and in_running:
            v.append(f"{jid}: in running index while {st}")
        if st != "failed" and in_failed:
            v.append(f"{jid}: in failed index while {st}")
        if int(j.get("attempt_count", 0)) > int(j.get("max_attempts", 0)):
            v.append(f"{jid}: attempt_count exceeds max_attempts")
    for name, members in [("running", running), ("failed", failed_idx)] + [(f"ready:{r}", m) for r, m in ready.items()]:
        for jid in members:
            if jid not in jobs:
                v.append(f"index {name} references missing job {jid}")

    # ---------------------------------------------------------------- event-derived histories
    hist: dict[str, list[dict[str, str]]] = defaultdict(list)
    for e in snap["events"]:
        if e.get("job_id"):
            hist[e["job_id"]].append(e)
    commits_total = dup_commits = stale_rejections = 0
    for jid, evs in hist.items():
        if jid not in jobs:
            if any(e["type"] == "registered" for e in evs):
                v.append(f"{jid}: registered in events but job record missing (lost)")
            continue
        j = jobs[jid]
        regs = [e for e in evs if e["type"] == "registered"]
        if len(regs) != 1:
            v.append(f"{jid}: {len(regs)} registered events (expected 1)")
        claims = [e for e in evs if e["type"] == "claimed"]
        if [int(e["attempt"]) for e in claims] != list(range(1, len(claims) + 1)):
            v.append(f"{jid}: claim attempts not 1..n: {[e['attempt'] for e in claims]}")
        if len(claims) != int(j.get("attempt_count", 0)):
            v.append(f"{jid}: attempt_count {j.get('attempt_count')} != claimed events {len(claims)}")
        commits = [e for e in evs if e["type"] == "committed"]
        commits_total += len(commits)
        dup_commits += max(0, len(commits) - 1)
        stale_rejections += sum(1 for e in evs if e["type"] == "commit_rejected" and e.get("reason") in ("stale_token", "lease_expired"))
        if len(commits) > 1:
            v.append(f"{jid}: {len(commits)} authoritative commits")
        if j.get("state") == "completed":
            if len(commits) != 1:
                v.append(f"{jid}: completed with {len(commits)} commit events")
            else:
                c = commits[0]
                if c.get("result_hash") != j.get("result_hash"):
                    v.append(f"{jid}: committed hash differs from stored result")
                claim = next((e for e in claims if e["attempt"] == c.get("attempt")), None)
                if claim is None or claim.get("token_digest") != c.get("token_digest"):
                    v.append(f"{jid}: commit not made by the token of attempt {c.get('attempt')} (stale commit)")
                elif claim is not claims[-1]:
                    v.append(f"{jid}: commit by attempt {c.get('attempt')} but a later attempt was claimed")
                # commit must precede that attempt's release (retry/fail) - order in stream
                pos_c = snap["events"].index(c)
                later = [e for e in evs if e["type"] in ("retry_scheduled", "failed") and snap["events"].index(e) > pos_c]
                if later:
                    v.append(f"{jid}: transitions after commit: {[e['type'] for e in later]}")
        elif commits:
            v.append(f"{jid}: commit event but state={j.get('state')}")
        if j.get("state") == "failed" and not any(e["type"] == "failed" for e in evs):
            v.append(f"{jid}: failed without failed event")
        # dependency order: each dep committed before this job was registered
        try:
            deps = json.loads(j.get("deps", "[]"))
        except json.JSONDecodeError:
            deps = []
            v.append(f"{jid}: deps not JSON")
        if regs:
            pos_r = snap["events"].index(regs[0])
            for d in deps:
                dc = [e for e in hist.get(d, []) if e["type"] == "committed"]
                if not dc or snap["events"].index(dc[0]) > pos_r:
                    v.append(f"{jid}: registered before dependency {d} committed")
    for jid in jobs:
        if jid not in hist:
            v.append(f"{jid}: job record without any events")

    # ---------------------------------------------------------------- expected ids (lost work)
    lost = []
    if expected_job_ids is not None:
        lost = sorted(set(expected_job_ids) - set(jobs))
        for jid in lost:
            v.append(f"{jid}: expected job missing (lost)")

    # ---------------------------------------------------------------- runs
    run_rows = {}
    for rid, run in snap.get("runs", {}).items():
        rjobs = {jid: j for jid, j in jobs.items() if j.get("run_id") == rid}
        status = run.get("status")
        nonterminal = sorted(jid for jid, j in rjobs.items() if j["state"] in ("pending", "running"))
        if status == "succeeded":
            fj = rjobs.get(run.get("final_job_id", ""))
            ok = (fj is not None and fj.get("role") == "verifier" and fj.get("state") == "completed"
                  and json.loads(fj.get("result", "{}")).get("accepted") is True)
            if not ok:
                v.append(f"run {rid}: succeeded without a committed accepted verifier result")
        if status == "failed" and not run.get("reason"):
            v.append(f"run {rid}: failed without reason")
        if status in ("succeeded", "failed") and nonterminal:
            v.append(f"run {rid}: terminal ({status}) but jobs still active {nonterminal}")
        listed = set(snap.get("run_jobs", {}).get(rid, []))
        if listed != set(rjobs):
            v.append(f"run {rid}: run job index {sorted(listed ^ set(rjobs))} mismatch")
        if expected_runs and rid in expected_runs:
            exp = expected_runs[rid]
            if "status" in exp and exp["status"] != status:
                v.append(f"run {rid}: status {status} != expected {exp['status']}")
        run_rows[rid] = {"status": status, "reason": run.get("reason"), "jobs": len(rjobs), "nonterminal": nonterminal}
    if expected_runs:
        for rid in sorted(set(expected_runs) - set(snap.get("runs", {}))):
            v.append(f"run {rid}: expected run missing")

    counts = defaultdict(int)
    for j in jobs.values():
        counts[j.get("state")] += 1
    return {
        "ok": not v,
        "violations": v,
        "job_states": dict(counts),
        "jobs": len(jobs),
        "commit_events": commits_total,
        "duplicate_authoritative_commits": dup_commits,
        "stale_or_expired_commit_rejections": stale_rejections,
        "lost_registered_jobs": lost,
        "nonterminal_jobs": sorted(jid for jid, j in jobs.items() if j.get("state") in ("pending", "running")),
        "runs": run_rows,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("snapshot")
    ap.add_argument("--expected", help="JSON {job_ids:[...], runs:{run_id:{status}}}")
    a = ap.parse_args()
    snap = json.load(open(a.snapshot))
    exp = json.load(open(a.expected)) if a.expected else {}
    rep = audit(snap, exp.get("job_ids"), exp.get("runs"))
    print(json.dumps(rep, indent=1))
    return 0 if rep["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
