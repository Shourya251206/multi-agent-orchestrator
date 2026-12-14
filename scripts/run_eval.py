"""Gate 4 evaluation harness: no-retry ablation vs reliable config, frozen definition eval/definition_v1.json.

Writes RAW evidence only (results/gate4/<label>/raw/...) plus a manifest. Metrics are computed separately by
scripts/summarize_eval.py from the raw files, so the summary is independently recomputable.

  python scripts/run_eval.py --label heldout            # held-out eval fixtures (measured)
  python scripts/run_eval.py --label dev_dryrun --dev   # harness dry run on DEV fixtures (not a result)
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import importlib.metadata as md
import json
import platform
import shutil
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import redis.asyncio as aioredis

from orchestrator.config import REPO_ROOT, load_config
from orchestrator.coordinator import Coordinator
from orchestrator.faults import FaultPlan, fault_key, read_observed
from orchestrator.models import TaskInput
from orchestrator.queue import RedisQueue
from orchestrator.stack import make_stack

DEF = REPO_ROOT / "eval" / "definition_v1.json"


def plan_job_ids(run_id: str) -> list[str]:
    return ([f"{run_id}:planner:0", f"{run_id}:researcher:0"] + [f"{run_id}:coder:{r}" for r in range(3)]
            + [f"{run_id}:verifier:{r}" for r in range(3)])


def build_plans(defn: dict, run_prefix: str, scenarios: list[dict]) -> dict[str, FaultPlan]:
    plans = {}
    for sc in scenarios:
        run_id = f"{run_prefix}-{sc['scenario']}"
        if "explicit" in sc:
            e = sc["explicit"]
            entries = {(f"{run_id}:{e['job']}", e["attempt"], e["boundary"]): {"action": e["action"]}}
            plans[sc["scenario"]] = FaultPlan.explicit(f"eval-{run_id}", entries, seed=sc["seed"])
        else:
            plans[sc["scenario"]] = FaultPlan.seeded(f"eval-{run_id}", sc["seed"], plan_job_ids(run_id),
                                                     defn["recoverable_rules"])
    return plans


async def run_one(stack, cfg, arm: str, max_attempts: int, sc: dict, run_id: str, task: TaskInput, plan: FaultPlan,
                  fault_dir: Path, trace_dir: Path, out: Path, timeout_s: float) -> dict:
    ns = f"ev-{arm[:4]}-{run_id}"[:64]
    env = {"MAO_CFG_MAX_ATTEMPTS": str(max_attempts), "MAO_RUN_SEED": str(sc["seed"])}
    r = aioredis.from_url(cfg.redis_url, decode_responses=True)
    q = RedisQueue(r, ns, load_config("default", max_attempts=max_attempts))
    await q.delete_namespace()
    # clean leftovers of the other arm for the same run ids (barrier files), then (re)write the plan
    for f in (fault_dir / "barriers").glob(f"{run_id.replace(':', '_')}*"):
        f.unlink()
    plan_path = plan.save(fault_dir)
    shutil.copy(plan_path, out / "fault_plan.json")
    obs_offset = len(read_observed(fault_dir))
    trace_offsets = {p.name: len(p.read_text().splitlines()) for p in trace_dir.glob("*.jsonl")}
    names = {"coord": f"{ns}-coord", "workers": [f"{ns}-w1", f"{ns}-w2"]}
    stack.py(names["coord"], "orchestrator.coordinator", "--namespace", ns, extra_env=env)
    for w in names["workers"]:
        stack.py(w, "orchestrator.worker", "--namespace", ns, "--worker-id", w, extra_env=env)
    harness_events: list[dict] = []
    kill_entries = {k for k, v in plan.entries.items() if v["action"] == "barrier"}
    t0_unix = int(time.time() * 1000)
    await Coordinator(q, q.cfg).submit(run_id, task)
    deadline = time.monotonic() + timeout_s
    status = "timeout"
    replacement = 0
    while time.monotonic() < deadline:
        # harness: SIGKILL a worker that reached a planned kill barrier, then start a replacement
        for key in list(kill_entries):
            jid, att, boundary = key.split("|")
            stem = key.replace("|", "__").replace(":", "_")
            reached = fault_dir / "barriers" / f"{stem}.reached"
            if reached.exists():
                pid = json.loads(reached.read_text())["pid"]
                victim = next((n for n in names["workers"] if stack.procs[n].pid == pid and stack.procs[n].popen.poll() is None), None)
                if victim:
                    rc = stack.kill(victim)
                    replacement += 1
                    new = f"{ns}-w{2 + replacement}"
                    stack.py(new, "orchestrator.worker", "--namespace", ns, "--worker-id", new, extra_env=env)
                    names["workers"].append(new)
                    harness_events.append({"event": "sigkill", "job_id": jid, "attempt": int(att), "victim": victim,
                                           "pid": pid, "returncode": rc, "replacement": new, "ts_unix_ms": int(time.time() * 1000)})
                kill_entries.discard(key)
        run = await q.get_run(run_id)
        if run and run["status"] in ("succeeded", "failed"):
            status = run["status"]
            break
        await asyncio.sleep(0.05)
    # let in-flight hung remote executions finish so their agent trace lines exist (hang <= 2.5 s)
    await asyncio.sleep(2.8 if any(v["action"] == "hang" for v in plan.entries.values()) else 0.3)
    snap = await q.snapshot()
    for n in [names["coord"], *names["workers"]]:
        stack.stop(n)
    obs = read_observed(fault_dir)[obs_offset:]
    traces = {}
    for p in trace_dir.glob("*.jsonl"):
        lines = p.read_text().splitlines()[trace_offsets.get(p.name, 0):]
        traces[p.name] = [json.loads(x) for x in lines if x.strip() and json.loads(x).get("job_id", json.loads(x).get("run_id", "")).startswith(run_id)]
    (out / "snapshot.json").write_text(json.dumps(snap, indent=1))
    (out / "fault_observed.jsonl").write_text("".join(json.dumps(o) + "\n" for o in obs))
    (out / "agent_traces.jsonl").write_text("".join(json.dumps(t) + "\n" for k, v in sorted(traces.items()) if k.startswith("agent-") for t in v))
    (out / "worker_traces.jsonl").write_text("".join(json.dumps(t) + "\n" for k, v in sorted(traces.items()) if k.startswith("worker-") for t in v))
    (out / "harness_events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in harness_events))
    meta = {"arm": arm, "max_attempts": max_attempts, "scenario": sc["scenario"], "run_id": run_id, "namespace": ns,
            "kind": "permanent" if "explicit" in sc else "recoverable",
            "task_id": task.task_id, "seed": sc["seed"], "status_at_harness_end": status, "started_unix_ms": t0_unix,
            "ended_unix_ms": int(time.time() * 1000), "processes": names}
    (out / "run_meta.json").write_text(json.dumps(meta, indent=1))
    plan_path.unlink()
    await q.delete_namespace()
    await r.aclose()
    return meta


def git_sha() -> str:
    try:
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, capture_output=True, text=True).stdout.strip()
    except Exception:
        return "unknown"


def git_dirty() -> bool:
    p = subprocess.run(["git", "status", "--porcelain", "--", "src", "eval", "configs", "fixtures", "scripts"],
                       cwd=REPO_ROOT, capture_output=True, text=True)
    return bool(p.stdout.strip())


async def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--label", required=True)
    ap.add_argument("--dev", action="store_true", help="use dev fixtures (harness dry run, not a result)")
    a = ap.parse_args()
    defn = json.loads(DEF.read_text())
    split = "dev" if a.dev else defn["fixtures"]["split"]
    tasks = {t["task_id"]: TaskInput.model_validate(t)
             for t in json.loads((REPO_ROOT / "fixtures" / split / "tasks.json").read_text())["tasks"]}
    if a.dev:
        scenarios = [{"scenario": "d01", "task": "dev-001", "seed": 9001}, {"scenario": "d02", "task": "dev-002", "seed": 9002},
                     {"scenario": "dp1", "task": "dev-001", "seed": 0,
                      "explicit": {"job": "coder:0", "attempt": 1, "boundary": "agent.on_request", "action": "permanent_error"}}]
    else:
        scenarios = defn["recoverable_scenarios"] + defn["permanent_scenarios"]
    root = REPO_ROOT / "results" / "gate4" / a.label
    if root.exists():
        raise SystemExit(f"{root} exists; refusing to overwrite raw evidence")
    raw = root / "raw"
    raw.mkdir(parents=True)
    cfg = load_config("default")
    work = Path("/tmp") / f"mao-eval-{a.label}"
    shutil.rmtree(work, ignore_errors=True)
    fault_dir, trace_dir = work / "faults", work / "traces"
    fault_dir.mkdir(parents=True)
    run_prefix = "ev" if not a.dev else "evdev"
    plans = build_plans(defn, run_prefix, scenarios)
    manifest = {
        "label": a.label, "split": split, "is_dev_dryrun": a.dev, "definition": str(DEF.relative_to(REPO_ROOT)),
        "definition_sha256": hashlib.sha256(DEF.read_bytes()).hexdigest(), "git_sha": git_sha(),
        "git_dirty_src": git_dirty(), "started_utc": datetime.now(UTC).isoformat(), "config": cfg.to_dict(),
        "arms": defn["arms"], "scenarios": scenarios, "python": sys.version, "platform": platform.platform(),
        "packages": {p: md.version(p) for p in ("a2a-sdk", "mcp", "redis", "pydantic", "httpx")},
        "redis_server": subprocess.run(["redis-server", "--version"], capture_output=True, text=True).stdout.strip(),
        "planned_faults": {k: v.to_json() for k, v in plans.items()},
        "arm_order": "for each scenario: baseline_no_retry then reliable (same plan file contents, separate namespaces)",
    }
    (root / "manifest.json").write_text(json.dumps(manifest, indent=1))
    stack = make_stack(cfg, work, {"MAO_FAULT_DIR": str(fault_dir), "MAO_TRACE_DIR": str(trace_dir)})
    metas = []
    try:
        stack.start_redis()
        stack.start_mcp()
        stack.start_agents()
        for sc in scenarios:
            run_id = f"{run_prefix}-{sc['scenario']}"
            for arm, spec in defn["arms"].items():
                out = raw / arm / sc["scenario"]
                out.mkdir(parents=True)
                meta = await run_one(stack, cfg, arm, spec["max_attempts"], sc, run_id, tasks[sc["task"]],
                                     plans[sc["scenario"]], fault_dir, trace_dir, out, defn["run_timeout_s"])
                metas.append(meta)
                print(f"{sc['scenario']} {arm}: {meta['status_at_harness_end']}", flush=True)
    finally:
        stack.stop_all()
        stack.write_manifest(root / "stack_processes.json")
        manifest["finished_utc"] = datetime.now(UTC).isoformat()
        manifest["runs"] = metas
        (root / "manifest.json").write_text(json.dumps(manifest, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
