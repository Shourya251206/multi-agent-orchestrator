"""CLI: submit / status / result / snapshot / audit against a namespace.

  mao submit  --namespace demo --task dev-001 [--run-id demo-1] [--split dev]
  mao status  --namespace demo --run-id demo-1
  mao result  --namespace demo --run-id demo-1
  mao wait    --namespace demo --run-id demo-1 [--timeout 60]
  mao snapshot --namespace demo --out snap.json
  mao audit   --namespace demo
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time

import redis.asyncio as aioredis

from orchestrator.audit import audit
from orchestrator.config import REPO_ROOT, load_config
from orchestrator.coordinator import Coordinator
from orchestrator.models import TaskInput
from orchestrator.queue import RedisQueue


def load_task(task_id: str, split: str = "dev") -> TaskInput:
    tasks = json.loads((REPO_ROOT / "fixtures" / split / "tasks.json").read_text())["tasks"]
    for t in tasks:
        if t["task_id"] == task_id:
            return TaskInput.model_validate(t)
    raise SystemExit(f"unknown task {task_id} in {split}")


async def run_status(q: RedisQueue, run_id: str) -> dict:
    run = await q.get_run(run_id)
    if not run:
        return {"run_id": run_id, "status": "unknown"}
    jobs = {}
    for jid in await q.run_job_ids(run_id):
        j = await q.get_job(jid)
        jobs[jid] = {k: j.get(k) for k in ("state", "attempt_count", "failure_reason", "last_error_code")}
    return {"run_id": run_id, "status": run["status"], "reason": run.get("reason"),
            "final_job_id": run.get("final_job_id"), "jobs": jobs}


async def amain(a: argparse.Namespace) -> int:
    cfg = load_config()
    r = aioredis.from_url(cfg.redis_url, decode_responses=True)
    q = RedisQueue(r, a.namespace, cfg)
    try:
        if a.cmd == "submit":
            run_id = a.run_id or f"{a.task}-{int(time.time())}"
            out = await Coordinator(q, cfg).submit(run_id, load_task(a.task, a.split))
            print(json.dumps({"run_id": run_id, **out}, default=str))
        elif a.cmd == "status":
            print(json.dumps(await run_status(q, a.run_id), indent=1))
        elif a.cmd == "wait":
            deadline = time.monotonic() + a.timeout
            while time.monotonic() < deadline:
                st = await run_status(q, a.run_id)
                if st["status"] in ("succeeded", "failed"):
                    print(json.dumps(st, indent=1))
                    return 0 if st["status"] == "succeeded" else 3
                await asyncio.sleep(0.1)
            print(json.dumps(await run_status(q, a.run_id), indent=1))
            return 2
        elif a.cmd == "result":
            run = await q.get_run(a.run_id)
            if not run or run["status"] != "succeeded":
                print(json.dumps({"status": run and run["status"]}))
                return 3
            cand = await q.get_job(run["final_job_id"].replace(":verifier:", ":coder:"))
            print(json.dumps({"verdict": json.loads((await q.get_job(run["final_job_id"]))["result"]),
                              "artifact": json.loads(cand["result"])}, indent=1))
        elif a.cmd == "snapshot":
            snap = await q.snapshot()
            with open(a.out, "w") as fh:
                json.dump(snap, fh, indent=1)
            print(a.out)
        elif a.cmd == "audit":
            rep = audit(await q.snapshot())
            print(json.dumps(rep, indent=1))
            return 0 if rep["ok"] else 1
    finally:
        await r.aclose()
    return 0


def main() -> None:
    ap = argparse.ArgumentParser(prog="mao")
    ap.add_argument("cmd", choices=["submit", "status", "wait", "result", "snapshot", "audit"])
    ap.add_argument("--namespace", default="mao")
    ap.add_argument("--task")
    ap.add_argument("--split", default="dev")
    ap.add_argument("--run-id")
    ap.add_argument("--out", default="snapshot.json")
    ap.add_argument("--timeout", type=float, default=60)
    sys.exit(asyncio.run(amain(ap.parse_args())))


if __name__ == "__main__":
    main()
