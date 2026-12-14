"""Coordinator: durable run submission, deterministic successor materialisation, reaper loop.

Successors are derived ONLY from committed results in Redis and registered with idempotent
create-if-absent under deterministic ids (<run>:<role>:<revision>), so any number of concurrent or
repeated reconcile passes (worker fast path, periodic loop, restart scan) create each successor once.

DAG (sequential MVP):  planner:0 -> researcher:0 -> coder:0 -> verifier:0
                       verifier:r rejected and r < max_revisions -> coder:r+1 -> verifier:r+1
Run succeeds only on a committed verifier result with accepted=true. Any failed job fails the run.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
from typing import Any

import redis.asyncio as aioredis

from orchestrator.config import Config, load_config
from orchestrator.models import JobSpec, TaskInput, job_id_for
from orchestrator.queue import RedisQueue

log = logging.getLogger("mao.coordinator")


class GraphError(Exception):
    pass


class Coordinator:
    def __init__(self, q: RedisQueue, cfg: Config) -> None:
        self.q = q
        self.cfg = cfg

    async def submit(self, run_id: str, task: TaskInput) -> dict[str, Any]:
        policy = {"max_revisions": self.cfg.max_revisions, "max_attempts": self.cfg.max_attempts}
        status, detail = await self.q.create_run(run_id, {"task": task.model_dump()}, policy)
        if status == "conflict":
            raise GraphError(f"run {run_id} exists with a different input (hash {detail})")
        actions = await self.reconcile_run(run_id)
        return {"run": status, "actions": actions}

    async def _ensure(self, spec: JobSpec, max_attempts: int, actions: list) -> None:
        status, detail = await self.q.register(spec, max_attempts)
        if status == "conflict":
            raise GraphError(f"job id {spec.job_id} reused with different payload")
        if status not in ("created", "exists"):
            raise GraphError(f"register {spec.job_id}: {status} {detail}")
        if status == "created":
            actions.append(("registered", spec.job_id))

    async def reconcile_run(self, run_id: str) -> list:
        run = await self.q.get_run(run_id)
        actions: list = []
        if not run or run["status"] != "running":
            return actions
        policy = json.loads(run["policy"])
        max_rev, max_att = int(policy["max_revisions"]), int(policy["max_attempts"])
        jobs = {jid: await self.q.get_job(jid) for jid in await self.q.run_job_ids(run_id)}

        failed = sorted(jid for jid, j in jobs.items() if j and j["state"] == "failed")
        if failed:
            jid = failed[0]
            res = await self.q.finish_run(run_id, "failed", f"job_failed:{jid}:{jobs[jid].get('failure_reason')}", jid)
            actions.append(("run_failed", jid, res[0]))
            return actions

        def done(jid: str) -> dict[str, Any] | None:
            j = jobs.get(jid)
            return json.loads(j["result"]) if j and j["state"] == "completed" else None

        pid, rid = job_id_for(run_id, "planner"), job_id_for(run_id, "researcher")
        await self._ensure(JobSpec(job_id=pid, run_id=run_id, role="planner"), max_att, actions)
        if done(pid) is None:
            return actions
        await self._ensure(JobSpec(job_id=rid, run_id=run_id, role="researcher", deps=(pid,)), max_att, actions)
        if done(rid) is None:
            return actions
        for rev in range(0, max_rev + 1):
            cid, vid = job_id_for(run_id, "coder", rev), job_id_for(run_id, "verifier", rev)
            cdeps = (pid, rid) if rev == 0 else (pid, rid, job_id_for(run_id, "verifier", rev - 1))
            await self._ensure(JobSpec(job_id=cid, run_id=run_id, role="coder", revision=rev, deps=cdeps), max_att, actions)
            if done(cid) is None:
                return actions
            await self._ensure(JobSpec(job_id=vid, run_id=run_id, role="verifier", revision=rev, deps=(pid, cid)),
                               max_att, actions)
            verdict = done(vid)
            if verdict is None:
                return actions
            if verdict.get("accepted") is True:
                res = await self.q.finish_run(run_id, "succeeded", f"accepted_at_revision:{rev}", vid)
                actions.append(("run_succeeded", vid, res[0]))
                return actions
            # rejected: loop continues to the next revision if allowed
        res = await self.q.finish_run(run_id, "failed", f"revision_cap:{max_rev}", job_id_for(run_id, "verifier", max_rev))
        actions.append(("run_failed", "revision_cap", res[0]))
        return actions

    async def reconcile_all(self) -> int:
        n = 0
        for run_id in await self.q.run_ids():
            run = await self.q.get_run(run_id)
            if run and run["status"] == "running":
                try:
                    n += len(await self.reconcile_run(run_id))
                except GraphError:
                    log.exception("graph error in %s", run_id)
        return n


async def serve(namespace: str, cfg: Config, stop: asyncio.Event) -> None:
    r = aioredis.from_url(cfg.redis_url, decode_responses=True, socket_timeout=2, socket_connect_timeout=2)
    q = RedisQueue(r, namespace, cfg)
    coord = Coordinator(q, cfg)
    backoff = 0.1

    async def loop(interval_ms: int, fn, name: str) -> None:
        nonlocal backoff
        while not stop.is_set():
            try:
                await fn()
                backoff = 0.1
            except (aioredis.ConnectionError, aioredis.TimeoutError, OSError) as exc:
                # fail closed: never assume anything about state; retry the connection with bounded backoff
                log.warning("%s: redis unavailable (%s); retry in %.1fs", name, exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 2.0)
                continue
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval_ms / 1000)
            except asyncio.TimeoutError:
                pass

    # startup reconciliation scan happens on the first iteration of the reconcile loop
    await asyncio.gather(loop(cfg.reaper_interval_ms, q.reap, "reaper"),
                         loop(cfg.reconcile_interval_ms, coord.reconcile_all, "reconciler"))
    await r.aclose()


def main() -> None:
    ap = argparse.ArgumentParser(description="mao coordinator (reconciler + reaper)")
    ap.add_argument("--namespace", default=os.environ.get("MAO_NAMESPACE", "mao"))
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    cfg = load_config()
    stop = asyncio.Event()

    async def run() -> None:
        loop = asyncio.get_running_loop()
        for s in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(s, stop.set)
        await serve(args.namespace, cfg, stop)

    asyncio.run(run())


if __name__ == "__main__":
    main()
