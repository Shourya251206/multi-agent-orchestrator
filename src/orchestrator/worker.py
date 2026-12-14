"""Worker: transport/scheduling glue (not a reasoning agent).

claim (atomic) -> build typed request from COMMITTED dependency results -> A2A SendMessage with a hard
deadline inside the lease -> validate the response against the role schema -> fenced commit ->
fast-path reconcile of the run. Errors go through retry_or_fail with the explicit taxonomy:

  retryable : timeout, connection, agent_failed (agent reported transient/internal failure),
              a2a_client_error with 429/5xx/connect text, empty_response
  permanent : agent_rejected (invalid input for role), malformed_response, malformed_result (schema),
              unexpected_state, card_mismatch, unknown_role, dep_missing
A late/stale result (commit returns stale_token / lease_expired / conflict_terminal) is discarded.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import time
import uuid
from pathlib import Path
from typing import Any

import redis.asyncio as aioredis
from pydantic import ValidationError

from orchestrator.config import Config, load_config
from orchestrator.coordinator import Coordinator
from orchestrator.faults import (WORKER_AFTER_CLAIM, WORKER_AFTER_COMMIT, WORKER_AFTER_REMOTE, WORKER_COMMIT_REPLY,
                                 FaultInjector, seeded_jitter_ms)
from orchestrator.models import OUTPUT_SCHEMAS, ROLES, TaskInput
from orchestrator.protocols.a2a_client import A2AGateway, AgentCallError
from orchestrator.queue import Claim, RedisQueue

log = logging.getLogger("mao.worker")
LEASE_SAFETY_S = 0.15


class SimulatedLostReply(Exception):
    """Injected: the commit was applied in Redis but its reply 'never arrived'."""


class Worker:
    def __init__(self, q: RedisQueue, gw: A2AGateway, cfg: Config, worker_id: str, roles=ROLES,
                 faults: FaultInjector | None = None, seed: int | str = 0) -> None:
        self.q, self.gw, self.cfg, self.id, self.roles = q, gw, cfg, worker_id, tuple(roles)
        self.coord = Coordinator(q, cfg)
        self.faults = faults or FaultInjector(None, worker_id)
        self.seed = seed
        d = os.environ.get("MAO_TRACE_DIR")
        self.trace_path = Path(d) / f"worker-{worker_id}.jsonl" if d else None
        if self.trace_path:
            self.trace_path.parent.mkdir(parents=True, exist_ok=True)
        self._rr = 0

    def _trace(self, rec: dict[str, Any]) -> None:
        rec = {"worker": self.id, "pid": os.getpid(), "ts_unix_ms": int(time.time() * 1000), **rec}
        if self.trace_path:
            with open(self.trace_path, "a") as fh:
                fh.write(json.dumps(rec, sort_keys=True, default=str) + "\n")

    async def _fault_barrier(self, c: Claim, boundary: str) -> None:
        f = self.faults.lookup(c.job_id, c.attempt, boundary)
        if f and f["action"] == "barrier":
            self.faults.observe(c.job_id, c.attempt, boundary, f, worker=self.id)
            self._trace({"event": "barrier_wait", "job_id": c.job_id, "attempt": c.attempt, "boundary": boundary})
            await self.faults.barrier(c.job_id, c.attempt, boundary)
            self._trace({"event": "barrier_released", "job_id": c.job_id, "attempt": c.attempt, "boundary": boundary})

    async def poll_once(self) -> bool:
        for i in range(len(self.roles)):
            role = self.roles[(self._rr + i) % len(self.roles)]
            c = await self.q.claim(role, self.id)
            if c:
                self._rr = (self._rr + i + 1) % len(self.roles)
                await self.handle(c)
                return True
        return False

    async def _build_request(self, c: Claim) -> dict[str, Any]:
        run = await self.q.get_run(c.run_id)
        if not run:
            raise AgentCallError("run record missing", code="dep_missing")
        task = TaskInput.model_validate(json.loads(run["input"])["task"])
        deps = {}
        for d in c.payload["deps"]:
            j = await self.q.get_job(d)
            if not j or j["state"] != "completed":
                raise AgentCallError(f"dependency {d} not committed", code="dep_missing")
            deps[d] = json.loads(j["result"])
        return {"job_id": c.job_id, "attempt": c.attempt, "run_id": c.run_id, "role": c.role,
                "revision": c.payload["revision"], "task": task.model_dump(), "deps": deps}

    def _validate(self, c: Claim, data: dict[str, Any], task: TaskInput | None = None) -> dict[str, Any]:
        """Agent output is untrusted: role schema + cross-field checks against the trusted request."""
        model = OUTPUT_SCHEMAS[c.role].model_validate(data)
        out = model.model_dump()
        if c.role in ("coder", "verifier") and out["revision"] != c.payload["revision"]:
            raise ValueError("revision mismatch")
        if task is not None and c.role in ("planner", "coder"):
            if out["task_id"] != task.task_id or out["params"] != task.params.model_dump():
                raise ValueError("task id / params differ from the submitted task")
        if task is not None and c.role == "verifier" and out["rubric_id"] != f"backoff-table:{task.task_id}":
            raise ValueError("verifier used a different rubric")
        return out

    async def _fail(self, c: Claim, cls: str, code: str, detail: str, extra: dict | None = None) -> None:
        jitter = seeded_jitter_ms(self.seed, c.job_id, c.attempt, self.cfg.jitter_max_ms) if cls == "retryable" else 0
        res = await self._redis_retry(lambda: self.q.retry_or_fail(c, cls, code, detail, jitter))
        self._trace({"event": "error_reported", "job_id": c.job_id, "attempt": c.attempt, "error_class": cls,
                     "code": code, "detail": detail[:200], "queue_result": list(res), **(extra or {})})

    async def _redis_retry(self, fn, attempts: int = 5):
        delay = 0.05
        for i in range(attempts):
            try:
                return await fn()
            except (aioredis.ConnectionError, aioredis.TimeoutError, OSError):
                if i == attempts - 1:
                    raise
                await asyncio.sleep(delay)
                delay = min(delay * 2, 1.0)

    async def _commit(self, c: Claim, data: dict[str, Any]) -> str:
        """Fenced commit. On an uncertain outcome, re-inspect the authoritative state before deciding."""
        lost = self.faults.lookup(c.job_id, c.attempt, WORKER_COMMIT_REPLY)
        try:
            status, _ = await self.q.complete(c, data)
            if lost and lost["action"] == "lose_reply":
                self.faults.observe(c.job_id, c.attempt, WORKER_COMMIT_REPLY, lost, applied_status=status)
                raise SimulatedLostReply(status)
            return status
        except (SimulatedLostReply, aioredis.ConnectionError, aioredis.TimeoutError, OSError) as exc:
            self._trace({"event": "commit_reply_lost", "job_id": c.job_id, "attempt": c.attempt, "exc": type(exc).__name__})
            # replay the identical commit: the script answers already_completed if our commit landed
            status, _ = await self._redis_retry(lambda: self.q.complete(c, data))
            return status

    async def handle(self, c: Claim) -> None:
        mono_claim = time.monotonic()
        lease_s = (c.lease_until_ms - c.claimed_at_ms) / 1000
        self._trace({"event": "claimed", "job_id": c.job_id, "attempt": c.attempt, "role": c.role})
        await self._fault_barrier(c, WORKER_AFTER_CLAIM)
        try:
            req = await self._build_request(c)
        except AgentCallError as exc:
            await self._fail(c, "permanent", exc.code, str(exc))
            return
        remaining = lease_s - (time.monotonic() - mono_claim) - LEASE_SAFETY_S
        timeout = min(self.cfg.rpc_timeout_ms / 1000, remaining)
        if timeout <= 0:
            self._trace({"event": "lease_budget_exhausted_before_call", "job_id": c.job_id, "attempt": c.attempt})
            return  # do not call; the reaper will recover the attempt
        try:
            res = await self.gw.send(c.role, req, timeout_s=timeout)
        except AgentCallError as exc:
            await self._fail(c, "retryable" if exc.retryable else "permanent", exc.code, str(exc), {"a2a": exc.trace})
            return
        try:
            data = self._validate(c, res.data, TaskInput.model_validate(req["task"]))
        except (ValidationError, ValueError) as exc:
            await self._fail(c, "permanent", "malformed_result", str(exc)[:300], {"a2a": res.trace})
            return
        self._trace({"event": "remote_ok", "job_id": c.job_id, "attempt": c.attempt, "a2a": res.trace})
        await self._fault_barrier(c, WORKER_AFTER_REMOTE)
        status = await self._commit(c, data)
        self._trace({"event": "commit", "job_id": c.job_id, "attempt": c.attempt, "status": status,
                     "elapsed_ms": round((time.monotonic() - mono_claim) * 1000, 1)})
        if status not in ("committed", "already_completed"):
            return  # stale/expired/conflicting result is ignored; authoritative state unchanged
        await self._fault_barrier(c, WORKER_AFTER_COMMIT)
        actions = await self.coord.reconcile_run(c.run_id)
        if actions:
            self._trace({"event": "reconciled", "run_id": c.run_id, "actions": actions})


async def serve(namespace: str, cfg: Config, worker_id: str, stop: asyncio.Event) -> None:
    r = aioredis.from_url(cfg.redis_url, decode_responses=True, socket_timeout=2, socket_connect_timeout=2)
    q = RedisQueue(r, namespace, cfg)
    gw = A2AGateway({role: cfg.agent_url(role) for role in ROLES}, timeout_s=cfg.rpc_timeout_ms / 1000)
    w = Worker(q, gw, cfg, worker_id, faults=FaultInjector.from_env(f"worker-{worker_id}"),
               seed=os.environ.get("MAO_RUN_SEED", "0"))
    backoff = 0.1
    while not stop.is_set():
        try:
            busy = await w.poll_once()
            backoff = 0.1
        except (aioredis.ConnectionError, aioredis.TimeoutError, OSError) as exc:
            log.warning("redis unavailable (%s); retry in %.1fs", exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 2.0)
            continue
        except Exception:
            # Safety net: an unexpected bug must not kill the worker process. The claimed attempt (if any)
            # stays running until its lease expires and the reaper applies the bounded retry policy.
            log.exception("unexpected worker error; continuing after backoff")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 2.0)
            continue
        if not busy:
            try:
                await asyncio.wait_for(stop.wait(), timeout=cfg.poll_interval_ms / 1000)
            except asyncio.TimeoutError:
                pass
    await gw.aclose()
    await r.aclose()


def main() -> None:
    ap = argparse.ArgumentParser(description="mao worker")
    ap.add_argument("--namespace", default=os.environ.get("MAO_NAMESPACE", "mao"))
    ap.add_argument("--worker-id", default=os.environ.get("MAO_WORKER_ID") or f"w-{uuid.uuid4().hex[:6]}")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    cfg = load_config()
    stop = asyncio.Event()

    async def run() -> None:
        loop = asyncio.get_running_loop()
        for s in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(s, stop.set)
        await serve(args.namespace, cfg, args.worker_id, stop)

    asyncio.run(run())


if __name__ == "__main__":
    main()
