"""Redis job queue: thin Python wrapper over the Lua state machine in orchestrator/lua/.

Key schema (single Redis instance; scripts touch undeclared job keys, so NOT Redis-Cluster safe):

  <P> = "mao:<namespace>"
  <P>:job:<job_id>        HASH  authoritative job record (state, token, lease, attempts, result, error...)
  <P>:ready:<role>        ZSET  pending jobs of a role, score = next_run_at_ms (Redis TIME)
  <P>:running             ZSET  running jobs, score = lease_until_ms
  <P>:failed              ZSET  terminally failed jobs (dead-letter index, not a state), score = failed_at_ms
  <P>:run:<run_id>        HASH  durable run input + derived run status
  <P>:run:<run_id>:jobs   SET   logical job ids registered for the run
  <P>:runs                SET   run ids
  <P>:events              STREAM append-only transition log (written in the same script as the transition)
"""

from __future__ import annotations

import json
import os
import re
import secrets
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import redis.asyncio as aioredis

from orchestrator.config import Config
from orchestrator.models import JobSpec, canonical_json, payload_hash, sha256_hex

LUA_DIR = Path(__file__).parent / "lua"
SCRIPTS = ("register", "claim", "complete", "retry_or_fail", "reap_expired", "create_run", "finish_run")


def load_lua(name: str, mutation: str | None = None) -> str:
    """Load a Lua script. `mutation` (TEST-ONLY negative control) strips a marked guard block."""
    src = (LUA_DIR / f"{name}.lua").read_text()
    if mutation:
        src = re.sub(rf"-- MUTATION-BEGIN:{mutation}\n.*?-- MUTATION-END:{mutation}\n", "", src, flags=re.S)
    return src


@dataclass(frozen=True)
class Claim:
    job_id: str
    attempt: int
    token: str
    lease_until_ms: int
    claimed_at_ms: int
    payload: dict[str, Any]
    run_id: str
    role: str


def _s(x: Any) -> str:
    return x.decode() if isinstance(x, bytes) else str(x)


class RedisQueue:
    def __init__(self, r: aioredis.Redis, namespace: str, cfg: Config, *, mutation: str | None = None) -> None:
        if not re.fullmatch(r"[A-Za-z0-9_\-.]{1,64}", namespace):
            raise ValueError("bad namespace")
        self.r = r
        self.ns = namespace
        self.p = f"mao:{namespace}"
        self.cfg = cfg
        mutation = mutation if mutation is not None else os.environ.get("MAO_TEST_MUTATION") or None
        self.mutation = mutation
        self._scripts = {n: r.register_script(load_lua(n, mutation if n in ("complete", "retry_or_fail") else None))
                         for n in SCRIPTS}

    # ------------------------------------------------------------------ keys
    def k_job(self, job_id: str) -> str:
        return f"{self.p}:job:{job_id}"

    def k_ready(self, role: str) -> str:
        return f"{self.p}:ready:{role}"

    @property
    def k_running(self) -> str:
        return f"{self.p}:running"

    @property
    def k_failed(self) -> str:
        return f"{self.p}:failed"

    @property
    def k_events(self) -> str:
        return f"{self.p}:events"

    @property
    def k_runs(self) -> str:
        return f"{self.p}:runs"

    def k_run(self, run_id: str) -> str:
        return f"{self.p}:run:{run_id}"

    def k_run_jobs(self, run_id: str) -> str:
        return f"{self.p}:run:{run_id}:jobs"

    # ------------------------------------------------------------------ transitions
    async def register(self, spec: JobSpec, max_attempts: int | None = None) -> tuple[str, str]:
        res = await self._scripts["register"](
            keys=[self.k_job(spec.job_id), self.k_ready(spec.role), self.k_run_jobs(spec.run_id), self.k_events],
            args=[spec.job_id, spec.role, spec.run_id, canonical_json(spec.payload()), spec.payload_hash(),
                  self.cfg.max_attempts if max_attempts is None else max_attempts, json.dumps(list(spec.deps)), self.p])
        return _s(res[0]), _s(res[1])

    async def claim(self, role: str, worker_id: str, *, lease_ms: int | None = None, scan: int = 16) -> Claim | None:
        if self.mutation == "nonatomic_claim":
            return await self._claim_nonatomic(role, worker_id, lease_ms=lease_ms)
        token = secrets.token_hex(16)
        res = await self._scripts["claim"](
            keys=[self.k_ready(role), self.k_running, self.k_events],
            args=[self.p, worker_id, token, self.cfg.lease_ms if lease_ms is None else lease_ms, scan])
        if not res:
            return None
        return Claim(_s(res[0]), int(res[1]), _s(res[2]), int(res[3]), int(res[4]), json.loads(_s(res[5])),
                     _s(res[6]), _s(res[7]))

    async def _claim_nonatomic(self, role: str, worker_id: str, *, lease_ms: int | None) -> Claim | None:
        """NEGATIVE CONTROL ONLY: check-then-set in separate round trips (deliberately racy)."""
        import asyncio

        sec, usec = await self.r.time()
        now = sec * 1000 + usec // 1000
        ids = await self.r.zrangebyscore(self.k_ready(role), "-inf", now, start=0, num=1)
        if not ids:
            return None
        jid = _s(ids[0])
        h = await self.r.hgetall(self.k_job(jid))
        await asyncio.sleep(0.005)  # widen the race window
        if _s(h[b"state"] if b"state" in h else h.get("state")) != "pending":
            return None
        token = secrets.token_hex(16)
        attempt = int(_s(h.get(b"attempt_count", h.get("attempt_count", 0)))) + 1
        lease_until = now + (self.cfg.lease_ms if lease_ms is None else lease_ms)
        await self.r.hset(self.k_job(jid), mapping={"state": "running", "token": token, "attempt_count": attempt,
                                                    "lease_until_ms": lease_until, "owner": worker_id})
        await self.r.zrem(self.k_ready(role), jid)
        await self.r.zadd(self.k_running, {jid: lease_until})
        await self.r.xadd(self.k_events, {"type": "claimed", "job_id": jid, "attempt": attempt, "owner": worker_id})
        payload = json.loads(_s(h.get(b"payload", h.get("payload"))))
        return Claim(jid, attempt, token, lease_until, now, payload, payload["run_id"], role)

    async def complete(self, claim: Claim, result: dict[str, Any]) -> tuple[str, str]:
        body = canonical_json(result)
        res = await self._scripts["complete"](
            keys=[self.k_job(claim.job_id), self.k_running, self.k_events],
            args=[claim.job_id, claim.token, body, sha256_hex(body), self.cfg.max_result_bytes])
        return _s(res[0]), _s(res[1])

    async def retry_or_fail(self, claim: Claim, error_class: str, code: str, detail: str = "",
                            jitter_ms: int = 0) -> tuple[str, ...]:
        res = await self._scripts["retry_or_fail"](
            keys=[self.k_job(claim.job_id), self.k_running, self.k_ready(claim.role), self.k_failed, self.k_events],
            args=[claim.job_id, claim.token, error_class, code, detail[:300], self.cfg.backoff_base_ms,
                  self.cfg.backoff_cap_ms, jitter_ms])
        return tuple(_s(x) for x in res)

    async def reap(self) -> list[tuple[str, str]]:
        res = await self._scripts["reap_expired"](
            keys=[self.k_running, self.k_failed, self.k_events],
            args=[self.p, self.cfg.reaper_batch, self.cfg.backoff_base_ms, self.cfg.backoff_cap_ms])
        return [(_s(a), _s(b)) for a, b in res]

    async def create_run(self, run_id: str, run_input: dict[str, Any], policy: dict[str, Any]) -> tuple[str, str]:
        res = await self._scripts["create_run"](
            keys=[self.k_run(run_id), self.k_runs, self.k_events],
            args=[run_id, canonical_json(run_input), payload_hash(run_input), canonical_json(policy)])
        return _s(res[0]), _s(res[1])

    async def finish_run(self, run_id: str, status: str, reason: str, final_job_id: str) -> tuple[str, str]:
        res = await self._scripts["finish_run"](keys=[self.k_run(run_id), self.k_events],
                                                args=[run_id, status, reason, final_job_id])
        return _s(res[0]), _s(res[1])

    # ------------------------------------------------------------------ reads
    async def get_job(self, job_id: str) -> dict[str, str] | None:
        h = await self.r.hgetall(self.k_job(job_id))
        return {_s(k): _s(v) for k, v in h.items()} or None

    async def get_run(self, run_id: str) -> dict[str, str] | None:
        h = await self.r.hgetall(self.k_run(run_id))
        return {_s(k): _s(v) for k, v in h.items()} or None

    async def run_job_ids(self, run_id: str) -> list[str]:
        return sorted(_s(x) for x in await self.r.smembers(self.k_run_jobs(run_id)))

    async def run_ids(self) -> list[str]:
        return sorted(_s(x) for x in await self.r.smembers(self.k_runs))

    async def events(self, count: int | None = None) -> list[dict[str, str]]:
        out = []
        for eid, fields in await self.r.xrange(self.k_events, count=count):
            d = {_s(k): _s(v) for k, v in fields.items()}
            d["stream_id"] = _s(eid)
            out.append(d)
        return out

    async def redis_now_ms(self) -> int:
        sec, usec = await self.r.time()
        return sec * 1000 + usec // 1000

    async def snapshot(self) -> dict[str, Any]:
        """Export every key of this namespace (for the independent auditor and evidence files)."""
        snap: dict[str, Any] = {"namespace": self.ns, "prefix": self.p, "jobs": {}, "runs": {}, "indexes": {},
                                "run_jobs": {}}
        async for key in self.r.scan_iter(match=f"{self.p}:*", count=500):
            k = _s(key)
            rest = k[len(self.p) + 1:]
            t = _s(await self.r.type(key))
            if rest.startswith("job:"):
                snap["jobs"][rest[4:]] = await self.get_job(rest[4:])
            elif rest.startswith("run:") and rest.endswith(":jobs"):
                snap["run_jobs"][rest[4:-5]] = sorted(_s(x) for x in await self.r.smembers(key))
            elif rest.startswith("run:"):
                snap["runs"][rest[4:]] = await self.get_run(rest[4:])
            elif t == "zset":
                snap["indexes"][rest] = {_s(m): int(s) for m, s in await self.r.zrange(key, 0, -1, withscores=True)}
            elif t == "set":
                snap["indexes"][rest] = sorted(_s(x) for x in await self.r.smembers(key))
        snap["events"] = await self.events()
        return snap

    async def delete_namespace(self) -> int:
        n = 0
        async for key in self.r.scan_iter(match=f"{self.p}:*", count=500):
            n += await self.r.delete(key)
        return n
