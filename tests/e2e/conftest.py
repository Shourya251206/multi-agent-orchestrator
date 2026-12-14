"""E2E harness: REAL processes (redis-server, MCP server, 4 A2A agents, coordinator, workers).
Each test gets its own Redis namespace and its own coordinator/worker processes."""

from __future__ import annotations

import asyncio
import json
import shutil
import time
import uuid
from pathlib import Path

import pytest
import pytest_asyncio
import redis.asyncio as aioredis

from orchestrator.audit import audit
from orchestrator.config import REPO_ROOT, load_config
from orchestrator.coordinator import Coordinator
from orchestrator.faults import FaultPlan, barrier_paths, read_observed
from orchestrator.models import TaskInput
from orchestrator.queue import RedisQueue
from orchestrator.stack import make_stack, port_free

E2E_ROOT = Path("/tmp/mao-e2e")


def load_tasks(split: str) -> dict[str, TaskInput]:
    data = json.loads((REPO_ROOT / "fixtures" / split / "tasks.json").read_text())["tasks"]
    return {t["task_id"]: TaskInput.model_validate(t) for t in data}


@pytest.fixture(scope="session")
def services():
    cfg = load_config("test")
    busy = [p for p in (cfg.ports.redis, cfg.ports.mcp, cfg.ports.planner, cfg.ports.researcher, cfg.ports.coder,
                        cfg.ports.verifier) if not port_free(p)]
    if busy:
        pytest.fail(f"ports busy: {busy}")
    shutil.rmtree(E2E_ROOT, ignore_errors=True)
    fault_dir, trace_dir = E2E_ROOT / "faults", E2E_ROOT / "traces"
    fault_dir.mkdir(parents=True)
    stack = make_stack(cfg, E2E_ROOT, {"MAO_FAULT_DIR": str(fault_dir), "MAO_TRACE_DIR": str(trace_dir)})
    try:
        stack.start_redis()
        stack.start_mcp()
        stack.start_agents()
        yield {"stack": stack, "cfg": cfg, "fault_dir": fault_dir, "trace_dir": trace_dir}
    finally:
        stack.stop_all()


class E2E:
    def __init__(self, services, ns: str, r: aioredis.Redis, evidence: Path) -> None:
        self.s = services
        self.stack = services["stack"]
        self.cfg = services["cfg"]
        self.ns = ns
        self.q = RedisQueue(r, ns, self.cfg)
        self.coord = Coordinator(self.q, self.cfg)
        self.evidence = evidence
        self.names: list[str] = []
        self.tasks = {**load_tasks("dev"), **load_tasks("eval")}

    def start_coordinator(self, tag: str = "c", extra_env: dict | None = None):
        name = f"{self.ns}-coord-{tag}"
        self.names.append(name)
        return self.stack.py(name, "orchestrator.coordinator", "--namespace", self.ns, extra_env=extra_env)

    def start_worker(self, wid: str, extra_env: dict | None = None):
        name = f"{self.ns}-worker-{wid}"
        self.names.append(name)
        return self.stack.py(name, "orchestrator.worker", "--namespace", self.ns, "--worker-id", f"{self.ns}-{wid}",
                             extra_env=extra_env)

    def proc(self, short: str):
        return self.stack.procs[f"{self.ns}-{short}"]

    def kill(self, short: str) -> int:
        return self.stack.kill(f"{self.ns}-{short}")

    def plan(self, name: str, entries: dict) -> Path:
        return FaultPlan.explicit(f"{self.ns}-{name}", entries).save(self.s["fault_dir"])

    async def wait_barrier(self, job_id: str, attempt: int, boundary: str, timeout: float = 20) -> dict:
        reached, _ = barrier_paths(self.s["fault_dir"], job_id, attempt, boundary)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if reached.exists():
                return json.loads(reached.read_text())
            await asyncio.sleep(0.02)
        raise TimeoutError(f"barrier {job_id}/{attempt}/{boundary} not reached")

    def release_barrier(self, job_id: str, attempt: int, boundary: str) -> None:
        _, release = barrier_paths(self.s["fault_dir"], job_id, attempt, boundary)
        release.write_text("go")

    async def submit(self, run_id: str, task_id: str, coord: Coordinator | None = None):
        return await (coord or self.coord).submit(run_id, self.tasks[task_id])

    def remote_executions(self, run_prefix: str) -> dict[str, int]:
        """Agent-side execution count per logical job (includes duplicates and hung attempts that finished later)."""
        c: dict[str, int] = {}
        for t in self.traces("agent", run_prefix):
            c[t["job_id"]] = c.get(t["job_id"], 0) + 1
        return c

    def commits(self, events: list[dict]) -> dict[str, int]:
        c: dict[str, int] = {}
        for e in events:
            if e["type"] == "committed":
                c[e["job_id"]] = c.get(e["job_id"], 0) + 1
        return c

    async def wait_run(self, run_id: str, timeout: float = 30) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            run = await self.q.get_run(run_id)
            if run and run["status"] in ("succeeded", "failed"):
                return run
            await asyncio.sleep(0.05)
        raise TimeoutError(f"run {run_id} not terminal; jobs={[(j, (await self.q.get_job(j))['state']) for j in await self.q.run_job_ids(run_id)]}")

    async def wait_job_state(self, job_id: str, states: set[str], timeout: float = 20) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            j = await self.q.get_job(job_id)
            if j and j["state"] in states:
                return j
            await asyncio.sleep(0.02)
        raise TimeoutError(f"{job_id} not in {states}: {await self.q.get_job(job_id)}")

    def traces(self, kind: str, run_prefix: str | None = None) -> list[dict]:
        out = []
        for f in sorted(self.s["trace_dir"].glob(f"{kind}-*.jsonl")):
            for line in f.read_text().splitlines():
                rec = json.loads(line)
                jid = rec.get("job_id") or rec.get("run_id") or ""
                if run_prefix is None or str(jid).startswith(run_prefix):
                    out.append(rec)
        return out

    def observed(self) -> list[dict]:
        return [o for o in read_observed(self.s["fault_dir"]) if o["job_id"].startswith(self.ns)]

    async def finish(self, expected_job_ids=None, expected_runs=None) -> dict:
        snap = await self.q.snapshot()
        rep = audit(snap, expected_job_ids, expected_runs)
        self.evidence.mkdir(parents=True, exist_ok=True)
        (self.evidence / "snapshot.json").write_text(json.dumps(snap, indent=1))
        (self.evidence / "audit.json").write_text(json.dumps(rep, indent=1))
        (self.evidence / "timeline.jsonl").write_text("\n".join(json.dumps(e) for e in snap["events"]))
        (self.evidence / "worker_traces.jsonl").write_text("\n".join(json.dumps(t) for t in self.traces("worker", self.ns)))
        (self.evidence / "agent_traces.jsonl").write_text("\n".join(json.dumps(t) for t in self.traces("agent", self.ns)))
        if self.observed():
            (self.evidence / "fault_observed.jsonl").write_text("\n".join(json.dumps(o) for o in self.observed()))
        for p in self.s["fault_dir"].glob(f"{self.ns}-*.plan.json"):
            shutil.copy(p, self.evidence / "fault_plan.json")
        (self.evidence / "processes.json").write_text(json.dumps(
            [self.stack.procs[n].info() for n in self.names] +
            [e for e in self.stack.events if any(e.get("name") == n for n in self.names)], indent=1))
        return rep

    def stop(self) -> None:
        for n in self.names:
            self.stack.stop(n)


@pytest_asyncio.fixture
async def e2e(services, request):
    gate = request.node.get_closest_marker("gate")
    gate = gate.args[0] if gate else "gate2"
    ns = f"{request.node.name[:40].replace('_', '-')}-{uuid.uuid4().hex[:4]}"
    r = aioredis.from_url(services["cfg"].redis_url, decode_responses=True)
    h = E2E(services, ns, r, REPO_ROOT / "results" / gate / request.node.name)
    try:
        yield h
    finally:
        h.stop()
        await h.q.delete_namespace()
        await r.aclose()
