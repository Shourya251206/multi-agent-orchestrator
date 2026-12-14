"""Run one clean workflow with server-side wire capture and save real A2A + MCP HTTP exchanges to
results/gate5/wire/ (used for the wire examples in docs/protocol.md)."""

from __future__ import annotations

import asyncio
import json
import shutil
import sys
from pathlib import Path

import redis.asyncio as aioredis

from orchestrator.config import REPO_ROOT, load_config
from orchestrator.coordinator import Coordinator
from orchestrator.models import TaskInput
from orchestrator.queue import RedisQueue
from orchestrator.stack import make_stack

OUT = REPO_ROOT / "results" / "gate5" / "wire"


async def main() -> int:
    shutil.rmtree(OUT, ignore_errors=True)
    OUT.mkdir(parents=True)
    cfg = load_config("default")
    stack = make_stack(cfg, Path("/tmp/mao-wire"), {"MAO_WIRE_CAPTURE_DIR": str(OUT), "MAO_TRACE_DIR": str(OUT / "traces")})
    try:
        stack.start_redis()
        stack.start_mcp()
        stack.start_agents()
        stack.py("coord", "orchestrator.coordinator", "--namespace", "wire")
        stack.py("w1", "orchestrator.worker", "--namespace", "wire", "--worker-id", "wire-w1")
        r = aioredis.from_url(cfg.redis_url, decode_responses=True)
        q = RedisQueue(r, "wire", cfg)
        await q.delete_namespace()
        task = TaskInput.model_validate(json.loads((REPO_ROOT / "fixtures/dev/tasks.json").read_text())["tasks"][0])
        await Coordinator(q, cfg).submit("wire-run", task)
        for _ in range(300):
            run = await q.get_run("wire-run")
            if run["status"] != "running":
                break
            await asyncio.sleep(0.05)
        snap = await q.snapshot()
        (OUT / "snapshot.json").write_text(json.dumps(snap, indent=1))
        print(run["status"])
        await q.delete_namespace()
        await r.aclose()
        return 0 if run["status"] == "succeeded" else 1
    finally:
        stack.stop_all()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
