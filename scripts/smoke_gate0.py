"""Gate 0 genuine protocol smoke. Starts REAL processes (redis-server, MCP server, 4 A2A agents),
talks to them over HTTP/TCP with the official SDK clients, and writes evidence to results/gate0/.
Outputs are from the ScriptedBackend (deterministic, not model generated)."""

from __future__ import annotations

import asyncio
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
from orchestrator.smoke import protocol_smoke
from orchestrator.models import OUTPUT_SCHEMAS, ROLES, job_id_for
from orchestrator.protocols.a2a_client import A2AGateway, AgentCallError
from orchestrator.protocols.mcp_client import MCPToolClient
from orchestrator.stack import make_stack

OUT = REPO_ROOT / "results" / "gate0"


def versions() -> dict:
    pk = ["a2a-sdk", "mcp", "mcp-types", "fastapi", "starlette", "uvicorn", "httpx", "redis", "hiredis", "pydantic",
          "protobuf", "google-genai", "pytest", "pytest-asyncio"]
    out = {p: md.version(p) for p in pk if _has(p)}
    out["python"] = sys.version
    out["platform"] = platform.platform()
    out["redis-server"] = subprocess.run(["redis-server", "--version"], capture_output=True, text=True).stdout.strip()
    docker = shutil.which("docker")
    out["docker"] = subprocess.run([docker, "version", "--format", "{{.Server.Version}}"], capture_output=True,
                                   text=True).stdout.strip() if docker else None
    return out


def _has(p: str) -> bool:
    try:
        md.version(p)
        return True
    except md.PackageNotFoundError:
        return False


async def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    cfg = load_config("default")
    stack = make_stack(cfg, Path("/tmp/mao-gate0"), {"MAO_TRACE_DIR": str(OUT / "agent_traces")})
    for f in (OUT / "agent_traces").glob("*.jsonl"):
        f.unlink()
    report: dict = {"started_utc": datetime.now(UTC).isoformat(), "versions": versions(), "checks": {}}
    ok = True
    try:
        stack.start_redis()
        stack.start_mcp()
        stack.start_agents()
        await protocol_smoke(cfg, report)
        report["processes"] = stack.manifest()["processes"]
        ok = all(v is True for v in report["checks"].values())
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        ok = False
    finally:
        stack.stop_all()
        report["stop_events"] = [e for e in stack.events if e["event"] == "stop"]
        report["finished_utc"] = datetime.now(UTC).isoformat()
        report["verdict"] = "PASS" if ok else "FAIL"
        (OUT / "smoke_report.json").write_text(json.dumps(report, indent=1, default=str))
        for p in (Path("/tmp/mao-gate0/logs")).glob("*.log"):
            shutil.copy(p, OUT / f"proc-{p.name}")
    print(json.dumps({"verdict": report["verdict"], "checks": report["checks"], "error": report.get("error")}, indent=1))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
