"""Local process supervisor for tests/scripts: real redis-server + MCP server + 4 agent services
(+ optional coordinator/workers), each its own OS process. Only processes started here are ever
signalled; PIDs and exit codes are recorded."""

from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

from orchestrator.config import REPO_ROOT, Config
from orchestrator.models import ROLES


def port_free(port: int, host: str = "127.0.0.1") -> bool:
    with socket.socket() as s:
        return s.connect_ex((host, port)) != 0


@dataclass
class Proc:
    name: str
    popen: subprocess.Popen
    log: Path
    argv: list[str]

    @property
    def pid(self) -> int:
        return self.popen.pid

    def info(self) -> dict[str, Any]:
        return {"name": self.name, "pid": self.pid, "argv": self.argv[1:], "returncode": self.popen.poll(),
                "log": str(self.log)}


@dataclass
class Stack:
    cfg: Config
    workdir: Path
    env: dict[str, str]
    procs: dict[str, Proc] = field(default_factory=dict)
    events: list[dict[str, Any]] = field(default_factory=list)

    # ------------------------------------------------------------------ helpers
    def _spawn(self, name: str, argv: list[str], extra_env: dict[str, str] | None = None) -> Proc:
        log = self.workdir / "logs" / f"{name}.log"
        log.parent.mkdir(parents=True, exist_ok=True)
        env = {**self.env, **(extra_env or {})}
        fh = open(log, "ab")
        p = subprocess.Popen(argv, stdout=fh, stderr=subprocess.STDOUT, env=env, cwd=REPO_ROOT,
                             start_new_session=True)
        proc = Proc(name, p, log, argv)
        self.procs[name] = proc
        self.events.append({"event": "spawn", "name": name, "pid": p.pid, "ts_unix_ms": int(time.time() * 1000)})
        return proc

    def py(self, name: str, module: str, *args: str, extra_env: dict[str, str] | None = None) -> Proc:
        return self._spawn(name, [sys.executable, "-m", module, *args], extra_env)

    def start_redis(self, appendfsync: str = "everysec") -> Proc:
        rdir = self.workdir / "redis"
        rdir.mkdir(parents=True, exist_ok=True)
        exe = shutil.which("redis-server")
        if not exe:
            raise RuntimeError("redis-server not found on PATH")
        argv = [exe, "--port", str(self.cfg.ports.redis), "--bind", "127.0.0.1", "--dir", str(rdir),
                "--appendonly", "yes", "--appendfsync", appendfsync, "--maxmemory-policy", "noeviction",
                "--save", "", "--protected-mode", "yes"]
        p = self._spawn("redis", argv)
        self.wait_tcp(self.cfg.ports.redis, "redis")
        return p

    def start_mcp(self) -> Proc:
        p = self.py("mcp", "orchestrator.protocols.tools_server", "--port", str(self.cfg.ports.mcp))
        self.wait_tcp(self.cfg.ports.mcp, "mcp")
        return p

    def start_agent(self, role: str) -> Proc:
        port = getattr(self.cfg.ports, role)
        p = self.py(f"agent-{role}", f"orchestrator.agents.{role}", "--port", str(port))
        self.wait_http(f"http://127.0.0.1:{port}/healthz", f"agent-{role}")
        return p

    def start_agents(self) -> None:
        procs = []
        for role in ROLES:
            port = getattr(self.cfg.ports, role)
            procs.append((role, self.py(f"agent-{role}", f"orchestrator.agents.{role}", "--port", str(port))))
        for role, _ in procs:
            self.wait_http(f"http://127.0.0.1:{getattr(self.cfg.ports, role)}/healthz", f"agent-{role}")

    def wait_tcp(self, port: int, name: str, timeout_s: float = 20) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if not port_free(port):
                return
            self._check_alive(name)
            time.sleep(0.05)
        raise TimeoutError(f"{name} did not open port {port}")

    def wait_http(self, url: str, name: str, timeout_s: float = 30) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            try:
                if httpx.get(url, timeout=0.5).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            self._check_alive(name)
            time.sleep(0.1)
        raise TimeoutError(f"{name} not healthy at {url}")

    def _check_alive(self, name: str) -> None:
        p = self.procs.get(name)
        if p and p.popen.poll() is not None:
            raise RuntimeError(f"{name} exited rc={p.popen.returncode}; see {p.log}:\n{p.log.read_text()[-2000:]}")

    # ------------------------------------------------------------------ signals (owned children only)
    def kill(self, name: str, sig: int = signal.SIGKILL, timeout_s: float = 10) -> int:
        p = self.procs[name]
        if p.popen.poll() is None:
            os.kill(p.pid, sig)
        rc = p.popen.wait(timeout=timeout_s)
        self.events.append({"event": "signal", "name": name, "pid": p.pid, "signal": int(sig), "returncode": rc,
                            "ts_unix_ms": int(time.time() * 1000)})
        return rc

    def stop(self, name: str) -> int | None:
        p = self.procs.get(name)
        if not p:
            return None
        if p.popen.poll() is None:
            p.popen.send_signal(signal.SIGTERM)
            try:
                p.popen.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.popen.kill()
                p.popen.wait()
        self.events.append({"event": "stop", "name": name, "pid": p.pid, "returncode": p.popen.returncode,
                            "ts_unix_ms": int(time.time() * 1000)})
        return p.popen.returncode

    def stop_all(self) -> None:
        for name in reversed(list(self.procs)):
            self.stop(name)

    def manifest(self) -> dict[str, Any]:
        return {"processes": [p.info() for p in self.procs.values()], "events": self.events,
                "ports": self.cfg.ports.__dict__, "config": self.cfg.name}

    def write_manifest(self, path: Path) -> None:
        path.write_text(json.dumps(self.manifest(), indent=1))


def make_stack(cfg: Config, workdir: Path, extra_env: dict[str, str] | None = None) -> Stack:
    workdir.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env.update({"MAO_CONFIG": cfg.name, "MAO_REDIS_URL": cfg.redis_url, "PYTHONUNBUFFERED": "1"})
    env.update(extra_env or {})
    return Stack(cfg, workdir, env)
