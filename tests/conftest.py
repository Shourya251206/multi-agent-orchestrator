"""Shared fixtures. Integration tests use a REAL redis-server child process (never fakeredis)."""

from __future__ import annotations

import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

import pytest
import pytest_asyncio
import redis.asyncio as aioredis

from orchestrator.config import load_config
from orchestrator.queue import RedisQueue


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def redis_server():
    exe = shutil.which("redis-server")
    if not exe:
        pytest.skip("redis-server not installed")
    port = free_port()
    d = Path(tempfile.mkdtemp(prefix="mao-redis-"))
    p = subprocess.Popen([exe, "--port", str(port), "--bind", "127.0.0.1", "--dir", str(d), "--appendonly", "yes",
                          "--appendfsync", "everysec", "--maxmemory-policy", "noeviction", "--save", ""],
                         stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    for _ in range(200):
        try:
            socket.create_connection(("127.0.0.1", port), 0.1).close()
            break
        except OSError:
            time.sleep(0.02)
    yield {"url": f"redis://127.0.0.1:{port}/0", "port": port, "pid": p.pid, "dir": d}
    p.terminate()
    p.wait(5)
    shutil.rmtree(d, ignore_errors=True)


@pytest_asyncio.fixture
async def rconn(redis_server):
    r = aioredis.from_url(redis_server["url"], decode_responses=True)
    yield r
    await r.aclose()


@pytest.fixture
def test_cfg():
    return load_config("test")


@pytest_asyncio.fixture
async def queue(rconn, test_cfg):
    ns = f"t-{uuid.uuid4().hex[:10]}"
    q = RedisQueue(rconn, ns, test_cfg)
    yield q
    await q.delete_namespace()
