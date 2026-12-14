"""Configuration. Values come from configs/*.toml; env vars override a few runtime knobs.

All durations are milliseconds unless the name says otherwise.
"""

from __future__ import annotations

import os
import tomllib
from dataclasses import asdict, dataclass, field, fields
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = REPO_ROOT / "configs"


@dataclass(frozen=True)
class Ports:
    planner: int = 8101
    researcher: int = 8102
    coder: int = 8103
    verifier: int = 8104
    mcp: int = 8110
    redis: int = 6390


@dataclass(frozen=True)
class Config:
    name: str = "default"
    max_attempts: int = 3  # including the initial attempt
    rpc_timeout_ms: int = 2000
    lease_ms: int = 5000
    reaper_interval_ms: int = 100
    reaper_batch: int = 50
    backoff_base_ms: int = 200
    backoff_cap_ms: int = 2000
    jitter_max_ms: int = 0  # seeded jitter, 0 = off
    poll_interval_ms: int = 50
    reconcile_interval_ms: int = 500
    max_revisions: int = 2  # revision coder jobs after the first candidate (3 candidates total)
    max_result_bytes: int = 65536
    host: str = "127.0.0.1"
    ports: Ports = field(default_factory=Ports)

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if self.rpc_timeout_ms >= self.lease_ms:
            raise ValueError("rpc_timeout_ms must be shorter than lease_ms (hard deadline inside lease)")
        if self.backoff_cap_ms < self.backoff_base_ms:
            raise ValueError("backoff_cap_ms must be >= backoff_base_ms")

    def agent_url(self, role: str) -> str:
        # Trusted, operator-configured endpoint (env override used by Compose); never from model output.
        return os.environ.get(f"MAO_AGENT_URL_{role.upper()}", f"http://{self.host}:{getattr(self.ports, role)}")

    @property
    def mcp_url(self) -> str:
        return os.environ.get("MAO_MCP_URL", f"http://{self.host}:{self.ports.mcp}/mcp")

    @property
    def redis_url(self) -> str:
        return os.environ.get("MAO_REDIS_URL", f"redis://{self.host}:{self.ports.redis}/0")

    def to_dict(self) -> dict:
        return asdict(self)


def load_config(name: str | None = None, **overrides) -> Config:
    """Load configs/<name>.toml (default: $MAO_CONFIG or 'default')."""
    name = name or os.environ.get("MAO_CONFIG", "default")
    path = CONFIG_DIR / f"{name}.toml"
    data = tomllib.loads(path.read_text()) if path.exists() else {}
    ports = Ports(**data.pop("ports", {}))
    known = {f.name for f in fields(Config)}
    unknown = set(data) - known
    if unknown:
        raise ValueError(f"unknown config keys in {path}: {sorted(unknown)}")
    # Test/operator overrides: MAO_CFG_<KEY>=<int>, e.g. MAO_CFG_MAX_ATTEMPTS=6 (recorded in evidence when used).
    for f in fields(Config):
        env = os.environ.get(f"MAO_CFG_{f.name.upper()}")
        if env is not None and f.name not in ("name", "host", "ports"):
            data[f.name] = int(env)
    data.update(overrides)
    data.setdefault("name", name)
    return Config(ports=ports, **{k: v for k, v in data.items() if k != "ports"})
