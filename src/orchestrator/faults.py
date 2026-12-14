"""Seeded, test-only fault injection (off unless MAO_FAULT_DIR is set).

Selection is keyed by (run_seed, stable_job_id, attempt_number, boundary) through SHA-256, so the
chosen faults do not depend on scheduling order, Python's hash() randomisation or a global RNG.
A fixed seed reproduces the planned choices, not wall-clock ordering.

Plans are written as <dir>/<name>.plan.json BEFORE a run; components that actually trigger a
fault append a line to <dir>/observed.jsonl. Scheduled-but-untriggered faults are therefore
visible as plan entries without observations and must not be counted as recovered.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

AGENT_BOUNDARY = "agent.on_request"
WORKER_AFTER_CLAIM = "worker.after_claim"
WORKER_AFTER_REMOTE = "worker.after_remote"
WORKER_AFTER_COMMIT = "worker.after_commit"
WORKER_COMMIT_REPLY = "worker.commit_reply"

AGENT_ACTIONS = {"hang", "transient_error", "permanent_error", "malformed_result"}
WORKER_ACTIONS = {"barrier", "lose_reply"}
ALL_BOUNDARIES = {AGENT_BOUNDARY, WORKER_AFTER_CLAIM, WORKER_AFTER_REMOTE, WORKER_AFTER_COMMIT, WORKER_COMMIT_REPLY}


def fault_key(job_id: str, attempt: int, boundary: str) -> str:
    return f"{job_id}|{attempt}|{boundary}"


def unit_draw(seed: int | str, job_id: str, attempt: int, boundary: str, salt: str = "fault") -> float:
    """Deterministic uniform draw in [0,1) from a SHA-256 digest."""
    h = hashlib.sha256(f"{salt}|{seed}|{job_id}|{attempt}|{boundary}".encode()).digest()
    return int.from_bytes(h[:8], "big") / 2**64


def seeded_jitter_ms(seed: int | str, job_id: str, attempt: int, max_ms: int) -> int:
    if max_ms <= 0:
        return 0
    return int(unit_draw(seed, job_id, attempt, "jitter", salt="jitter") * (max_ms + 1))


@dataclass
class FaultPlan:
    name: str
    seed: int | str
    entries: dict[str, dict[str, Any]]

    def to_json(self) -> dict[str, Any]:
        return {"name": self.name, "seed": self.seed, "entries": dict(sorted(self.entries.items()))}

    def save(self, directory: Path) -> Path:
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / f"{self.name}.plan.json"
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.to_json(), indent=1, sort_keys=True))
        os.replace(tmp, path)
        return path

    @classmethod
    def explicit(cls, name: str, entries: dict[tuple[str, int, str], dict[str, Any]], seed: int | str = 0) -> "FaultPlan":
        for (_, _, b), a in entries.items():
            if b not in ALL_BOUNDARIES:
                raise ValueError(f"unknown boundary {b}")
            if a["action"] not in AGENT_ACTIONS | WORKER_ACTIONS:
                raise ValueError(f"unknown action {a['action']}")
        return cls(name, seed, {fault_key(j, n, b): a for (j, n, b), a in entries.items()})

    @classmethod
    def seeded(cls, name: str, seed: int | str, job_ids: list[str], rules: list[dict[str, Any]]) -> "FaultPlan":
        """rules: [{boundary, attempt, rate, action, ...params}] evaluated per job id."""
        entries: dict[str, dict[str, Any]] = {}
        for job_id in sorted(job_ids):
            for rule in rules:
                if rule.get("roles") and job_id.split(":")[-2] not in rule["roles"]:
                    continue
                if unit_draw(seed, job_id, rule["attempt"], rule["boundary"], salt=rule.get("salt", "fault")) < rule["rate"]:
                    params = {k: v for k, v in rule.items() if k not in {"boundary", "attempt", "rate", "roles", "salt"}}
                    entries[fault_key(job_id, rule["attempt"], rule["boundary"])] = params
        return cls(name, seed, entries)


class FaultInjector:
    """Reads every *.plan.json in MAO_FAULT_DIR (reloaded when files change)."""

    def __init__(self, directory: str | Path | None, component: str) -> None:
        self.dir = Path(directory) if directory else None
        self.component = component
        self._cache: dict[str, dict[str, Any]] = {}
        self._stamp: tuple = ()

    @classmethod
    def from_env(cls, component: str) -> "FaultInjector":
        return cls(os.environ.get("MAO_FAULT_DIR") or None, component)

    @property
    def enabled(self) -> bool:
        return self.dir is not None

    def _reload(self) -> None:
        assert self.dir is not None
        files = sorted(self.dir.glob("*.plan.json"))
        stamp = tuple((f.name, f.stat().st_mtime_ns) for f in files)
        if stamp == self._stamp:
            return
        merged: dict[str, dict[str, Any]] = {}
        for f in files:
            merged.update(json.loads(f.read_text())["entries"])
        self._cache, self._stamp = merged, stamp

    def lookup(self, job_id: str, attempt: int, boundary: str) -> dict[str, Any] | None:
        if not self.enabled:
            return None
        self._reload()
        return self._cache.get(fault_key(job_id, attempt, boundary))

    def observe(self, job_id: str, attempt: int, boundary: str, action: dict[str, Any], **extra: Any) -> None:
        if not self.enabled:
            return
        rec = {"ts_unix_ms": int(time.time() * 1000), "component": self.component, "pid": os.getpid(),
               "job_id": job_id, "attempt": attempt, "boundary": boundary, "action": action["action"], **extra}
        with open(self.dir / "observed.jsonl", "a") as fh:  # small O_APPEND lines
            fh.write(json.dumps(rec, sort_keys=True) + "\n")

    async def barrier(self, job_id: str, attempt: int, boundary: str, poll_s: float = 0.02) -> None:
        """Announce arrival, then wait for a release file. A test may SIGKILL us here instead."""
        assert self.dir is not None
        bdir = self.dir / "barriers"
        bdir.mkdir(exist_ok=True)
        stem = fault_key(job_id, attempt, boundary).replace("|", "__").replace(":", "_")
        (bdir / f"{stem}.reached").write_text(json.dumps({"pid": os.getpid(), "ts_unix_ms": int(time.time() * 1000)}))
        release = bdir / f"{stem}.release"
        while not release.exists():
            await asyncio.sleep(poll_s)


def barrier_paths(directory: Path, job_id: str, attempt: int, boundary: str) -> tuple[Path, Path]:
    stem = fault_key(job_id, attempt, boundary).replace("|", "__").replace(":", "_")
    return directory / "barriers" / f"{stem}.reached", directory / "barriers" / f"{stem}.release"


def read_observed(directory: Path) -> list[dict[str, Any]]:
    p = directory / "observed.jsonl"
    if not p.exists():
        return []
    return [json.loads(line) for line in p.read_text().splitlines() if line.strip()]
