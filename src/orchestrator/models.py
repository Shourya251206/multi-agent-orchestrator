"""Typed records and role payload schemas.

Redis is the job authority; these models describe what is stored there and what crosses
A2A. Every agent output is validated against its role schema by the worker before commit.
"""

from __future__ import annotations

import hashlib
import json
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

ROLES = ("planner", "researcher", "coder", "verifier")
Role = Literal["planner", "researcher", "coder", "verifier"]


class JobState(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class RunStatus(StrEnum):
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


def canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def payload_hash(obj: Any) -> str:
    return sha256_hex(canonical_json(obj))


# ---------------------------------------------------------------- task fixtures


class BackoffParams(BaseModel):
    model_config = ConfigDict(extra="forbid")
    base_ms: int = Field(ge=1, le=60_000)
    cap_ms: int = Field(ge=1, le=600_000)
    attempts: int = Field(ge=1, le=20)


class TaskInput(BaseModel):
    """A synthetic, non-confidential workload item from fixtures/{dev,eval}/tasks.json."""

    model_config = ConfigDict(extra="forbid")
    task_id: str = Field(pattern=r"^[a-z0-9\-]{1,40}$")
    title: str = Field(max_length=200)
    kind: Literal["backoff_table"]
    params: BackoffParams
    query: str = Field(max_length=200)
    # Visible scripted-backend behaviour knob: number of initial candidate revisions in which
    # the ScriptedBackend coder deliberately omits the cap (exercises the verifier loop).
    scripted_flawed_revisions: int = Field(default=0, ge=0, le=5)


# ---------------------------------------------------------------- role outputs


class PlanOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_id: str
    kind: Literal["backoff_table"]
    steps: list[str] = Field(min_length=1, max_length=6)
    params: BackoffParams
    research_query: str = Field(max_length=200)
    rubric_id: str = Field(pattern=r"^[a-z0-9\-:]{1,80}$")
    backend: str


class Reference(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=r"^REF-[0-9]{3}$")
    title: str = Field(max_length=200)
    fact: str = Field(max_length=500)


class FindingsOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    query: str
    references: list[Reference] = Field(min_length=1, max_length=5)
    mcp_calls: list[dict[str, Any]] = Field(max_length=10)
    backend: str


class TableRow(BaseModel):
    model_config = ConfigDict(extra="forbid")
    attempt: int = Field(ge=1, le=20)
    delay_ms: int = Field(ge=0, le=600_000)


class CandidateOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_id: str
    revision: int = Field(ge=0, le=5)
    params: BackoffParams
    formula: str = Field(max_length=200)
    table: list[TableRow] = Field(min_length=1, max_length=20)
    citations: list[str] = Field(min_length=1, max_length=5)
    assumptions: list[str] = Field(max_length=5)
    backend: str


class Check(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str
    passed: bool
    detail: str = Field(max_length=300)


class VerdictOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    accepted: bool
    rubric_id: str
    revision: int
    checks: list[Check] = Field(min_length=1, max_length=10)
    mcp_calls: list[dict[str, Any]] = Field(max_length=10)
    backend: str

    @model_validator(mode="after")
    def _accepted_matches_checks(self) -> "VerdictOutput":
        # Gate 5 hardening: never trust a bare accepted flag; it must equal the conjunction of its checks.
        if self.accepted != all(c.passed for c in self.checks):
            raise ValueError("accepted flag inconsistent with checks")
        return self


OUTPUT_SCHEMAS: dict[str, type[BaseModel]] = {
    "planner": PlanOutput,
    "researcher": FindingsOutput,
    "coder": CandidateOutput,
    "verifier": VerdictOutput,
}


# ---------------------------------------------------------------- A2A request envelope


class AgentRequest(BaseModel):
    """The typed DataPart a worker sends to a role service over A2A."""

    model_config = ConfigDict(extra="forbid")
    job_id: str = Field(max_length=200)
    attempt: int = Field(ge=1, le=100)
    run_id: str = Field(max_length=100)
    role: Role
    revision: int = Field(default=0, ge=0, le=5)
    task: TaskInput
    deps: dict[str, dict[str, Any]] = Field(default_factory=dict, max_length=8)

    @field_validator("deps")
    @classmethod
    def _bounded(cls, v: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
        if len(canonical_json(v)) > 65536:
            raise ValueError("deps too large")
        return v


# ---------------------------------------------------------------- job specs


class JobSpec(BaseModel):
    """Immutable logical job definition; its canonical hash is stored at registration."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    job_id: str
    run_id: str
    role: Role
    revision: int = 0
    deps: tuple[str, ...] = ()

    def payload(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "run_id": self.run_id,
            "role": self.role,
            "revision": self.revision,
            "deps": list(self.deps),
        }

    def payload_hash(self) -> str:
        return payload_hash(self.payload())


def job_id_for(run_id: str, role: str, revision: int = 0) -> str:
    """Stable deterministic logical job ID: <run_id>:<role>:<revision>."""
    return f"{run_id}:{role}:{revision}"
