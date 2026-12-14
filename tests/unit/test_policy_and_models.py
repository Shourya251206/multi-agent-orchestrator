"""Unit tests: config guards, fault-plan determinism, schemas, rubric checks, scripted backend."""

from __future__ import annotations

import json

import pytest
from pydantic import ValidationError

from orchestrator.backends.scripted import ScriptedBackend
from orchestrator.config import load_config
from orchestrator.faults import AGENT_BOUNDARY, FaultPlan, seeded_jitter_ms, unit_draw
from orchestrator.models import AgentRequest, CandidateOutput, JobSpec, TaskInput, job_id_for
from orchestrator.protocols import tools_server as ts

TASK = {"task_id": "dev-002", "title": "t", "kind": "backoff_table",
        "params": {"base_ms": 100, "cap_ms": 400, "attempts": 5}, "query": "backoff cap", "scripted_flawed_revisions": 1}


def test_config_rejects_rpc_timeout_not_inside_lease():
    with pytest.raises(ValueError):
        load_config("default", rpc_timeout_ms=5000, lease_ms=5000)


def test_config_rejects_unknown_keys(tmp_path, monkeypatch):
    import orchestrator.config as c

    (tmp_path / "x.toml").write_text("max_atempts = 3\n")
    monkeypatch.setattr(c, "CONFIG_DIR", tmp_path)
    with pytest.raises(ValueError, match="unknown config keys"):
        c.load_config("x")


def test_default_config_values_are_the_documented_ones():
    cfg = load_config("default")
    assert (cfg.max_attempts, cfg.rpc_timeout_ms, cfg.lease_ms, cfg.backoff_base_ms, cfg.backoff_cap_ms) == (3, 2000, 5000, 200, 2000)


def test_seeded_fault_plan_is_order_independent_and_reproducible():
    ids = [job_id_for(f"run{i}", r) for i in range(20) for r in ("planner", "coder")]
    rules = [{"boundary": AGENT_BOUNDARY, "attempt": 1, "rate": 0.3, "action": "transient_error"}]
    a = FaultPlan.seeded("a", 7, ids, rules).entries
    b = FaultPlan.seeded("b", 7, list(reversed(ids)), rules).entries
    c = FaultPlan.seeded("c", 8, ids, rules).entries
    assert a == b and a != c and 0 < len(a) < len(ids)


def test_unit_draw_and_jitter_bounds():
    xs = [unit_draw(1, f"j{i}", 1, "b") for i in range(500)]
    assert all(0 <= x < 1 for x in xs) and 0.4 < sum(xs) / len(xs) < 0.6
    js = [seeded_jitter_ms(1, f"j{i}", 2, 50) for i in range(200)]
    assert min(js) >= 0 and max(js) <= 50 and seeded_jitter_ms(1, "j1", 2, 50) == seeded_jitter_ms(1, "j1", 2, 50)
    assert seeded_jitter_ms(1, "j1", 2, 0) == 0


def test_agent_request_schema_bounds():
    ok = {"job_id": "r:planner:0", "attempt": 1, "run_id": "r", "role": "planner", "task": TASK}
    AgentRequest.model_validate(ok)
    with pytest.raises(ValidationError):
        AgentRequest.model_validate({**ok, "role": "shell"})
    with pytest.raises(ValidationError):
        AgentRequest.model_validate({**ok, "extra": 1})
    with pytest.raises(ValidationError):
        AgentRequest.model_validate({**ok, "deps": {"x": {"blob": "y" * 70000}}})
    with pytest.raises(ValidationError):
        TaskInput.model_validate({**TASK, "params": {"base_ms": 1, "cap_ms": 2, "attempts": 99}})


def test_job_spec_hash_is_stable_and_payload_sensitive():
    a = JobSpec(job_id="r:coder:1", run_id="r", role="coder", revision=1, deps=("r:planner:0",))
    b = JobSpec(job_id="r:coder:1", run_id="r", role="coder", revision=1, deps=("r:planner:0",))
    c = JobSpec(job_id="r:coder:1", run_id="r", role="coder", revision=1, deps=("r:planner:0", "x"))
    assert a.payload_hash() == b.payload_hash() != c.payload_hash() and len(a.payload_hash()) == 64


async def _candidate(revision: int) -> dict:
    be = ScriptedBackend()
    task = TaskInput.model_validate(TASK)
    plan = await be.plan(task)
    findings = {"references": [{"id": "REF-001", "title": "a", "fact": "b"}, {"id": "REF-003", "title": "c", "fact": "d"}]}
    return await be.code(task, plan, findings, revision, None)


async def test_scripted_coder_flawed_then_correct():
    bad, good = await _candidate(0), await _candidate(1)
    assert max(r["delay_ms"] for r in bad["table"]) > 400  # cap intentionally omitted (visible knob)
    assert [r["delay_ms"] for r in good["table"]] == [100, 200, 400, 400, 400]
    CandidateOutput.model_validate(good)


async def test_rubric_accepts_correct_and_rejects_flaws():
    good = await _candidate(1)
    assert ts.check_artifact(good, "backoff-table:dev-002")["accepted"] is True
    bad = await _candidate(0)
    r = ts.check_artifact(bad, "backoff-table:dev-002")
    failed = {c["name"] for c in r["checks"] if not c["passed"]}
    assert r["accepted"] is False and {"table_matches_formula", "cap_respected"} <= failed
    wrong_params = json.loads(json.dumps(good))
    wrong_params["params"]["cap_ms"] = 999
    assert ts.check_artifact(wrong_params, "backoff-table:dev-002")["accepted"] is False
    fake_cite = {**good, "citations": ["REF-001", "REF-999"]}
    assert ts.check_artifact(fake_cite, "backoff-table:dev-002")["accepted"] is False
    assert ts.check_artifact({"nope": 1}, "backoff-table:dev-002")["checks"][0]["name"] == "schema"
    with pytest.raises(Exception):
        ts.check_artifact(good, "backoff-table:unknown-task")


def test_mcp_tool_bounds():
    with pytest.raises(Exception):
        ts.search_reference("x", 6)
    with pytest.raises(Exception):
        ts.get_reference("REF-1")
    assert ts.search_reference("capped exponential backoff", 2)["ids"][0] == "REF-001"


def test_gemini_backend_refuses_without_explicit_budget(monkeypatch):
    """No credentials/model/budget -> refuses before importing google-genai or touching the network."""
    import sys

    from orchestrator.backends.gemini import GeminiBackend

    for k in ("GEMINI_API_KEY", "MAO_GEMINI_MODEL", "MAO_GEMINI_MAX_CALLS"):
        monkeypatch.delenv(k, raising=False)
    sys.modules.pop("google.genai", None)
    with pytest.raises(RuntimeError, match="explicit, approved budget"):
        GeminiBackend()
    monkeypatch.setenv("GEMINI_API_KEY", "dummy-not-a-key")
    monkeypatch.setenv("MAO_GEMINI_MODEL", "some-model")
    with pytest.raises(RuntimeError):
        GeminiBackend()  # MAX_CALLS still 0
    assert "google.genai" not in sys.modules


def test_make_backend_default_is_scripted(monkeypatch):
    from orchestrator.agents.common import make_backend

    monkeypatch.delenv("MAO_BACKEND", raising=False)
    assert make_backend().name == "scripted"


def test_verdict_accepted_flag_must_match_checks():
    """Gate 5 regression: a verifier cannot report accepted=true while a check failed (or with no checks)."""
    from orchestrator.models import VerdictOutput

    base = {"rubric_id": "backoff-table:dev-001", "revision": 0, "mcp_calls": [], "backend": "x",
            "checks": [{"name": "a", "passed": True, "detail": ""}, {"name": "b", "passed": False, "detail": ""}]}
    with pytest.raises(ValidationError):
        VerdictOutput.model_validate({**base, "accepted": True})
    VerdictOutput.model_validate({**base, "accepted": False})
    with pytest.raises(ValidationError):
        VerdictOutput.model_validate({**base, "accepted": True, "checks": []})


def test_worker_rejects_output_for_a_different_task():
    from orchestrator.queue import Claim
    from orchestrator.worker import Worker

    task = TaskInput.model_validate(TASK)
    w = Worker.__new__(Worker)
    c = Claim("r:planner:0", 1, "t", 0, 0, {"revision": 0, "deps": []}, "r", "planner")
    good = {"task_id": "dev-002", "kind": "backoff_table", "steps": ["s"], "params": TASK["params"],
            "research_query": "q", "rubric_id": "backoff-table:dev-002", "backend": "scripted"}
    assert w._validate(c, good, task)["task_id"] == "dev-002"
    with pytest.raises(ValueError):
        w._validate(c, {**good, "params": {"base_ms": 1, "cap_ms": 1, "attempts": 1}}, task)
