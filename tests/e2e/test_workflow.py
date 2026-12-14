"""Gate 2: four-agent workflow over real A2A (every role) and real MCP (researcher + verifier)."""

from __future__ import annotations

import asyncio
import json

import pytest

from orchestrator.coordinator import GraphError
from orchestrator.faults import AGENT_BOUNDARY, WORKER_AFTER_COMMIT

pytestmark = [pytest.mark.e2e, pytest.mark.gate("gate2")]


def expected_table(params: dict) -> list[dict]:
    """Independent oracle (written separately from the MCP rubric and the scripted coder)."""
    out, delay = [], params["base_ms"]
    for attempt in range(1, params["attempts"] + 1):
        out.append({"attempt": attempt, "delay_ms": delay if delay < params["cap_ms"] else params["cap_ms"]})
        delay *= 2
    return out


def registered_counts(snap_events: list[dict]) -> dict[str, int]:
    c: dict[str, int] = {}
    for e in snap_events:
        if e["type"] == "registered":
            c[e["job_id"]] = c.get(e["job_id"], 0) + 1
    return c


async def test_clean_pipeline_all_roles_via_a2a_and_mcp(e2e):
    e2e.start_coordinator()
    e2e.start_worker("w1")
    e2e.start_worker("w2")
    run_id = f"{e2e.ns}-r1"
    await e2e.submit(run_id, "dev-001")
    run = await e2e.wait_run(run_id)
    assert run["status"] == "succeeded" and run["final_job_id"] == f"{run_id}:verifier:0"
    ids = [f"{run_id}:{r}:0" for r in ("planner", "researcher", "coder", "verifier")]
    rep = await e2e.finish(expected_job_ids=ids, expected_runs={run_id: {"status": "succeeded"}})
    assert rep["ok"], rep["violations"]
    # committed artifact vs independent expected output
    cand = json.loads((await e2e.q.get_job(f"{run_id}:coder:0"))["result"])
    assert cand["table"] == expected_table(e2e.tasks["dev-001"].params.model_dump())
    # every role really executed by its own A2A service process (agent-side traces)
    agent = e2e.traces("agent", run_id)
    assert {t["role"] for t in agent if t.get("outcome") == "completed"} == {"planner", "researcher", "coder", "verifier"}
    assert len({t["pid"] for t in agent}) == 4
    # worker-side: A2A task ids recorded and distinct from logical ids
    remote = [t for t in e2e.traces("worker", run_id) if t["event"] == "remote_ok"]
    assert {t["job_id"] for t in remote} == set(ids)
    assert all(t["a2a"]["a2a_task_id"] and t["a2a"]["a2a_task_id"] != t["job_id"] for t in remote)
    # researcher / verifier used MCP over HTTP
    found = json.loads((await e2e.q.get_job(f"{run_id}:researcher:0"))["result"])
    verdict = json.loads((await e2e.q.get_job(f"{run_id}:verifier:0"))["result"])
    assert [c["tool"] for c in found["mcp_calls"] if c["event"] == "call_tool"][0] == "search_reference"
    assert any(c.get("tool") == "check_artifact" for c in verdict["mcp_calls"])
    assert found["mcp_calls"][0]["protocol_version"] == "2025-11-25"
    snap = json.loads((e2e.evidence / "snapshot.json").read_text())
    assert set(registered_counts(snap["events"]).values()) == {1}


async def test_two_concurrent_submissions(e2e):
    e2e.start_coordinator()
    e2e.start_worker("w1")
    e2e.start_worker("w2")
    runs = {f"{e2e.ns}-a": "dev-001", f"{e2e.ns}-b": "dev-004"}
    await asyncio.gather(*(e2e.submit(r, t) for r, t in runs.items()))
    results = await asyncio.gather(*(e2e.wait_run(r) for r in runs))
    assert [x["status"] for x in results] == ["succeeded", "succeeded"]
    rep = await e2e.finish(expected_runs={r: {"status": "succeeded"} for r in runs})
    assert rep["ok"], rep["violations"]
    workers = {t["worker"] for t in e2e.traces("worker", e2e.ns) if t["event"] == "commit"}
    assert len(workers) == 2, f"expected both workers to commit something, got {workers}"


async def test_verifier_rejection_then_revision_accepted(e2e):
    e2e.start_coordinator()
    e2e.start_worker("w1")
    run_id = f"{e2e.ns}-r"
    await e2e.submit(run_id, "dev-002")  # scripted coder flaws revision 0 (visible fixture knob)
    run = await e2e.wait_run(run_id)
    assert run["status"] == "succeeded" and run["final_job_id"] == f"{run_id}:verifier:1"
    v0 = json.loads((await e2e.q.get_job(f"{run_id}:verifier:0"))["result"])
    assert v0["accepted"] is False and (await e2e.q.get_job(f"{run_id}:verifier:0"))["state"] == "completed"
    c1 = json.loads((await e2e.q.get_job(f"{run_id}:coder:1"))["result"])
    assert c1["table"] == expected_table(e2e.tasks["dev-002"].params.model_dump())
    assert json.loads((await e2e.q.get_job(f"{run_id}:coder:1"))["deps"])[-1] == f"{run_id}:verifier:0"
    rep = await e2e.finish(expected_runs={run_id: {"status": "succeeded"}})
    assert rep["ok"], rep["violations"]


async def test_revision_cap_terminates_run(e2e):
    e2e.start_coordinator()
    e2e.start_worker("w1")
    run_id = f"{e2e.ns}-r"
    await e2e.submit(run_id, "dev-003")  # 3 flawed revisions > max_revisions=2
    run = await e2e.wait_run(run_id)
    assert run["status"] == "failed" and run["reason"] == "revision_cap:2"
    ids = await e2e.q.run_job_ids(run_id)
    assert sorted(i for i in ids if ":coder:" in i) == [f"{run_id}:coder:{k}" for k in range(3)]
    assert f"{run_id}:coder:3" not in ids
    await asyncio.sleep(0.8)  # a further reconcile pass must not add anything
    assert await e2e.q.run_job_ids(run_id) == ids
    rep = await e2e.finish(expected_runs={run_id: {"status": "failed"}})
    assert rep["ok"], rep["violations"]


async def test_permanent_invalid_result_fails_without_retry(e2e):
    run_id = f"{e2e.ns}-r"
    e2e.plan("malformed", {(f"{run_id}:coder:0", 1, AGENT_BOUNDARY): {"action": "malformed_result"}})
    e2e.start_coordinator()
    e2e.start_worker("w1")
    await e2e.submit(run_id, "dev-001")
    run = await e2e.wait_run(run_id)
    job = await e2e.q.get_job(f"{run_id}:coder:0")
    assert run["status"] == "failed" and job["failure_reason"] == "permanent:malformed_result"
    assert job["attempt_count"] == "1"
    assert f"{run_id}:verifier:0" not in await e2e.q.run_job_ids(run_id)
    rep = await e2e.finish(expected_runs={run_id: {"status": "failed"}})
    assert rep["ok"], rep["violations"]
    assert len(e2e.observed()) == 1


async def test_agent_rejects_permanent_input(e2e):
    run_id = f"{e2e.ns}-r"
    e2e.plan("perm", {(f"{run_id}:researcher:0", 1, AGENT_BOUNDARY): {"action": "permanent_error"}})
    e2e.start_coordinator()
    e2e.start_worker("w1")
    await e2e.submit(run_id, "dev-001")
    run = await e2e.wait_run(run_id)
    job = await e2e.q.get_job(f"{run_id}:researcher:0")
    assert run["status"] == "failed" and job["failure_reason"] == "permanent:agent_rejected" and job["attempt_count"] == "1"
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]


async def test_duplicate_submission(e2e):
    run_id = f"{e2e.ns}-r"
    first = await e2e.submit(run_id, "dev-001")
    second = await e2e.submit(run_id, "dev-001")
    assert first["run"] == "created" and second["run"] == "exists" and second["actions"] == []
    with pytest.raises(GraphError):
        await e2e.submit(run_id, "dev-002")
    e2e.start_coordinator()
    e2e.start_worker("w1")
    assert (await e2e.wait_run(run_id))["status"] == "succeeded"
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]
    snap = json.loads((e2e.evidence / "snapshot.json").read_text())
    assert [e["type"] for e in snap["events"]].count("run_created") == 1


async def test_coordinator_restart_recovers_commit_before_successor(e2e):
    """Worker commits planner:0 then stops at a barrier BEFORE its fast-path reconcile; it is SIGKILLed.
    No coordinator is running. A freshly started coordinator's restart scan registers researcher:0 once."""
    run_id = f"{e2e.ns}-r"
    pid = f"{run_id}:planner:0"
    e2e.plan("after-commit", {(pid, 1, WORKER_AFTER_COMMIT): {"action": "barrier"}})
    await e2e.submit(run_id, "dev-001")
    w = e2e.start_worker("w1")
    info = await e2e.wait_barrier(pid, 1, WORKER_AFTER_COMMIT)
    assert info["pid"] == w.pid
    assert (await e2e.q.get_job(pid))["state"] == "completed"
    assert f"{run_id}:researcher:0" not in await e2e.q.run_job_ids(run_id)
    rc = e2e.kill("worker-w1")
    assert rc == -9
    # crash window is real: nothing advances without a reconciler
    await asyncio.sleep(0.5)
    assert f"{run_id}:researcher:0" not in await e2e.q.run_job_ids(run_id)
    e2e.start_coordinator("restarted")
    await e2e.wait_job_state(f"{run_id}:researcher:0", {"pending", "running", "completed"})
    e2e.start_worker("w2")
    run = await e2e.wait_run(run_id)
    assert run["status"] == "succeeded"
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]
    snap = json.loads((e2e.evidence / "snapshot.json").read_text())
    assert registered_counts(snap["events"])[f"{run_id}:researcher:0"] == 1
