"""Gate 3: crash recovery and deterministic fault injection with REAL processes.

Process deaths are real SIGKILLs of child processes started by this test harness (exit status recorded);
"lost reply" is a simulated exception raised AFTER the Redis commit was applied, and is labelled as such.
Each test writes a fault plan BEFORE submitting and checks fault_observed afterwards.
"""

from __future__ import annotations

import asyncio
import copy
import json
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

import pytest
import redis.asyncio as aioredis

from orchestrator.audit import audit
from orchestrator.config import REPO_ROOT, load_config
from orchestrator.coordinator import Coordinator
from orchestrator.faults import (AGENT_BOUNDARY, WORKER_AFTER_CLAIM, WORKER_AFTER_COMMIT, WORKER_AFTER_REMOTE,
                                 WORKER_COMMIT_REPLY, FaultPlan, read_observed)
from orchestrator.models import JobSpec, TaskInput
from orchestrator.queue import RedisQueue

pytestmark = [pytest.mark.e2e, pytest.mark.gate("gate3")]


def evs(snap, job_id, types=None):
    return [e for e in snap["events"] if e.get("job_id") == job_id and (types is None or e["type"] in types)]


async def snap_of(e2e):
    return json.loads((e2e.evidence / "snapshot.json").read_text())


# ---------------------------------------------------------------- case 2: hung agent > RPC deadline
async def test_c02_hung_agent_timeout_then_retry_succeeds(e2e):
    run_id = f"{e2e.ns}-r"
    jid = f"{run_id}:researcher:0"
    e2e.plan("hang", {(jid, 1, AGENT_BOUNDARY): {"action": "hang", "seconds": 2.0}})
    e2e.start_coordinator()
    e2e.start_worker("w1")
    await e2e.submit(run_id, "dev-001")
    run = await e2e.wait_run(run_id)
    assert run["status"] == "succeeded"
    await asyncio.sleep(2.2)  # let the hung remote execution finish so its trace line exists
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]
    s = await snap_of(e2e)
    retry = evs(s, jid, {"retry_scheduled"})
    assert len(retry) == 1 and retry[0]["error_code"] == "timeout"
    assert (await e2e.q.get_job(jid))["committed_attempt"] == "2"
    assert e2e.commits(s["events"])[jid] == 1
    # the timed-out remote execution kept running and completed later: duplicate REMOTE execution, single commit
    assert e2e.remote_executions(run_id)[jid] == 2
    assert [o["action"] for o in e2e.observed()] == ["hang"]


# ---------------------------------------------------------------- case 3: transient error + observed backoff
async def test_c03_transient_error_backoff_then_success(e2e):
    run_id = f"{e2e.ns}-r"
    jid = f"{run_id}:coder:0"
    e2e.plan("transient", {(jid, 1, AGENT_BOUNDARY): {"action": "transient_error"}})
    e2e.start_coordinator()
    e2e.start_worker("w1")
    await e2e.submit(run_id, "dev-001")
    assert (await e2e.wait_run(run_id))["status"] == "succeeded"
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]
    s = await snap_of(e2e)
    retry = evs(s, jid, {"retry_scheduled"})[0]
    claim2 = [e for e in evs(s, jid, {"claimed"}) if e["attempt"] == "2"][0]
    observed_delay = int(claim2["ts_ms"]) - int(retry["ts_ms"])
    assert retry["error_code"] == "agent_failed" and int(retry["delay_ms"]) == e2e.cfg.backoff_base_ms
    assert e2e.cfg.backoff_base_ms <= observed_delay < e2e.cfg.backoff_base_ms + 250
    (e2e.evidence / "observed_backoff.json").write_text(json.dumps(
        {"scheduled_delay_ms": int(retry["delay_ms"]), "observed_claim_after_error_ms": observed_delay}))


# ---------------------------------------------------------------- case 4: worker killed after claim
async def test_c04_worker_sigkill_after_claim_reaper_recovers(e2e):
    run_id = f"{e2e.ns}-r"
    jid = f"{run_id}:coder:0"
    e2e.plan("kill-after-claim", {(jid, 1, WORKER_AFTER_CLAIM): {"action": "barrier"}})
    e2e.start_coordinator()
    w1 = e2e.start_worker("w1")
    await e2e.submit(run_id, "dev-001")
    info = await e2e.wait_barrier(jid, 1, WORKER_AFTER_CLAIM)
    assert info["pid"] == w1.pid
    t_kill = time.time()
    assert e2e.kill("worker-w1") == -signal.SIGKILL
    e2e.start_worker("w2")
    run = await e2e.wait_run(run_id)
    assert run["status"] == "succeeded"
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]
    s = await snap_of(e2e)
    reaped = evs(s, jid, {"retry_scheduled"})
    assert len(reaped) == 1 and reaped[0].get("by") == "reaper" and reaped[0]["error_code"] == "lease_expired"
    assert (await e2e.q.get_job(jid))["committed_attempt"] == "2"
    assert e2e.remote_executions(run_id)[jid] == 1  # attempt 1 died before calling the agent
    commit = evs(s, jid, {"committed"})[0]
    (e2e.evidence / "recovery.json").write_text(json.dumps({"killed_pid": w1.pid, "exit": -9,
                                                            "time_to_recovery_ms": int(commit["ts_ms"]) - int(t_kill * 1000)}))


# ---------------------------------------------------------------- case 5: worker killed after remote success, before commit
async def test_c05_worker_sigkill_after_remote_before_commit(e2e):
    run_id = f"{e2e.ns}-r"
    jid = f"{run_id}:verifier:0"
    e2e.plan("kill-after-remote", {(jid, 1, WORKER_AFTER_REMOTE): {"action": "barrier"}})
    e2e.start_coordinator()
    e2e.start_worker("w1")
    await e2e.submit(run_id, "dev-001")
    await e2e.wait_barrier(jid, 1, WORKER_AFTER_REMOTE)
    assert e2e.kill("worker-w1") == -9
    e2e.start_worker("w2")
    assert (await e2e.wait_run(run_id))["status"] == "succeeded"
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]
    s = await snap_of(e2e)
    assert e2e.remote_executions(run_id)[jid] == 2  # remote work happened twice
    assert e2e.commits(s["events"])[jid] == 1  # one authoritative commit
    assert rep["duplicate_authoritative_commits"] == 0


# ---------------------------------------------------------------- case 6 (coordinator running): kill after commit
async def test_c06_worker_sigkill_after_commit_live_reconciler_creates_successor_once(e2e):
    run_id = f"{e2e.ns}-r"
    jid = f"{run_id}:coder:0"
    e2e.plan("kill-after-commit", {(jid, 1, WORKER_AFTER_COMMIT): {"action": "barrier"}})
    e2e.start_coordinator()
    e2e.start_worker("w1")
    await e2e.submit(run_id, "dev-001")
    await e2e.wait_barrier(jid, 1, WORKER_AFTER_COMMIT)
    assert e2e.kill("worker-w1") == -9
    await e2e.wait_job_state(f"{run_id}:verifier:0", {"pending"})  # periodic reconciler, not the dead worker
    e2e.start_worker("w2")
    assert (await e2e.wait_run(run_id))["status"] == "succeeded"
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]
    s = await snap_of(e2e)
    assert len(evs(s, f"{run_id}:verifier:0", {"registered"})) == 1


# ---------------------------------------------------------------- case 7: lost commit reply (simulated)
async def test_c07_lost_commit_reply_replay_sees_existing_result(e2e):
    run_id = f"{e2e.ns}-r"
    jid = f"{run_id}:planner:0"
    e2e.plan("lost-reply", {(jid, 1, WORKER_COMMIT_REPLY): {"action": "lose_reply"}})
    e2e.start_coordinator()
    e2e.start_worker("w1")
    await e2e.submit(run_id, "dev-001")
    assert (await e2e.wait_run(run_id))["status"] == "succeeded"
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]
    s = await snap_of(e2e)
    assert e2e.commits(s["events"])[jid] == 1
    tr = [t for t in e2e.traces("worker", run_id) if t.get("job_id") == jid]
    assert any(t["event"] == "commit_reply_lost" for t in tr)
    assert [t["status"] for t in tr if t["event"] == "commit"] == ["already_completed"]
    assert e2e.observed()[0]["applied_status"] == "committed"


# ---------------------------------------------------------------- case 8: stale attempt returns after replacement completed
async def test_c08_stale_attempt_after_replacement_is_fenced(e2e):
    run_id = f"{e2e.ns}-r"
    jid = f"{run_id}:verifier:0"
    e2e.plan("stale", {(jid, 1, WORKER_AFTER_REMOTE): {"action": "barrier"}})
    e2e.start_coordinator()
    e2e.start_worker("w1")
    await e2e.submit(run_id, "dev-001")
    await e2e.wait_barrier(jid, 1, WORKER_AFTER_REMOTE)  # w1 holds a valid result, paused (process alive)
    e2e.start_worker("w2")
    await e2e.wait_job_state(jid, {"completed"})  # lease expired, reaped, attempt 2 committed by w2
    job = await e2e.q.get_job(jid)
    assert job["committed_attempt"] == "2"
    e2e.release_barrier(jid, 1, WORKER_AFTER_REMOTE)  # stale attempt 1 now tries to commit
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        tr = [t for t in e2e.traces("worker", run_id) if t.get("job_id") == jid and t["event"] == "commit" and t["attempt"] == 1]
        if tr:
            break
        await asyncio.sleep(0.05)
    assert tr and tr[0]["status"] == "conflict_terminal"
    after = await e2e.q.get_job(jid)
    assert after["result_hash"] == job["result_hash"] and after["committed_attempt"] == "2"
    assert (await e2e.wait_run(run_id))["status"] == "succeeded"
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]
    s = await snap_of(e2e)
    assert any(e["reason"] == "conflict_terminal" for e in evs(s, jid, {"commit_rejected"}))


async def test_c08b_stale_attempt_before_reaper_lease_expired(e2e):
    """Late result after lease expiry but BEFORE any reaper ran: rejected by the lease check in complete."""
    run_id = f"{e2e.ns}-r"
    jid = f"{run_id}:planner:0"
    e2e.plan("late", {(jid, 1, WORKER_AFTER_REMOTE): {"action": "barrier"}})
    e2e.start_worker("w1")  # deliberately NO coordinator/reaper yet
    await e2e.submit(run_id, "dev-001")
    await e2e.wait_barrier(jid, 1, WORKER_AFTER_REMOTE)
    await asyncio.sleep(e2e.cfg.lease_ms / 1000 + 0.3)
    assert (await e2e.q.get_job(jid))["state"] == "running"
    e2e.release_barrier(jid, 1, WORKER_AFTER_REMOTE)
    await asyncio.sleep(0.5)
    tr = [t for t in e2e.traces("worker", run_id) if t.get("job_id") == jid and t["event"] == "commit"]
    assert tr and tr[0]["status"] == "lease_expired"
    assert (await e2e.q.get_job(jid))["state"] == "running"  # nothing committed
    e2e.start_coordinator()  # reaper recovers; attempt 2 succeeds
    assert (await e2e.wait_run(run_id))["status"] == "succeeded"
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]
    assert rep["stale_or_expired_commit_rejections"] >= 1


# ---------------------------------------------------------------- case 12: repeated timeouts -> exactly max attempts
async def test_c12_repeated_timeouts_exhaust_to_failed(e2e):
    run_id = f"{e2e.ns}-r"
    jid = f"{run_id}:planner:0"
    e2e.plan("always-hang", {(jid, k, AGENT_BOUNDARY): {"action": "hang", "seconds": 1.0} for k in (1, 2, 3)})
    e2e.start_coordinator()
    e2e.start_worker("w1")
    await e2e.submit(run_id, "dev-001")
    run = await e2e.wait_run(run_id)
    job = await e2e.q.get_job(jid)
    assert run["status"] == "failed" and job["failure_reason"] == "exhausted:timeout" and job["attempt_count"] == "3"
    await asyncio.sleep(1.2)
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]
    s = await snap_of(e2e)
    assert jid in s["indexes"]["failed"] and not s["indexes"].get("running")
    assert len(evs(s, jid, {"claimed"})) == 3
    assert f"{run_id}:researcher:0" not in await e2e.q.run_job_ids(run_id)
    assert len(e2e.observed()) == 3


# ---------------------------------------------------------------- case 14: kill/restart a real agent service
async def test_c14_agent_service_sigkill_and_restart(e2e, services):
    run_id = f"{e2e.ns}-r"
    jid = f"{run_id}:coder:0"
    env = {"MAO_CFG_MAX_ATTEMPTS": "6", "MAO_CFG_BACKOFF_BASE_MS": "400", "MAO_CFG_BACKOFF_CAP_MS": "2000"}
    cfg6 = load_config("test", max_attempts=6, backoff_base_ms=400, backoff_cap_ms=2000)
    stack = services["stack"]
    old_pid = stack.procs["agent-coder"].pid
    assert stack.kill("agent-coder") == -9
    try:
        e2e.start_coordinator(extra_env=env)
        e2e.start_worker("w1", extra_env=env)
        await e2e.submit(run_id, "dev-001", coord=Coordinator(e2e.q, cfg6))
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            s = await e2e.q.snapshot()
            if evs(s, jid, {"retry_scheduled"}):
                break
            await asyncio.sleep(0.05)
        first = evs(s, jid, {"retry_scheduled"})[0]
        assert first["error_code"] in ("connection", "a2a_client_error")
    finally:
        stack.start_agent("coder")  # restart the real service process
    new_pid = stack.procs["agent-coder"].pid
    assert new_pid != old_pid
    assert (await e2e.wait_run(run_id, timeout=30))["status"] == "succeeded"
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]
    (e2e.evidence / "agent_restart.json").write_text(json.dumps({
        "old_pid": old_pid, "new_pid": new_pid, "kill_exit": -9, "config_overrides": env,
        "coder_attempts": (await e2e.q.get_job(jid))["attempt_count"],
        "first_error": first["error_code"]}))


# ---------------------------------------------------------------- case 15: Redis process restart on same storage
@pytest.mark.parametrize("fsync", ["always", "everysec"])
async def test_c15_redis_sigkill_restart_same_aof(fsync, tmp_path):
    exe = shutil.which("redis-server")
    with socket.socket() as so:
        so.bind(("127.0.0.1", 0))
        port = so.getsockname()[1]
    d = tmp_path / "redis"
    d.mkdir()
    argv = [exe, "--port", str(port), "--bind", "127.0.0.1", "--dir", str(d), "--appendonly", "yes",
            "--appendfsync", fsync, "--maxmemory-policy", "noeviction", "--save", ""]

    def start():
        p = subprocess.Popen(argv, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
        for _ in range(200):
            try:
                socket.create_connection(("127.0.0.1", port), 0.1).close()
                return p
            except OSError:
                time.sleep(0.02)
        raise TimeoutError

    p1 = start()
    cfg = load_config("test")
    r = aioredis.from_url(f"redis://127.0.0.1:{port}/0", decode_responses=True)
    q = RedisQueue(r, "persist", cfg)
    for i in range(3):
        await q.register(JobSpec(job_id=f"p{i}:planner:0", run_id=f"p{i}", role="planner"))
    c0 = await q.claim("planner", "w")
    await q.complete(c0, {"v": "committed-before-crash"})
    c1 = await q.claim("planner", "w", lease_ms=200)  # running at crash time
    before = await q.snapshot()
    info = await r.info("persistence")
    if fsync == "everysec":
        await asyncio.sleep(1.5)  # everysec: give the background fsync a chance; loss window documented
    await r.aclose()
    p1.send_signal(signal.SIGKILL)
    rc = p1.wait(5)
    p2 = start()
    r2 = aioredis.from_url(f"redis://127.0.0.1:{port}/0", decode_responses=True)
    q2 = RedisQueue(r2, "persist", cfg)
    after = await q2.snapshot()
    states_before = {k: v["state"] for k, v in before["jobs"].items()}
    states_after = {k: v["state"] for k, v in after["jobs"].items()}
    await asyncio.sleep(0.3)
    reaped = await q2.reap()
    rep = audit(await q2.snapshot())
    out = {"appendfsync": fsync, "kill_exit": rc, "aof_info_before": {k: info.get(k) for k in ("aof_enabled", "aof_last_write_status")},
           "states_before": states_before, "states_after_restart": states_after, "reaped_after_restart": reaped,
           "audit_ok": rep["ok"], "violations": rep["violations"],
           "note": "single host, process SIGKILL only; not a power-loss or disk-failure test"}
    ev = Path(__file__).resolve().parents[2] / "results" / "gate3" / f"test_c15_redis_restart_{fsync}"
    ev.mkdir(parents=True, exist_ok=True)
    (ev / "redis_restart.json").write_text(json.dumps(out, indent=1))
    await r2.aclose()
    p2.terminate()
    p2.wait(5)
    assert rc == -9
    assert states_after == states_before
    assert json.loads(after["jobs"]["p0:planner:0"]["result"]) == {"v": "committed-before-crash"}
    assert (c1.job_id, "retry") in reaped and rep["ok"], rep["violations"]


# ---------------------------------------------------------------- case 16: repeated seeded plans
async def test_c16_same_seed_same_normalised_choices(services):
    """Two executions in separate namespaces with identical run ids + seed: same plan entries, same observed
    fault choices, same final states and attempt counts. Wall-clock ordering is NOT compared."""
    cfg = services["cfg"]
    stack = services["stack"]
    fault_dir = services["fault_dir"]
    seed = 1607
    run_ids = [f"seedrun-{uuid.uuid4().hex[:4]}-{i}" for i in range(3)]
    jobs = [f"{r}:{role}:0" for r in run_ids for role in ("planner", "researcher", "coder", "verifier")]
    rules = [{"boundary": AGENT_BOUNDARY, "attempt": 1, "rate": 0.35, "action": "transient_error"}]
    plan_a = FaultPlan.seeded("seed-a", seed, jobs, rules)
    plan_b = FaultPlan.seeded("seed-b", seed, list(reversed(jobs)), rules)
    assert plan_a.entries == plan_b.entries and plan_a.entries
    plan_a.save(fault_dir)
    rconn = aioredis.from_url(cfg.redis_url, decode_responses=True)
    outcomes = []
    for tag in ("a", "b"):
        ns = f"seed{tag}-{uuid.uuid4().hex[:4]}"
        q = RedisQueue(rconn, ns, cfg)
        coord = Coordinator(q, cfg)
        n_obs = len(read_observed(fault_dir))
        names = [f"{ns}-coord", f"{ns}-w1"]
        stack.py(names[0], "orchestrator.coordinator", "--namespace", ns)
        stack.py(names[1], "orchestrator.worker", "--namespace", ns, "--worker-id", f"{ns}-w1")
        task = TaskInput.model_validate(next(t for t in json.loads((REPO_ROOT / "fixtures/dev/tasks.json").read_text())["tasks"]
                                             if t["task_id"] == "dev-001"))
        for rid in run_ids:
            await coord.submit(rid, task)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            runs = [await q.get_run(r) for r in run_ids]
            if all(x["status"] != "running" for x in runs):
                break
            await asyncio.sleep(0.1)
        snap = await q.snapshot()
        obs = read_observed(fault_dir)[n_obs:]
        outcomes.append({
            "runs": {r: snap["runs"][r]["status"] for r in run_ids},
            "jobs": {j: (v["state"], v["attempt_count"]) for j, v in snap["jobs"].items()},
            "observed": sorted((o["job_id"], o["attempt"], o["boundary"], o["action"]) for o in obs),
        })
        for n in names:
            stack.stop(n)
        await q.delete_namespace()
    await rconn.aclose()
    (fault_dir / "seed-a.plan.json").unlink()
    ev = Path(__file__).resolve().parents[2] / "results" / "gate3" / "test_c16_same_seed_same_normalised_choices"
    ev.mkdir(parents=True, exist_ok=True)
    (ev / "fault_plan.json").write_text(json.dumps(plan_a.to_json(), indent=1))
    (ev / "outcomes.json").write_text(json.dumps(outcomes, indent=1, default=list))
    assert outcomes[0] == outcomes[1]
    planned = sorted((k.split("|")[0], int(k.split("|")[1]), k.split("|")[2], v["action"]) for k, v in plan_a.entries.items())
    assert [tuple(x) for x in outcomes[0]["observed"]] == planned  # every planned fault actually triggered once


# ---------------------------------------------------------------- case 17: independent audit negative controls
async def test_c17_audit_negative_controls(e2e):
    e2e.start_coordinator()
    e2e.start_worker("w1")
    run_id = f"{e2e.ns}-r"
    await e2e.submit(run_id, "dev-002")  # includes a rejected revision
    assert (await e2e.wait_run(run_id))["status"] == "succeeded"
    rep = await e2e.finish()
    assert rep["ok"], rep["violations"]
    base = await snap_of(e2e)
    v0, c0 = f"{run_id}:verifier:0", f"{run_id}:coder:0"

    def dup_commit(s):
        e = next(x for x in s["events"] if x["type"] == "committed" and x["job_id"] == c0)
        s["events"].append(dict(e, stream_id="9999999999999-0"))

    def missing_job(s):
        del s["jobs"][c0]

    def stale_commit(s):
        e = next(x for x in s["events"] if x["type"] == "committed" and x["job_id"] == c0)
        e["token_digest"] = "deadbeef0000"

    def inconsistent_index(s):
        s["indexes"].setdefault("running", {})[c0] = 1

    def false_success(s):
        fj = s["runs"][run_id]["final_job_id"]
        res = json.loads(s["jobs"][fj]["result"])
        res["accepted"] = False
        s["jobs"][fj]["result"] = json.dumps(res)

    def success_on_rejected(s):
        s["runs"][run_id]["final_job_id"] = v0

    def stuck_after_terminal(s):
        s["jobs"][v0]["state"] = "pending"
        s["indexes"].setdefault(f"ready:verifier", {})[v0] = int(s["jobs"][v0]["next_run_at_ms"])

    controls = {"duplicate_commit_event": (dup_commit, None), "missing_job_record": (missing_job, None),
                "stale_token_commit": (stale_commit, None), "inconsistent_running_index": (inconsistent_index, None),
                "success_without_accepted_verifier": (false_success, None),
                "success_pointing_at_rejected_verdict": (success_on_rejected, None),
                "pending_job_after_terminal_run": (stuck_after_terminal, None),
                "expected_id_never_registered": (lambda s: None, [f"{run_id}:planner:0", f"{run_id}:ghost:0"])}
    results = {}
    for name, (mutate, expected_ids) in controls.items():
        s = copy.deepcopy(base)
        mutate(s)
        r = audit(s, expected_ids)
        results[name] = {"audit_ok": r["ok"], "violations": r["violations"][:5]}
    (e2e.evidence / "negative_controls.json").write_text(json.dumps(results, indent=1))
    assert all(not v["audit_ok"] for v in results.values()), {k: v for k, v in results.items() if v["audit_ok"]}
