"""Gate 1: real-Redis tests of the Lua job state machine (no fakeredis, no mocks).

Timing-sensitive assertions use Redis TIME values returned by the scripts themselves plus generous
tolerances; nothing asserts a constant that the code under test merely echoes.
"""

from __future__ import annotations

import asyncio
import json
import multiprocessing as mp
import time
import uuid

import pytest
import redis.asyncio as aioredis

from orchestrator.audit import audit
from orchestrator.config import load_config
from orchestrator.models import JobSpec
from orchestrator.queue import RedisQueue

pytestmark = pytest.mark.integration


def spec(run="r1", role="planner", rev=0, deps=()):
    return JobSpec(job_id=f"{run}:{role}:{rev}", run_id=run, role=role, revision=rev, deps=tuple(deps))


async def assert_consistent(q: RedisQueue):
    rep = audit(await q.snapshot())
    assert rep["ok"], rep["violations"]
    return rep


# ------------------------------------------------------------------ registration


async def test_register_idempotent_and_conflict(queue):
    s = spec()
    assert await queue.register(s) == ("created", "pending")
    assert await queue.register(s) == ("exists", "pending")
    # same job id, different immutable payload -> conflict, original untouched
    other = JobSpec(job_id=s.job_id, run_id="r1", role="planner", revision=1)
    status, stored = await queue.register(other)
    assert status == "conflict" and stored == s.payload_hash()
    job = await queue.get_job(s.job_id)
    assert job["payload_hash"] == s.payload_hash() and job["state"] == "pending"
    evs = [e for e in await queue.events() if e["type"] == "registered"]
    assert len(evs) == 1
    await assert_consistent(queue)


async def test_register_requires_committed_deps(queue):
    p = spec()
    await queue.register(p)
    r = spec(role="researcher", deps=[p.job_id])
    assert await queue.register(r) == ("deps_not_ready", p.job_id)
    assert await queue.get_job(r.job_id) is None
    c = await queue.claim("planner", "w")
    assert (await queue.complete(c, {"ok": 1}))[0] == "committed"
    assert (await queue.register(r))[0] == "created"
    await assert_consistent(queue)


async def test_register_rejects_invalid_args_before_writing(queue):
    s = spec()
    assert (await queue.register(s, max_attempts=0))[0] == "invalid"
    assert await queue.get_job(s.job_id) is None
    assert await queue.events() == []


# ------------------------------------------------------------------ claim exclusivity


async def test_concurrent_claim_single_job_one_winner(queue, redis_server, test_cfg):
    await queue.register(spec())
    conns = [aioredis.from_url(redis_server["url"], decode_responses=True) for _ in range(20)]
    qs = [RedisQueue(c, queue.ns, test_cfg) for c in conns]
    results = await asyncio.gather(*(q.claim("planner", f"w{i}") for i, q in enumerate(qs)))
    winners = [r for r in results if r is not None]
    assert len(winners) == 1
    job = await queue.get_job("r1:planner:0")
    assert job["owner"] == next(f"w{i}" for i, r in enumerate(results) if r) and job["attempt_count"] == "1"
    for c in conns:
        await c.aclose()
    await assert_consistent(queue)


def _proc_claimer(url: str, ns: str, worker: str, ready, go, out: "mp.Queue") -> None:
    async def run():
        r = aioredis.from_url(url, decode_responses=True)
        q = RedisQueue(r, ns, load_config("test"))
        await r.ping()
        ready.set()
        go.wait(30)  # start both claimers together (spawn start-up time differs per process)
        got = []
        while True:
            c = await q.claim("planner", worker)
            if c is None:
                break
            got.append(c.job_id)
        await r.aclose()
        return got

    out.put((worker, asyncio.run(run())))


async def test_two_os_processes_race_every_job_claimed_once(queue, redis_server):
    n = 1000
    for i in range(n):
        await queue.register(spec(run=f"race{i:04d}"))
    ctx = mp.get_context("spawn")
    out = ctx.Queue()
    go = ctx.Event()
    readies = [ctx.Event() for _ in range(2)]
    procs = [ctx.Process(target=_proc_claimer, args=(redis_server["url"], queue.ns, f"proc{i}", readies[i], go, out))
             for i in range(2)]
    for p in procs:
        p.start()
    for e in readies:
        assert e.wait(60)
    go.set()
    results = dict(out.get(timeout=60) for _ in procs)
    for p in procs:
        p.join(10)
        assert p.exitcode == 0
    all_ids = [j for ids in results.values() for j in ids]
    assert len(all_ids) == n and len(set(all_ids)) == n  # the correctness property
    print("RACE_SPLIT", {k: len(v) for k, v in results.items()})
    assert all(len(ids) > 0 for ids in results.values()), "harness check: both processes should have competed"
    await assert_consistent(queue)


# ------------------------------------------------------------------ completion & fencing


async def test_complete_current_token_then_replay_and_conflict(queue):
    await queue.register(spec())
    c = await queue.claim("planner", "w1")
    assert await queue.complete(c, {"v": 1}) == ("committed", "1")
    # identical replay (e.g. lost reply) is acknowledged without a second commit
    assert await queue.complete(c, {"v": 1}) == ("already_completed", "1")
    # different payload with the same token must not overwrite
    assert (await queue.complete(c, {"v": 2}))[0] == "conflict_terminal"
    job = await queue.get_job(c.job_id)
    assert json.loads(job["result"]) == {"v": 1}
    rep = await assert_consistent(queue)
    assert rep["commit_events"] == 1 and rep["duplicate_authoritative_commits"] == 0


async def test_stale_token_rejected_after_reap_and_new_attempt(queue):
    await queue.register(spec())
    old = await queue.claim("planner", "w-old", lease_ms=50)
    await asyncio.sleep(0.12)
    reaped = await queue.reap()
    assert reaped == [(old.job_id, "retry")]
    # backoff after attempt 1 = base (100ms in test config)
    await asyncio.sleep(0.15)
    new = await queue.claim("planner", "w-new")
    assert new is not None and new.attempt == 2 and new.token != old.token
    assert (await queue.complete(old, {"from": "old"}))[0] == "stale_token"
    assert (await queue.complete(new, {"from": "new"}))[0] == "committed"
    # old attempt arriving after the new commit is still rejected and cannot overwrite
    assert (await queue.complete(old, {"from": "old"}))[0] == "conflict_terminal"
    job = await queue.get_job(new.job_id)
    assert json.loads(job["result"]) == {"from": "new"} and job["committed_attempt"] == "2"
    rep = await assert_consistent(queue)
    assert rep["stale_or_expired_commit_rejections"] >= 1


async def test_expired_lease_rejected_even_before_reaper_runs(queue):
    await queue.register(spec())
    c = await queue.claim("planner", "w", lease_ms=50)
    await asyncio.sleep(0.12)
    assert (await queue.complete(c, {"late": True}))[0] == "lease_expired"
    assert (await queue.retry_or_fail(c, "retryable", "x"))[0] == "lease_expired"
    job = await queue.get_job(c.job_id)
    assert job["state"] == "running"  # reaper has not run yet; nothing was committed
    assert (await queue.reap()) == [(c.job_id, "retry")]
    await assert_consistent(queue)


async def test_lease_boundary_is_strict(queue):
    """lease_ms=0 makes lease_until == claim time: commit at now >= lease_until must be rejected and
    the reaper (expired iff lease_until <= now) must recover it - same boundary on both paths."""
    await queue.register(spec())
    c = await queue.claim("planner", "w", lease_ms=0)
    assert c.lease_until_ms == c.claimed_at_ms
    assert (await queue.complete(c, {"x": 1}))[0] == "lease_expired"
    assert (await queue.reap())[0][0] == c.job_id


async def test_result_size_bound(queue):
    await queue.register(spec())
    c = await queue.claim("planner", "w")
    big = {"blob": "x" * (queue.cfg.max_result_bytes + 10)}
    assert (await queue.complete(c, big))[0] == "too_large"
    assert (await queue.get_job(c.job_id))["state"] == "running"


# ------------------------------------------------------------------ retry / failure


async def test_retry_schedule_exact_then_terminal(queue):
    cfg = queue.cfg
    await queue.register(spec(), max_attempts=3)
    delays, claim_times, dues = [], [], []
    for k in (1, 2, 3):
        while (c := await queue.claim("planner", "w")) is None:
            await asyncio.sleep(0.005)
        assert c.attempt == k
        claim_times.append(c.claimed_at_ms)
        res = await queue.retry_or_fail(c, "retryable", "timeout", "injected")
        if k < 3:
            assert res[0] == "retry"
            delays.append(int(res[2]))
            dues.append(int(res[1]))
        else:
            assert res == ("failed", "exhausted:timeout")
    assert delays == [min(cfg.backoff_cap_ms, cfg.backoff_base_ms * 2 ** (k - 1)) for k in (1, 2)]
    for due, claimed in zip(dues, claim_times[1:]):
        assert 0 <= claimed - due < 250
    job = await queue.get_job("r1:planner:0")
    assert job["state"] == "failed" and job["attempt_count"] == "3"
    assert await queue.claim("planner", "w") is None
    snap = await queue.snapshot()
    assert "r1:planner:0" in snap["indexes"]["failed"] and not snap["indexes"].get("running")
    await assert_consistent(queue)
    print("OBSERVED_BACKOFF", json.dumps({"delays_ms": delays, "due_ms": dues, "claimed_at_ms": claim_times,
                                          "claimed_minus_due_ms": [c - d for d, c in zip(dues, claim_times[1:])]}))


async def test_permanent_error_fails_first_attempt(queue):
    await queue.register(spec())
    c = await queue.claim("planner", "w")
    assert await queue.retry_or_fail(c, "permanent", "agent_rejected", "bad input") == ("failed", "permanent:agent_rejected")
    job = await queue.get_job(c.job_id)
    assert job["attempt_count"] == "1" and job["state"] == "failed"
    assert [e["type"] for e in await queue.events()].count("claimed") == 1
    await assert_consistent(queue)


async def test_stale_token_cannot_retry_or_fail(queue):
    await queue.register(spec())
    c = await queue.claim("planner", "w")
    forged = type(c)(**{**c.__dict__, "token": "f" * 32})
    assert (await queue.retry_or_fail(forged, "permanent", "x"))[0] == "stale_token"
    assert (await queue.get_job(c.job_id))["state"] == "running"


async def test_reaper_exhausts_no_infinite_renewal(queue):
    """A permanently hung worker (never reports) is reaped max_attempts times, then failed."""
    await queue.register(spec(), max_attempts=3)
    reaps = []
    for k in (1, 2, 3):
        while (c := await queue.claim("planner", f"hung{k}", lease_ms=30)) is None:
            await asyncio.sleep(0.005)
        assert c.attempt == k
        await asyncio.sleep(0.06)
        reaps += await queue.reap()
    assert [o for _, o in reaps] == ["retry", "retry", "failed"]
    job = await queue.get_job("r1:planner:0")
    assert job["state"] == "failed" and job["failure_reason"] == "exhausted:lease_expired"
    assert await queue.claim("planner", "w") is None
    await assert_consistent(queue)


async def test_reaper_bounded_batch_deterministic_order(queue):
    for i in range(7):
        await queue.register(spec(run=f"b{i}"))
    claims = [await queue.claim("planner", "w", lease_ms=0) for _ in range(7)]
    assert all(claims)
    q2 = RedisQueue(queue.r, queue.ns, load_config("test", reaper_batch=3))
    first = await q2.reap()
    assert len(first) == 3
    rest = await q2.reap() + await q2.reap()
    assert len(rest) == 4 and not await q2.reap()
    # ties on score are broken by member name (lexicographic) -> deterministic
    same_score = [c for c in claims if c.lease_until_ms == claims[0].lease_until_ms]
    if len(same_score) >= 3:
        assert [j for j, _ in first] == sorted(j for j, _ in first)


async def test_run_record_create_if_absent_and_finish_once(queue):
    assert await queue.create_run("run1", {"task": 1}, {"p": 1}) == ("created", "running")
    assert await queue.create_run("run1", {"task": 1}, {"p": 1}) == ("exists", "running")
    assert (await queue.create_run("run1", {"task": 2}, {"p": 1}))[0] == "conflict"
    assert await queue.finish_run("run1", "failed", "x", "run1:planner:0") == ("finished", "failed")
    assert (await queue.finish_run("run1", "succeeded", "y", "run1:verifier:0"))[0] == "conflict"
    assert (await queue.get_run("run1"))["status"] == "failed"


async def test_graph_guard_self_or_unknown_dependency_never_registers(queue):
    """Dependencies must already be committed, so a self-dependency or a cycle can never be registered."""
    selfdep = JobSpec(job_id="g:coder:0", run_id="g", role="coder", deps=("g:coder:0",))
    assert await queue.register(selfdep) == ("deps_not_ready", "g:coder:0")
    ghost = JobSpec(job_id="g:verifier:0", run_id="g", role="verifier", deps=("g:ghost:0",))
    assert (await queue.register(ghost))[0] == "deps_not_ready"
    assert await queue.events() == []
