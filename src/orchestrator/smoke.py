"""Protocol smoke used by scripts/smoke_gate0.py (local processes) and Compose (python -m orchestrator.smoke).
Talks to already-running services only through the network; outputs are ScriptedBackend (not model) results."""

from __future__ import annotations

import asyncio
import json
import sys

import redis.asyncio as aioredis

from orchestrator.config import REPO_ROOT, Config, load_config
from orchestrator.models import OUTPUT_SCHEMAS, ROLES, job_id_for
from orchestrator.protocols.a2a_client import A2AGateway, AgentCallError
from orchestrator.protocols.mcp_client import MCPToolClient


async def protocol_smoke(cfg: Config, report: dict) -> bool:
    report.setdefault("checks", {})
    r = aioredis.from_url(cfg.redis_url, decode_responses=True)
    report["checks"]["redis_ping"] = await r.ping()
    info = await r.info()
    report["redis_info"] = {k: info.get(k) for k in ("redis_version", "aof_enabled", "process_id", "tcp_port")}
    report["redis_config"] = {k: (await r.config_get(k))[k] for k in ("appendonly", "appendfsync", "maxmemory-policy")}
    await r.aclose()

    # ---------------------------------------------------------------- MCP
    mcp_ev: dict = {}
    async with MCPToolClient(cfg.mcp_url, mode="legacy") as m:
        mcp_ev["legacy_protocol_version"] = m.protocol_version
        mcp_ev["tools"] = await m.list_tools()
        mcp_ev["search"] = await m.call("search_reference", {"query": "capped exponential backoff", "limit": 3})
        mcp_ev["get"] = await m.call("get_reference", {"id": mcp_ev["search"]["ids"][0]})
        bounds = {}
        for i, (name, args) in enumerate([("search_reference", {"query": "x", "limit": 6}),
                           ("search_reference", {"query": "y" * 201, "limit": 1}),
                           ("get_reference", {"id": "../etc/passwd"}),
                           ("check_artifact", {"artifact": {}, "rubric_id": "http://evil"})]):
            try:
                await m.call(name, args)
                bounds[f"{i}:{name}:{json.dumps(args)[:60]}"] = "ACCEPTED (unexpected)"
            except Exception as exc:
                bounds[f"{i}:{name}:{json.dumps(args)[:60]}"] = f"rejected: {str(exc)[:120]}"
        try:
            await m.call("shell", {})
        except Exception as exc:
            bounds["client_allowlist:shell"] = f"rejected: {type(exc).__name__}"
        mcp_ev["bounds"] = bounds
        mcp_ev["trace"] = m.trace
    async with MCPToolClient(cfg.mcp_url, mode="auto") as m2:
        mcp_ev["auto_negotiated_protocol_version"] = m2.protocol_version
    report["mcp"] = mcp_ev
    report["checks"]["mcp_tools_listed"] = sorted(mcp_ev["tools"]) == ["check_artifact", "get_reference", "search_reference"]
    report["checks"]["mcp_bounds_all_rejected"] = all(v.startswith("rejected") for v in bounds.values())

    # ---------------------------------------------------------------- A2A
    gw = A2AGateway({r_: cfg.agent_url(r_) for r_ in ROLES}, timeout_s=cfg.rpc_timeout_ms / 1000)
    cards = {}
    for role in ROLES:
        await gw.card(role)
        cards[role] = gw.card_dict(role)
    report["agent_cards"] = cards
    task = json.loads((REPO_ROOT / "fixtures/dev/tasks.json").read_text())["tasks"][1]  # dev-002: one flawed rev
    run_id = "gate0-smoke"
    deps: dict = {}
    calls = []
    chain = [("planner", 0), ("researcher", 0), ("coder", 0), ("verifier", 0), ("coder", 1), ("verifier", 1)]
    for role, rev in chain:
        jid = job_id_for(run_id, role, rev)
        need = {"planner": [], "researcher": ["planner:0"], "coder": ["planner:0", "researcher:0"] + ([f"verifier:{rev-1}"] if rev else []),
                "verifier": ["planner:0", f"coder:{rev}"]}[role]
        payload = {"job_id": jid, "attempt": 1, "run_id": run_id, "role": role, "revision": rev, "task": task,
                   "deps": {f"{run_id}:{n}": deps[f"{run_id}:{n}"] for n in need}}
        res = await gw.send(role, payload)
        OUTPUT_SCHEMAS[role].model_validate(res.data)
        deps[jid] = res.data
        calls.append({"job_id": jid, "trace": res.trace, "result_keys": sorted(res.data),
                      "accepted": res.data.get("accepted")})
    report["a2a_calls"] = calls
    report["checks"]["a2a_all_roles_completed"] = len(calls) == 6
    report["checks"]["a2a_task_ids_distinct_from_job_ids"] = all(c["trace"]["a2a_task_id"] != c["job_id"] for c in calls)
    report["checks"]["verifier_rejects_flawed_rev0_accepts_rev1"] = (calls[3]["accepted"] is False and calls[5]["accepted"] is True)
    report["checks"]["researcher_used_mcp"] = len(deps[f"{run_id}:researcher:0"]["mcp_calls"]) >= 3
    # negative: wrong role routed to planner is rejected (permanent)
    bad = {"job_id": "neg:planner:0", "attempt": 1, "run_id": "neg", "role": "coder", "revision": 0, "task": task}
    try:
        await gw.send("planner", bad)
        report["checks"]["role_mismatch_rejected"] = False
    except AgentCallError as exc:
        report["checks"]["role_mismatch_rejected"] = (not exc.retryable, exc.code) == (True, "agent_rejected")
    report["a2a_wire_sample"] = gw.wire[:12]
    await gw.aclose()
    return all(v is True for v in report["checks"].values())


def main() -> int:
    cfg = load_config()
    report: dict = {"mode": "compose-or-external", "urls": {r: cfg.agent_url(r) for r in ROLES} | {"mcp": cfg.mcp_url}}
    try:
        ok = asyncio.run(protocol_smoke(cfg, report))
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        ok = False
    report["verdict"] = "PASS" if ok else "FAIL"
    print(json.dumps(report, indent=1, default=str))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
