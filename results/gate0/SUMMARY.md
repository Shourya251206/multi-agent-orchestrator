# Gate 0 — dependencies and genuine protocol smoke

Executed 2026-12-14 (UTC) in a cloud Linux container. Not yet re-run by the candidate.

| Check | Result | Evidence |
|---|---|---|
| Official SDKs installed and pinned (a2a-sdk 1.4.1, mcp 2.3.0) | PASS | `uv.lock`, `requirements.lock`, `smoke_report.json#versions` |
| Real redis-server PING, AOF everysec, noeviction | PASS | `smoke_report.json#redis_config` |
| 4 separate agent processes, real AgentCards fetched with official `A2ACardResolver` | PASS | `smoke_report.json#agent_cards`, `#processes` (distinct PIDs/ports 8101-8104) |
| Cross-process A2A `SendMessage` (JSON-RPC, A2A 1.0) for every role, typed DataPart in/out | PASS | `#a2a_calls` (A2A task/context IDs distinct from logical job IDs), `#a2a_wire_sample` |
| Researcher and Verifier call MCP over Streamable HTTP (not direct imports) | PASS | `agent_traces/*.jsonl`, `#a2a_calls` researcher `mcp_calls` |
| MCP initialize / list_tools / call_tool; bounds rejected (limit, query size, path-like id, URL rubric, unknown tool) | PASS | `#mcp` |
| Verifier semantic rejection (dev-002 rev 0 flawed by scripted design) then acceptance (rev 1) | PASS | `#a2a_calls[3,5].accepted` |
| Wrong-role request rejected as permanent (`TASK_STATE_REJECTED`) | PASS | `#checks.role_mismatch_rejected` |
| Docker Compose: images built offline, redis/mcp/4 agents healthy, smoke container PASS | PASS | `compose_smoke.json`, `compose_ps.txt`, `compose_smoke.exit` |

All outputs are **ScriptedBackend** (deterministic) results, not model output. No paid API calls.

Limitations: no auth/TLS between services (private network only); smoke is a single pass, not a reliability claim;
the Docker daemon had to be started manually in this container.
