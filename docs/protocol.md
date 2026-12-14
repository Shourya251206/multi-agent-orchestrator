# Protocols: A2A, MCP and the boundary with Redis

**A2A connects a delegating client (our worker) to an agent; MCP connects an agent to tools; Redis is the job
authority.** None of the three gives exactly-once processing.

## A2A (a2a-sdk 1.4.1, protocol 1.0)

* Discovery: `GET /.well-known/agent-card.json` via `A2ACardResolver`. The worker accepts a card only if
  `name == "mao-<role>"` and its JSONRPC interface URL equals the operator-configured URL for that role
  (`protocols/a2a_client.py::A2AGateway.card`). Endpoints never come from model output.
* Transport: JSON-RPC 2.0 binding, method **`SendMessage`** (non-streaming; `ClientConfig(streaming=False)`), header
  `A2A-Version: 1.0`. The agent card advertises `capabilities.streaming=false`.
* Payload: one `DataPart` carrying `AgentRequest` (`models.py`): job_id, attempt, run_id, role, revision, task, committed
  dependency results. Result: a completed `Task` with exactly one data artifact; protobuf `Value` turns integers into
  doubles, so both sides run `intify()`.
* Server: `DefaultRequestHandler(agent_executor, InMemoryTaskStore(), card)` + `create_jsonrpc_routes(rpc_url="/")` +
  `create_agent_card_routes(card)` mounted on FastAPI. The executor enqueues the `Task` first, then `working`, then the
  artifact and `completed`; invalid input → `TASK_STATE_REJECTED` (permanent); transient → `TASK_STATE_FAILED` with
  `{"error_class": "retryable"}`.
* Retry layers: **one** — the Redis queue. a2a-sdk has no retry code; httpx transport `retries=0`; the worker enforces a
  hard `asyncio.wait_for` deadline = min(RPC timeout, remaining lease − 150 ms). Cancelling the local HTTP future does
  not stop the remote execution (measured in Gate 3 case 2: the hung execution finished later).

### Real wire example (captured server-side by `scripts/capture_wire.py`, `results/gate5/wire/wire-planner.jsonl`)

Request `POST /` (planner):
```json
{
 "method": "SendMessage",
 "params": {
  "message": {
   "messageId": "0900dc49-8c97-401a-b79b-638c7f1743e3",
   "role": "ROLE_USER",
   "parts": [
    {
     "data": {
      "deps": {},
      "attempt": 1.0,
      "revision": 0.0,
      "role": "planner",
      "run_id": "wire-run",
      "job_id": "wire-run:planner:0",
      "task": {
       "scripted_flawed_revisions": 0.0,
       "params": {
        "cap_ms": 2000.0,
        "base_ms": 200.0,
        "attempts": 6.0
       },
       "query": "capped exponential backoff delay",
       "kind": "backoff_table",
       "title": "Retry delay table, default parameters",
       "task_id": "dev-001"
      }
     }
    }
   ]
  },
  "configuration": {}
 },
 "id": "8b26f84b-6e6c-4439-a091-f1e3b6b60023",
 "jsonrpc": "2.0"
}```
Response (history omitted here; full body in the capture file):
```json
{
 "result": {
  "task": {
   "id": "282ee511-c2fe-4c13-a421-14b00965f14e",
   "contextId": "e585e571-62cf-466c-b35f-872521cd5300",
   "status": {
    "state": "TASK_STATE_COMPLETED",
    "timestamp": "2026-12-14T02:54:33.807250Z"
   },
   "artifacts": [
    {
     "artifactId": "564aaa2c-8c5b-442e-a368-7ca931bf9e90",
     "name": "planner-result",
     "parts": [
      {
       "data": {
        "rubric_id": "backoff-table:dev-001",
        "backend": "scripted",
        "steps": [
         "Restate parameters (base_ms, cap_ms, attempts)",
         "Retrieve formula and convention references from the fixture catalog",
         "Produce per-attempt delay table in integer milliseconds",
         "Verify table against trusted rubric"
        ],
        "task_id": "dev-001",
        "research_query": "capped exponential backoff delay",
        "params": {
         "base_ms": 200.0,
         "attempts": 6.0,
         "cap_ms": 2000.0
        },
        "kind": "backoff_table"
       }
      }
     ]
    }
   ]
  }
 },
 "id": "8b26f84b-6e6c-4439-a091-f1e3b6b60023",
 "jsonrpc": "2.0"
}```
Note: `job_id` (`wire-run:planner:0`) and the A2A `task.id`/`contextId` (UUIDs from the agent SDK) are distinct.

## MCP (mcp 2.3.0)

* Server: `MCPServer("mao-fixture-tools")` (FastMCP was renamed in mcp 2.x), `streamable_http_app(path="/mcp",
  json_response=True)`. Tools are annotated `readOnlyHint=True` — a hint, not a sandbox; the real guard is that the
  tools only read fixture files loaded at start-up and validate every argument (bounded `limit` 1..5, `query` ≤ 200
  chars, ids `REF-NNN`, rubric ids `backoff-table:<task>`, artifact ≤ 16 KiB). Validation failures raise `ToolError` so
  the client sees the reason.
* Client: `mcp.Client(url, mode="legacy")` → real `initialize` handshake, negotiated **2025-11-25**; `mode="auto"`
  negotiates **2026-07-28** via `server/discover` (both recorded in Gate 0). Client-side allowlist of three tool names.
  Observed: the SDK issues `tools/list` after the first `tools/call` (to fetch output schemas), visible in the capture.
* Callers: Researcher (`search_reference`, `get_reference`) and Verifier (`check_artifact`) — over HTTP, never by
  importing the tool functions (the unit tests import them directly; integration/e2e do not).

### Real wire example (`results/gate5/wire/wire-mcp.jsonl`)

`initialize` → `notifications/initialized` (HTTP 202) → `tools/call` … → `DELETE /mcp` (session end). Verifier call:
```json
{
 "jsonrpc": "2.0",
 "id": 2,
 "method": "tools/call",
 "params": {
  "name": "check_artifact",
  "arguments": {
   "artifact": {
    "task_id": "dev-001",
    "revision": 0,
    "params": {
     "base_ms": 200,
     "cap_ms": 2000,
     "attempts": 6
    },
    "formula": "delay_ms(k) = min(cap_ms, base_ms * 2^(k-1))",
    "table": [
     {
      "attempt": 1,
      "delay_ms": 200
     },
     {
      "attempt": 2,
      "delay_ms": 400
     },
     {
      "attempt": 3,
      "delay_ms": 800
     },
     {
      "attempt": 4,
      "delay_ms": 1600
     },
     {
      "attempt": 5,
      "delay_ms": 2000
     },
     {
      "attempt": 6,
      "delay_ms": 2000
     }
    ],
    "citations": [
     "REF-001",
     "REF-007"
    ],
    "assumptions": [
     "attempt numbering starts at 1 for the first retry delay",
     "no jitter in table"
    ],
    "backend": "scripted"
   },
   "rubric_id": "backoff-table:dev-001"
  }
 }
}```
```json
{
 "jsonrpc": "2.0",
 "id": 2,
 "result": {
  "content": "[... same JSON as text ...]",
  "isError": false,
  "structuredContent": {
   "rubric_id": "backoff-table:dev-001",
   "accepted": true,
   "checks": [
    {
     "name": "schema",
     "passed": true,
     "detail": "CandidateOutput valid"
    },
    {
     "name": "params_match_trusted",
     "passed": true,
     "detail": "artifact={'base_ms': 200, 'cap_ms': 2000, 'attempts': 6} trusted={'base_ms': 200, 'cap_ms': 2000, 'attempts': 6}"
    },
    {
     "name": "table_matches_formula",
     "passed": true,
     "detail": "ok"
    },
    {
     "name": "cap_respected",
     "passed": true,
     "detail": "cap=2000"
    },
    {
     "name": "citations_exist",
     "passed": true,
     "detail": "unknown=[]"
    },
    {
     "name": "cites_formula_reference",
     "passed": true,
     "detail": "requires REF-001"
    }
   ]
  }
 }
}```

## Delegation trace (one clean run, `results/gate2/test_clean_pipeline_all_roles_via_a2a_and_mcp/`)

`timeline.jsonl` (Redis event stream) shows for each role: `registered → claimed (attempt 1, owner) → committed`,
then the coordinator/worker fast path registers the successor; `worker_traces.jsonl` holds the matching `remote_ok`
records with `a2a_task_id`/`a2a_context_id`; `agent_traces.jsonl` holds the agent-side executions (4 distinct PIDs).

## Error taxonomy (worker, `protocols/a2a_client.py` + `worker.py`)

| Code | Class | Source |
|---|---|---|
| `timeout` | retryable | worker hard deadline or SDK timeout |
| `connection` | retryable | `httpx.RequestError` in the exception chain (agent down, reset) |
| `http_429`, `http_5xx` | retryable | HTTP status from agent |
| `agent_failed` | retryable | A2A task `FAILED` (agent-reported transient/internal) |
| `lease_expired` | retryable | reaper (worker died or hung) |
| `http_4xx` (≠429) | permanent | HTTP status |
| `agent_rejected` | permanent | A2A task `REJECTED` (invalid input for the role) |
| `a2a_rpc_error` | permanent | JSON-RPC error object (bug #3) |
| `malformed_response` | permanent | not a Task, no single data artifact, unparsable JSON |
| `malformed_result` | permanent | role schema or cross-field validation failed |
| `card_mismatch`, `unknown_role`, `dep_missing`, `unexpected_state` | permanent | configuration / graph / protocol |

A verifier rejection is **not** an error: it is a completed job with `accepted=false`.
