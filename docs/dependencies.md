# Dependencies and protocol versions (recorded from the actual environment)

Source of truth: `uv.lock` (exact resolution), `requirements.lock` (exported pins used by the Docker image),
`results/gate0/smoke_report.json` → `versions` (what was importable at runtime).

| Component | Version | Notes |
|---|---|---|
| Python | 3.12.3 (host venv), 3.12.16 (python:3.12-slim image) | `requires-python = >=3.12,<3.13` |
| a2a-sdk | 1.4.1 (`[http-server]` extra) | A2A protocol version **1.0** (`A2A-Version: 1.0` header); JSON-RPC binding, method `SendMessage`; card at `/.well-known/agent-card.json` |
| mcp | 2.3.0 (mcp-types 2.3.0) | `MCPServer` (FastMCP was renamed in mcp 2.x). Streamable HTTP at `/mcp`, `json_response=True` |
| MCP protocol | `2025-11-25` via `initialize` handshake (`Client(mode="legacy")`, used by agents) | `mode="auto"` negotiates `2026-07-28` via `server/discover`; both recorded in Gate 0 evidence |
| fastapi / starlette / uvicorn | 0.168.0 / 1.10.0 / 0.56.0 | |
| httpx | 0.29.0 | worker A2A client, `AsyncHTTPTransport(retries=0)` |
| redis-py (+hiredis) | 8.2.0 (3.5.0) | asyncio client |
| pydantic | 2.14.4 | |
| protobuf | 7.37.0 | a2a 1.x types are protobuf messages |
| redis-server | 7.0.15 (host, tests) / 7.4.12 (`redis:7.4-alpine`, Compose) | AOF `appendfsync everysec`, `maxmemory-policy noeviction` |
| Docker / Compose | 29.9.3 / v5.7.1 | daemon was started inside the build container (`dockerd`) |
| pytest / pytest-asyncio | 9.2.0 / 1.5.0 | dev group |
| google-genai | 3.9.0 | optional extra `gemini`; NOT installed by default, NOT called |

## API facts verified by reading the installed source (not guessed)

* `a2a.server.routes.create_agent_card_routes`, `create_jsonrpc_routes(request_handler, rpc_url='/')`,
  `add_a2a_routes_to_fastapi` mount the official routes on FastAPI.
* `DefaultRequestHandler` = `DefaultRequestHandlerV2(agent_executor, task_store, agent_card)`.
* An executor must enqueue a `Task` before any `TaskStatusUpdateEvent` (first smoke run failed with
  `InvalidAgentResponseError: Agent should enqueue Task before TaskStatusUpdateEvent event`; fixed by enqueuing
  `new_task(...)` first).
* `ClientFactory(ClientConfig(streaming=False))` → `BaseClient.send_message` calls the non-streaming
  `SendMessage` JSON-RPC method and yields one `StreamResponse` holding the final `Task`.
* The a2a JSON-RPC transport performs no retries (no retry code in `a2a/client/`); per-call timeout is
  `ClientCallContext.timeout`. Our gateway adds `asyncio.wait_for` as the hard deadline.
* `google.protobuf.Value` stores numbers as doubles: whole numbers come back as floats; `intify()` restores ints.
* MCP tool exceptions other than `ToolError` are hidden from the client ("Error executing tool X"); the fixture
  server raises `ToolError` for validation failures so callers see the reason.
* MCP `streamable_http_app(host="127.0.0.1")` enables DNS-rebinding protection; Compose binds `0.0.0.0` on a
  private network with no published ports.
