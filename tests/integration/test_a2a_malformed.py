"""Case 18: malformed / hostile A2A responses from a real HTTP server are classified, never crash the
worker, and never retry forever. The fake server is a real uvicorn process-thread on a free port."""

from __future__ import annotations

import asyncio
import json
import socket
import threading
import time

import pytest
import uvicorn
from google.protobuf.json_format import MessageToDict
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.routing import Route

from orchestrator.agents.common import build_card
from orchestrator.agents.planner import SKILL
from orchestrator.protocols.a2a_client import A2AGateway, AgentCallError

pytestmark = pytest.mark.integration

MODE = {"m": "ok"}


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def fake_agent():
    port = _free_port()
    url = f"http://127.0.0.1:{port}"

    async def card(_: Request):
        name = "mao-evil" if MODE["m"] == "wrong_card" else "mao-planner"
        return JSONResponse(MessageToDict(build_card("planner", url, "fake", SKILL)) | {"name": name})

    async def rpc(req: Request):
        body = json.loads(await req.body())
        m = MODE["m"]
        if m == "no_task":
            return JSONResponse({"jsonrpc": "2.0", "id": body["id"], "result": {"weird": 1}})
        if m == "bad_json":
            return PlainTextResponse("{not json", media_type="application/json")
        if m == "http503":
            return PlainTextResponse("busy", status_code=503)
        if m == "http400":
            return PlainTextResponse("bad", status_code=400)
        if m == "rpc_error":
            return JSONResponse({"jsonrpc": "2.0", "id": body["id"], "error": {"code": -32603, "message": "boom"}})
        if m == "completed_no_artifact":
            return JSONResponse({"jsonrpc": "2.0", "id": body["id"], "result": {"task": {
                "id": "t1", "contextId": "c1", "status": {"state": "TASK_STATE_COMPLETED"}}}})
        return JSONResponse({"jsonrpc": "2.0", "id": body["id"], "result": {"message": {
            "messageId": "m1", "role": "ROLE_AGENT", "parts": [{"text": "hi"}]}}})

    app = Starlette(routes=[Route("/.well-known/agent-card.json", card), Route("/", rpc, methods=["POST"])])
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    for _ in range(200):
        try:
            socket.create_connection(("127.0.0.1", port), 0.1).close()
            break
        except OSError:
            time.sleep(0.02)
    yield url
    server.should_exit = True
    t.join(5)


@pytest.mark.parametrize("mode,retryable,code", [
    ("no_task", False, "malformed_response"),
    ("bad_json", False, "malformed_response"),
    ("http503", True, "http_503"),
    ("http400", False, "http_400"),
    ("rpc_error", False, "a2a_rpc_error"),
    ("completed_no_artifact", False, "malformed_response"),
    ("bare_message", False, "malformed_response"),
    ("wrong_card", False, "card_mismatch"),
])
async def test_malformed_a2a_responses_are_classified(fake_agent, mode, retryable, code):
    MODE["m"] = mode
    gw = A2AGateway({"planner": fake_agent}, timeout_s=2.0)
    try:
        with pytest.raises(AgentCallError) as ei:
            await gw.send("planner", {"job_id": "x"})
        assert (ei.value.retryable, ei.value.code) == (retryable, code), str(ei.value)
    finally:
        await gw.aclose()


async def test_agent_down_is_retryable_connection_error():
    gw = A2AGateway({"planner": f"http://127.0.0.1:{_free_port()}"}, timeout_s=1.0)
    try:
        with pytest.raises(AgentCallError) as ei:
            await gw.send("planner", {"job_id": "x"})
        assert ei.value.retryable and ei.value.code == "connection"
    finally:
        await gw.aclose()


async def test_role_not_in_allowlist_is_permanent():
    gw = A2AGateway({}, timeout_s=1.0)
    try:
        with pytest.raises(AgentCallError) as ei:
            await gw.send("shell", {})
        assert not ei.value.retryable and ei.value.code == "unknown_role"
    finally:
        await gw.aclose()
