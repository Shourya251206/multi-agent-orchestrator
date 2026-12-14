"""Worker-side A2A client built on the official a2a-sdk ClientFactory (JSON-RPC binding, non-streaming).

* Cards are fetched only from the configured, trusted internal role URLs (no endpoints from model output).
* A card is accepted only if its name is mao-<role> and its JSON-RPC interface URL is the allowlisted URL.
* One hard deadline per call (asyncio.wait_for) plus the SDK per-call timeout; the SDK/httpx layer
  does no retries of its own (verified by source inspection, see docs/protocol.md), so the queue's
  retry policy is the only retry layer.
* Errors are normalised into the explicit taxonomy below.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

import httpx
from a2a.client import (A2ACardResolver, A2AClientError, A2AClientTimeoutError, AgentCardResolutionError,
                        ClientCallContext, ClientConfig, ClientFactory)
from a2a.helpers import get_data_parts, new_data_part
from a2a.types import AgentCard, Message, Role, SendMessageRequest, TaskState
from a2a.utils.constants import TransportProtocol
from a2a.utils.errors import A2AError
from google.protobuf.json_format import MessageToDict

from orchestrator.agents.common import intify


class AgentCallError(Exception):
    retryable: bool = True
    code: str = "agent_error"

    def __init__(self, detail: str, *, code: str | None = None, trace: dict | None = None) -> None:
        super().__init__(detail)
        if code:
            self.code = code
        self.trace = trace or {}


class RetryableAgentError(AgentCallError):
    retryable = True


class PermanentAgentError(AgentCallError):
    retryable = False


@dataclass
class CallResult:
    data: dict[str, Any]
    trace: dict[str, Any] = field(default_factory=dict)


def classify_client_error(exc: BaseException, trace: dict) -> AgentCallError:
    """Classify an a2a-sdk client error by its exception chain (the SDK wraps httpx errors)."""
    cause: BaseException | None = exc
    seen = 0
    while cause is not None and seen < 5:
        if isinstance(cause, (A2AClientTimeoutError, httpx.TimeoutException)):
            return RetryableAgentError(f"timeout: {exc}"[:300], code="timeout", trace=trace)
        if isinstance(cause, httpx.HTTPStatusError):
            st = cause.response.status_code
            cls = RetryableAgentError if st == 429 or st >= 500 else PermanentAgentError
            return cls(f"http {st}", code=f"http_{st}", trace=trace)
        if isinstance(cause, AgentCardResolutionError) and cause.status_code:
            st = cause.status_code
            cls = RetryableAgentError if st == 429 or st >= 500 else PermanentAgentError
            return cls(f"card http {st}", code=f"card_http_{st}", trace=trace)
        if isinstance(cause, httpx.RequestError):  # connect refused/reset, DNS, protocol errors
            return RetryableAgentError(f"connection: {type(cause).__name__}", code="connection", trace=trace)
        if isinstance(cause, json.JSONDecodeError):
            return PermanentAgentError("invalid JSON from agent", code="malformed_response", trace=trace)
        cause = cause.__cause__ or cause.__context__
        seen += 1
    # Unknown SDK error (e.g. JSON-RPC error object, response parse failure): treat as permanent so a
    # protocol-level incompatibility cannot cause a retry storm.
    return PermanentAgentError(f"a2a client error: {str(exc)[:300]}", code="a2a_client_error", trace=trace)


class A2AGateway:
    def __init__(self, role_urls: dict[str, str], timeout_s: float) -> None:
        self.role_urls = dict(role_urls)
        self.timeout_s = timeout_s
        self.wire: list[dict[str, Any]] = []
        self._http = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_s),
            transport=httpx.AsyncHTTPTransport(retries=0),
            event_hooks={"request": [self._on_request], "response": [self._on_response]},
        )
        self._factory = ClientFactory(ClientConfig(streaming=False, polling=False, httpx_client=self._http,
                                                   supported_protocol_bindings=[TransportProtocol.JSONRPC.value]))
        self._cards: dict[str, AgentCard] = {}
        self._clients: dict[str, Any] = {}

    async def _on_request(self, request: httpx.Request) -> None:
        rec: dict[str, Any] = {"dir": "request", "method": request.method, "url": str(request.url),
                               "a2a_version": request.headers.get("A2A-Version")}
        if request.method == "POST":
            try:
                body = json.loads(request.content)
                rec.update(jsonrpc_method=body.get("method"), jsonrpc_id=body.get("id"))
            except Exception:
                pass
        self.wire.append(rec)
        del self.wire[:-200]

    async def _on_response(self, response: httpx.Response) -> None:
        self.wire.append({"dir": "response", "url": str(response.request.url), "status": response.status_code})
        del self.wire[:-200]

    async def aclose(self) -> None:
        for c in self._clients.values():
            await c.close()
        await self._http.aclose()

    async def card(self, role: str, *, refresh: bool = False) -> AgentCard:
        if role not in self.role_urls:
            raise PermanentAgentError(f"role {role} not in allowlist", code="unknown_role")
        if refresh or role not in self._cards:
            base = self.role_urls[role]
            card = await A2ACardResolver(self._http, base).get_agent_card()
            if card.name != f"mao-{role}":
                raise PermanentAgentError(f"card name {card.name!r} does not match role {role}", code="card_mismatch")
            urls = {i.url.rstrip("/") for i in card.supported_interfaces
                    if i.protocol_binding == TransportProtocol.JSONRPC.value}
            if base.rstrip("/") not in urls:
                raise PermanentAgentError(f"card interfaces {urls} not allowlisted for {role}", code="card_mismatch")
            self._cards[role] = card
            if role in self._clients:
                await self._clients.pop(role).close()
        if role not in self._clients:
            self._clients[role] = self._factory.create(self._cards[role])
        return self._cards[role]

    def card_dict(self, role: str) -> dict[str, Any]:
        return MessageToDict(self._cards[role])

    async def send(self, role: str, payload: dict[str, Any], *, timeout_s: float | None = None) -> CallResult:
        timeout_s = timeout_s or self.timeout_s
        t0 = time.monotonic()
        msg_id = str(uuid.uuid4())
        trace: dict[str, Any] = {"role": role, "a2a_message_id": msg_id, "transport": "JSONRPC",
                                 "jsonrpc_method": "SendMessage"}
        try:
            await self.card(role)
            client = self._clients[role]
            request = SendMessageRequest(message=Message(role=Role.ROLE_USER, message_id=msg_id,
                                                         parts=[new_data_part(payload)]))

            async def _call():
                last = None
                async for ev in client.send_message(request, context=ClientCallContext(timeout=timeout_s)):
                    last = ev
                return last

            ev = await asyncio.wait_for(_call(), timeout=timeout_s)
        except (asyncio.TimeoutError, TimeoutError) as exc:
            trace["elapsed_ms"] = round((time.monotonic() - t0) * 1000, 1)
            raise RetryableAgentError(f"deadline {timeout_s}s exceeded", code="timeout", trace=trace) from exc
        except AgentCallError:
            raise
        except (httpx.ConnectError, httpx.RemoteProtocolError, httpx.ReadError) as exc:
            self._cards.pop(role, None)  # rediscover after restart
            raise RetryableAgentError(f"connection: {type(exc).__name__}", code="connection", trace=trace) from exc
        except A2AClientError as exc:
            self._cards.pop(role, None)
            raise classify_client_error(exc, trace) from exc
        except A2AError as exc:
            # JSON-RPC error object returned by the agent (InternalError, InvalidParamsError, ...). Bug #3:
            # these are NOT A2AClientError subclasses and used to escape and crash the worker.
            raise PermanentAgentError(f"a2a rpc error {type(exc).__name__}: {str(exc)[:200]}",
                                      code="a2a_rpc_error", trace=trace) from exc
        except (ValueError, TypeError, KeyError) as exc:
            # SDK response parsing (e.g. 'Response has neither task nor message') - protocol violation.
            raise PermanentAgentError(f"unparseable a2a response: {str(exc)[:200]}",
                                      code="malformed_response", trace=trace) from exc
        trace["elapsed_ms"] = round((time.monotonic() - t0) * 1000, 1)
        if ev is None:
            raise RetryableAgentError("no response event", code="empty_response", trace=trace)
        if ev.HasField("message"):
            raise PermanentAgentError("agent replied with bare message, expected task", code="malformed_response", trace=trace)
        if not ev.HasField("task"):
            raise PermanentAgentError("response has no task", code="malformed_response", trace=trace)
        task = ev.task
        trace.update(a2a_task_id=task.id, a2a_context_id=task.context_id,
                     a2a_state=TaskState.Name(task.status.state))
        state = task.status.state
        if state == TaskState.TASK_STATE_COMPLETED:
            datas = [d for a in task.artifacts for d in get_data_parts(a.parts)]
            if len(datas) != 1 or not isinstance(datas[0], dict):
                raise PermanentAgentError("completed task without exactly one data artifact",
                                          code="malformed_response", trace=trace)
            return CallResult(intify(datas[0]), trace)
        detail = {}
        if task.status.HasField("message"):
            parts = get_data_parts(task.status.message.parts)
            detail = parts[0] if parts and isinstance(parts[0], dict) else {}
        trace["agent_error"] = detail
        if state == TaskState.TASK_STATE_REJECTED or detail.get("error_class") == "permanent":
            raise PermanentAgentError(f"agent rejected: {detail.get('detail', '')}", code="agent_rejected", trace=trace)
        if state == TaskState.TASK_STATE_FAILED:
            raise RetryableAgentError(f"agent failed: {detail.get('detail', '')}", code="agent_failed", trace=trace)
        raise PermanentAgentError(f"unexpected task state {TaskState.Name(state)}", code="unexpected_state", trace=trace)
