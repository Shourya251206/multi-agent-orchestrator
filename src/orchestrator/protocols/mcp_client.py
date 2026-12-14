"""Thin wrapper over the official MCP client (Streamable HTTP) with an allowlist and traces."""

from __future__ import annotations

import json
import time
from typing import Any

from mcp import Client

ALLOWED_TOOLS = frozenset({"search_reference", "get_reference", "check_artifact"})


class ToolNotAllowed(Exception):
    pass


class MCPToolError(Exception):
    pass


def _result_payload(result: Any) -> dict[str, Any]:
    if getattr(result, "is_error", False) or getattr(result, "isError", False):
        texts = [getattr(c, "text", "") for c in (result.content or [])]
        raise MCPToolError("; ".join(texts)[:500])
    structured = getattr(result, "structured_content", None) or getattr(result, "structuredContent", None)
    if structured is not None:
        return dict(structured.get("result", structured)) if "result" in structured and len(structured) == 1 else dict(structured)
    for c in result.content or []:
        text = getattr(c, "text", None)
        if text:
            return json.loads(text)
    raise MCPToolError("empty tool result")


class MCPToolClient:
    """Opens one MCP session per use (`async with`), records a trace of each call."""

    def __init__(self, url: str, timeout_s: float = 5.0, mode: str = "legacy") -> None:
        self.mode = mode
        self.url = url
        self.timeout_s = timeout_s
        self.trace: list[dict[str, Any]] = []
        self._client: Client | None = None

    async def __aenter__(self) -> "MCPToolClient":
        # mode="legacy" performs the classic initialize handshake (2025-11-25 era);
        # "auto" would negotiate the stateless 2026-07-28 revision via server/discover.
        self._client = Client(self.url, read_timeout_seconds=self.timeout_s, mode=self.mode)
        await self._client.__aenter__()
        self.trace.append({"event": "connected", "url": self.url,
                           "protocol_version": self._client.protocol_version,
                           "server": getattr(self._client.server_info, "name", None)})
        return self

    async def __aexit__(self, *exc: Any) -> None:
        assert self._client is not None
        await self._client.__aexit__(*exc)

    @property
    def protocol_version(self) -> str:
        assert self._client is not None
        return self._client.protocol_version

    async def list_tools(self) -> list[str]:
        assert self._client is not None
        res = await self._client.list_tools()
        names = [t.name for t in res.tools]
        self.trace.append({"event": "list_tools", "tools": names})
        return names

    async def call(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if name not in ALLOWED_TOOLS:
            raise ToolNotAllowed(name)
        assert self._client is not None
        t0 = time.monotonic()
        res = await self._client.call_tool(name, arguments, read_timeout_seconds=self.timeout_s)
        payload = _result_payload(res)
        self.trace.append({"event": "call_tool", "tool": name,
                           "args_digest": json.dumps(arguments, sort_keys=True)[:120],
                           "elapsed_ms": round((time.monotonic() - t0) * 1000, 1)})
        return payload
