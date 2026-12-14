"""Optional ASGI middleware that records real HTTP request/response bodies at a service boundary.
Enabled only when MAO_WIRE_CAPTURE_DIR is set (used to produce the wire examples in docs/protocol.md).
Bodies are truncated to 4 KiB; no auth headers exist in this system, and no headers are recorded."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path


class WireCapture:
    def __init__(self, app, name: str) -> None:
        self.app = app
        self.name = name
        d = os.environ.get("MAO_WIRE_CAPTURE_DIR")
        self.path = Path(d) / f"wire-{name}.jsonl" if d else None

    async def __call__(self, scope, receive, send):
        if self.path is None or scope["type"] != "http":
            return await self.app(scope, receive, send)
        req_body = bytearray()
        resp = {"status": None, "body": bytearray(), "content_type": None}

        async def recv():
            msg = await receive()
            if msg["type"] == "http.request":
                req_body.extend(msg.get("body", b""))
            return msg

        async def snd(msg):
            if msg["type"] == "http.response.start":
                resp["status"] = msg["status"]
                resp["content_type"] = dict((k.decode(), v.decode()) for k, v in msg.get("headers", [])).get("content-type")
            elif msg["type"] == "http.response.body":
                resp["body"].extend(msg.get("body", b""))
            await send(msg)

        await self.app(scope, recv, snd)
        rec = {"service": self.name, "ts_unix_ms": int(time.time() * 1000), "method": scope["method"],
               "path": scope["path"], "request_body": req_body[:4096].decode(errors="replace"),
               "status": resp["status"], "content_type": resp["content_type"],
               "response_body": bytes(resp["body"][:4096]).decode(errors="replace")}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "a") as fh:
            fh.write(json.dumps(rec) + "\n")
